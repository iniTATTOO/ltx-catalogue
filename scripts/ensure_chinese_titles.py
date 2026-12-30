#!/usr/bin/env python3
"""Make sure `title_zh` is Chinese for every row that has a title.

`title_zh` is the Chinese column.  Upstream only supplies a Chinese title for
part of the catalogue; the rest is either the Japanese original or empty.  A
Japanese string in that column is a defect, not a translation.

This script therefore:

  * drops a Japanese `title_zh` (the original belongs in `title`)
  * fills an empty `title_zh` with a Chinese translation of `title`
  * only writes a translation that contains Han characters and no kana

Translations come from a cache file (filled by the MT pipeline) and, for the
rows the cache does not cover, from the Bing/Google engines used elsewhere in
this project.

The engine path costs ~4.5 s per title, so the misses are translated in a
process pool (each worker owns its own HTTP cookie jar).  A wall-clock budget
and a periodic checkpoint keep the daily job bounded: whatever is left is
picked up by the next run, and the cache means nothing is ever fetched twice.

Usage
  python3 ensure_chinese_titles.py --csv data/ltx_catalogue.csv \
      --cache cache/mt_zh.json [--mt-cache /path/mt_cache.json]
"""
import argparse
import csv
import io
import json
import os
import re
import sys
import time
from concurrent.futures import ProcessPoolExecutor, wait, FIRST_COMPLETED

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

KANA = re.compile(r'[ぁ-ゟァ-ヿ]')
HAN = re.compile(r'[一-鿿]')


def norm_cand(c):
    """Normalise a translation candidate.

    `・` (U+30FB) sits inside the katakana block, so the kana test flags a
    perfectly good Chinese title that merely uses the Japanese middle dot as a
    separator.  Swap it for the Latin middle dot; anything else Japanese still
    fails the kana test.

    Line breaks and tabs inside a title break the one-row-per-line CSV format,
    so they collapse to a single space.  Only [\\r\\n\\t] is touched — collapsing
    every whitespace run would rewrite the site's own double spaces.
    """
    c = re.sub(r'[\r\n\t]+', ' ', c or '')
    return c.replace('・', '·').strip()


# ---- worker side ---------------------------------------------------------
_W = {}


def _worker_init(mt_work):
    sys.path.insert(0, mt_work)
    try:
        from translate_cn import translate_one, load_names
        _W['fn'] = translate_one
        _W['names'] = load_names()
    except Exception:
        _W['fn'] = None
        _W['names'] = {}


def _worker_translate(item):
    code, title = item
    fn = _W.get('fn')
    if fn is None:
        return code, None
    try:
        return code, fn(title, _W['names'])
    except Exception:
        return code, None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--csv', required=True)
    ap.add_argument('--cache', required=True,
                    help='cache file this script may write into')
    ap.add_argument('--mt-cache', default=None,
                    help='existing translation cache to reuse')
    ap.add_argument('--mt-work', default=None,
                    help='MT helper in the workspace (translate_cn.py)')
    ap.add_argument('--jobs', type=int, default=8,
                    help='parallel translation workers (each owns its cookies)')
    ap.add_argument('--budget', type=float, default=0,
                    help='wall-clock seconds for fresh translations (0 = no limit)')
    ap.add_argument('--checkpoint-every', type=int, default=200)
    args = ap.parse_args()

    rows = list(csv.DictReader(open(args.csv, encoding='utf-8-sig')))
    header = list(rows[0].keys())

    cache = {}
    if os.path.exists(args.cache):
        cache = json.load(open(args.cache, encoding='utf-8'))
    mt_cache = {}
    if args.mt_cache and os.path.exists(args.mt_cache):
        mt_cache = json.load(open(args.mt_cache))

    def flush_csv():
        rows.sort(key=lambda r: r.get('code', ''))
        buf = io.StringIO(newline='')
        w = csv.writer(buf, lineterminator='\r\n')
        w.writerow(header)
        for r in rows:
            w.writerow([r.get(c, '') for c in header])
        os.makedirs(os.path.dirname(os.path.abspath(args.csv)), exist_ok=True)
        tmp = args.csv + '.tmp'
        with open(tmp, 'wb') as f:
            f.write(b'\xef\xbb\xbf')
            f.write(buf.getvalue().encode('utf-8'))
        os.replace(tmp, args.csv)

    def flush_cache():
        os.makedirs(os.path.dirname(os.path.abspath(args.cache)), exist_ok=True)
        tmp = args.cache + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as f:
            json.dump(cache, f, ensure_ascii=False, indent=1)
        os.replace(tmp, args.cache)

    # ---- 0. no control characters inside any cell ----------------------
    # A Chinese translation can come back with a literal newline; inside a
    # quoted CSV field that leaves a bare LF in a CRLF file and breaks the
    # one-row-per-line format.
    cleaned = 0
    for r in rows:
        for c in header:
            v = r.get(c) or ''
            if any(ch in v for ch in '\r\n\t'):
                r[c] = re.sub(r'[\r\n\t]+', ' ', v).strip()
                cleaned += 1
    if cleaned:
        print(f'  cells with control characters cleaned: {cleaned}',
              file=sys.stderr, flush=True)

    # ---- 1. drop a Japanese title_zh -----------------------------------
    dropped = 0
    for r in rows:
        if KANA.search(r.get('title_zh') or ''):
            r['title_zh'] = ''
            dropped += 1

    # ---- 2. fill the empty ones -----------------------------------------
    need = [r for r in rows
            if not (r['title_zh'] or '').strip() and (r['title'] or '').strip()]
    translated = 0
    pending = []          # (row, title) still to translate
    for r in need:
        code = r['code']
        cand = None
        if code in cache and not KANA.search(cache[code]):
            cand = cache[code]
        elif code in mt_cache and not KANA.search(mt_cache[code]):
            cand = mt_cache[code]
        cand = norm_cand(cand)
        if cand and not KANA.search(cand) and HAN.search(cand):
            r['title_zh'] = cand
            cache[code] = cand
            translated += 1
        else:
            pending.append(r)

    from_cache = translated
    t0 = time.time()
    failed = []

    # ---- 3. translate the misses (parallel, budgeted, checkpointed) -----
    if pending and args.mt_work:
        print(f'  translating {len(pending)} titles with {args.jobs} workers',
              file=sys.stderr, flush=True)
        done = 0
        budget_hit = False
        try:
            ex = ProcessPoolExecutor(max_workers=args.jobs,
                                     initializer=_worker_init,
                                     initargs=(args.mt_work,))
        except Exception as e:
            print(f'  pool unavailable ({e}); skip', file=sys.stderr)
            ex = None

        if ex:
            with ex:
                it = iter(pending)
                fut2row = {}
                exhausted = False
                while True:
                    # keep the pipe full
                    while not exhausted and not budget_hit and len(fut2row) < args.jobs * 2:
                        if args.budget and (time.time() - t0) > args.budget:
                            budget_hit = True
                            break
                        try:
                            r = next(it)
                        except StopIteration:
                            exhausted = True
                            break
                        fut = ex.submit(_worker_translate,
                                        (r['code'], (r['title'] or '').strip()))
                        fut2row[fut] = r
                    if not fut2row:
                        break
                    done_set, _ = wait(list(fut2row), timeout=30,
                                       return_when=FIRST_COMPLETED)
                    for fut in done_set:
                        r = fut2row.pop(fut, None)
                        if r is None:
                            continue
                        try:
                            code, cand = fut.result()
                        except Exception:
                            code, cand = r['code'], None
                        cand = norm_cand(cand)
                        if cand and not KANA.search(cand) and HAN.search(cand):
                            r['title_zh'] = cand
                            cache[r['code']] = cand
                            translated += 1
                        else:
                            failed.append(r['code'])
                        done += 1
                        if done % 50 == 0:
                            print(f'  translated {done}/{len(pending)} '
                                  f'({time.time() - t0:.0f}s)', file=sys.stderr,
                                  flush=True)
                        if args.checkpoint_every and done % args.checkpoint_every == 0:
                            flush_csv()
                            flush_cache()
                    if budget_hit and not fut2row:
                        break

        left = sum(1 for r in pending if not (r['title_zh'] or '').strip())
        if budget_hit:
            print(f'  time budget reached after {done} titles '
                  f'({time.time() - t0:.0f}s) — {left} left for tomorrow',
                  file=sys.stderr, flush=True)
        else:
            print(f'  translated {done} titles in {time.time() - t0:.0f}s',
                  file=sys.stderr, flush=True)

        # ---- 3b. one retry for the transient failures ------------------
        # A single engine timeout leaves a row untranslated even though the
        # next attempt succeeds; retry the misses once rather than reporting
        # them as a permanent gap.
        retry_rows = [r for r in pending if not (r['title_zh'] or '').strip()]
        if retry_rows and not budget_hit:
            print(f'  retrying {len(retry_rows)} untranslated titles',
                  file=sys.stderr, flush=True)
            try:
                with ProcessPoolExecutor(
                        max_workers=args.jobs,
                        initializer=_worker_init,
                        initargs=(args.mt_work,)) as ex2:
                    futs = {ex2.submit(
                        _worker_translate,
                        (r['code'], (r['title'] or '').strip())): r
                        for r in retry_rows}
                    for fut in futs:
                        r = futs[fut]
                        try:
                            code, cand = fut.result()
                        except Exception:
                            continue
                        cand = norm_cand(cand)
                        if cand and not KANA.search(cand) and HAN.search(cand):
                            r['title_zh'] = cand
                            cache[r['code']] = cand
                            translated += 1
            except Exception as e:
                print(f'  retry pool unavailable ({e})', file=sys.stderr)

    # ---- 4. write --------------------------------------------------------
    flush_csv()
    flush_cache()

    kana_left = sum(1 for r in rows if KANA.search(r.get('title_zh') or ''))
    empty_left = sum(1 for r in rows if not (r.get('title_zh') or '').strip())
    print(f'  japanese title_zh dropped : {dropped}')
    print(f'  title_zh filled          : {translated}'
          f' (from cache {from_cache})')
    print(f'  title_zh still Japanese  : {kana_left}')
    print(f'  title_zh still empty     : {empty_left}')


if __name__ == '__main__':
    main()
