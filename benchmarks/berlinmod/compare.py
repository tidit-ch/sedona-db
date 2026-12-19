#!/usr/bin/env python3
"""Compare SedonaDB and MobilityDB results per query: keys exactly, floats within rel 1e-6."""
import csv, sys, math, os
# query: (sedona key cols, sedona float cols, mobilitydb key cols, mobilitydb float cols)
M = {
 'q1': ([0,1],[],[0,1],[]), 'q2': ([0],[],[0],[]), 'q3': ([0,1],[],[0,1],[]),
 'q4': ([0,1],[],[0,2],[]), 'q5': ([0,1],[2],[0,1],[2]), 'q6': ([0,1],[],[0,1],[]),
 'q8': ([0,1],[2],[0,1],[3]), 'q9': ([0],[1],[0],[2]), 'q10': ([0,1],[],[0,1],[]),
 'q11': ([0,1,2],[],[0,2,4],[]), 'q12': ([0,1,2,3],[],[0,2,4,5],[]),
 'q13': ([0,1,2],[],[0,1,3],[]), 'q14': ([0,1,2],[],[0,1,3],[]),
 'q15': ([0,1,2],[],[0,2,4],[]), 'q16': ([0,1,2,3],[],[0,2,3,4],[]), 'q17': ([0,1],[],[0,1],[]),
}
base = os.path.join(os.path.dirname(os.path.abspath(__file__)), '../../submodules/sedona-testing/berlinmod/out')
def load(path, keys, floats):
    rows = list(csv.reader(open(path)))[1:]
    return {tuple(r[i].strip() for i in keys): [float(r[i]) if r[i] else math.nan for i in floats] for r in rows}, len(rows)
ok = True
for q, (sk, sf, mk, mf) in M.items():
    try:
        s, ns = load(f'{base}/sedona/{q}.csv', sk, sf)
        m, nm = load(f'{base}/mobilitydb/{q}.csv', mk, mf)
    except FileNotFoundError as e:
        print(f'{q:4} MISSING {e.filename}'); ok = False; continue
    only_s, only_m = sorted(set(s)-set(m)), sorted(set(m)-set(s))
    bad = [k for k in set(s)&set(m) if any(not math.isclose(a,b,rel_tol=1e-6,abs_tol=1e-6) for a,b in zip(s[k],m[k]))]
    status = 'OK ' if not (only_s or only_m or bad) else 'DIFF'
    ok &= status == 'OK '
    print(f'{q:4} {status} sedona={ns} mobilitydb={nm} only_sedona={len(only_s)} only_mobilitydb={len(only_m)} float_mismatch={len(bad)}')
    for tag, lst in (('only_sedona', only_s), ('only_mobilitydb', only_m), ('float', bad)):
        for k in lst[:3]: print(f'       {tag}: {k}', s.get(k) if tag=='float' else '', m.get(k) if tag=='float' else '')
sys.exit(0 if ok else 1)
