"""Check recent on-disk rows without opening the live SQLite writer."""
import json, time, sys, math
from datetime import datetime, timezone
from pathlib import Path
from collections import Counter
import pyarrow.parquet as pq

base=Path(sys.argv[1]) if len(sys.argv)>1 else Path('data')
root=base/'trades'
health=json.loads((root/'_state/health.json').read_text())
now=time.time_ns()
print('UTC',datetime.now(timezone.utc).isoformat(),'health age',(now-health['updated_ns'])/1e9)
for e in ['lighter','qfex']:
    print(e,health[e])
print('written, duplicates, queue',health['written'],health['duplicates'],health['queue'])
for table in ('book','stats','trades'):
    latest=max((base/table).glob('dt=*/hr=*/*.parquet'),key=lambda f:f.name)
    print(table,latest.name,'age_s',round(time.time()-latest.stat().st_mtime,2))
files=sorted(root.glob('dt=*/hr=*/trades_*.parquet'))[-120:]
keys=set(); counts=Counter(); focus=Counter();syms=set();dups=0
for f in files:
    for r in pq.ParquetFile(f).read().to_pylist():
        e,s=r['exch'],r['symbol']
        k=e,s,r['trade_id']
        dups+=int(k in keys)
        keys.add(k)
        counts[e,r['source'],r['side']]+=1
        if r['source']=='live':
            syms.add((e,s))
            if s in {'COIN','DRAM','AVGO'}:focus[e,s]+=1
        assert r['side'] in {'BUY','SELL'} and r['trade_id']
        assert all(math.isfinite(r[k]) and r[k]>0 for k in ['price','size'])
        assert r['local_ts_ns']>10**18 and r['exch_ts_ns']>10**18
print('files',len(files),'unique',len(keys),'duplicate',dups)
print('counts',counts,'live_symbols',Counter(e for e,s in syms),'focus',focus)
assert dups==0 and now-health['updated_ns']<120*10**9
for e in ['lighter','qfex']:
    assert health[e]['connected'] and health[e]['confirmed']==health[e]['expected']>0
    if not any(ex==e for ex,s in syms):print('No live trades yet',e)
