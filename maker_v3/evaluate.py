from pathlib import Path
import csv,json,statistics as st
from collections import defaultdict
P=Path(__file__).resolve().parent
data=[json.loads(t) for t in (P/'arcus.jsonl').read_text().splitlines()]
def save(name,a):
 with (P/name).open('w',newline='') as f:
  w=csv.DictWriter(f,fieldnames=list(a[0]));w.writeheader();w.writerows(a)
save('arcus_predictions.csv',[r for r in data if r['kind']=='prediction'])
a=[r for r in data if r['kind']=='candidate' and r['s'] not in ('US500','US100','NATGAS','CL','COPPER','BRENT')]
result=[];audit=[]
for target in ['ALL','SNDK','NVDA','TSLA','GOOGL','MU']:
 for mode in ['base','flow','common','A','AF','F']:
  c=[r for r in a if (target=='ALL' or r['s']==target) and (mode=='base' or mode=='flow' and r['flow']>-.5 or mode=='common' and r['pred'] or r['pred'].get(mode,-100)>=-.5)]
  busy=defaultdict(int);block=[];unresolved=0
  for r in sorted(c,key=lambda x:x['sec']):
   s=r['s']
   if busy[s]>r['sec']*10**9:continue
   busy[s]=r['qt'] or 10**22
   if not r['qt']:
    unresolved+=1;continue
   assert r['qt']>=r['stop']
   gross=r['d']*(r['qp']-r['p'])/r['p']*10000
   pair=gross+r['d']*(r['hp']-r['ap'])/r['p']*10000 if r['at'] else None
   block.append(dict(symbol=s,mode=mode,utc_sec=r['sec'],direction=r['d'],notional=r['qty']*r['p'],gross_bp=gross,net_bp=gross-1,mark=r['mark'],wait_s=(r['qt']-r['stop'])/1e9,paired_bp=pair))
  if target=='ALL':audit+=block
  if not block:continue
  v=sum(x['notional'] for x in block);dd=sum(x['notional']*x['net_bp']/1e4 for x in block)
  h=[x['paired_bp'] for x in block if x['paired_bp'] is not None]
  z=dict(target=target,mode=mode,closed=len(block),unresolved=unresolved,usd=round(v,2),waited=sum(x['wait_s']>0 for x in block),max_s=round(max(x['wait_s'] for x in block),3),avg=round(st.mean(x['gross_bp'] for x in block),3),weighted=round(dd*1e4/v+1,3),net=round(dd,4),paired=len(h),paired_mean=round(st.mean(h),3) if h else None)
  result.append(z)
  if target in ['ALL','SNDK'] or mode=='base':print(*z.values())
save('roundtrips.csv',audit);save('roundtrip_results.csv',result)
for r in data:
 if r['kind']=='prediction' and r['s'] in ('SNDK','NVDA','TSLA'):print(*r.values())
