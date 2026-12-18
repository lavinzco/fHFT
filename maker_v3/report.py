from collections import Counter
from statistics import mean,median
from pathlib import Path
import json,csv
p=Path(__file__).resolve().parent
D=[json.loads(x) for x in (p/'output.jsonl').read_text().splitlines()]
def save(name,a):
 if not a:return
 with (p/(name+'.csv')).open('w',newline='') as f:
  w=csv.DictWriter(f,fieldnames=list(a[0]));w.writeheader();w.writerows(a)
def group(s):return 'index_energy' if s in ['US500','US100','NATGAS','BRENT','CL','COPPER'] else 'equity'
def avg(a):return round(mean(a),4) if a else None
print(D[0])
for k in ['market','prediction','fill']:
 rows=[r for r in D if r['kind']==k]
 if k=='fill':
  rows=[{**{k:v for k,v in r.items() if k not in ('pred','hedge')},**{'H_'+i:r['hedge'].get(i) for i in ['L','A']},**{i:r['pred'].get(i) for i in ['L','A','LA','LAF']}} for r in rows]
 save(k,rows)
print([(r['s'],r['n'],r['test_joint']) for r in D if r['kind']=='market' and r['n']>=20])
ps=[];fs=[];elements=[]
for g in ['equity','index_energy']:
 for model in ['L','A','LA','LAF']:
  a=[r for r in D if r['kind']=='prediction' and r['model']==model and group(r['s'])==g]
  if not a:continue
  n=sum(r['n'] for r in a);h=sum(r['signals'] for r in a)
  def metric(k):return sum(r[k]*r['n'] for r in a)/n
  ps.append(dict(group=g,model=model,symbols=len(a),n=n,mae=round(metric('mae'),4),zero_mae=round(metric('baseline'),4),r2_pct=round(100*(1-metric('se')/metric('se0')),3) if metric('se0') else None,signals=h,move=round(sum((r['move'] or 0)*r['signals'] for r in a)/h,4) if h else None,same=sum(r['hits'] for r in a),opposite=sum(r['against'] for r in a)))
 for q in [0,.5,1]:
  a=[r for r in D if r['kind']=='fill' and group(r['s'])==g and r['queue']==q and r['part']=='test']
  for mode in ['all','flow','common','L','A','LA','LAF']:
   b=[r for r in a if mode=='all' or (mode=='flow' and r['flow']>-.5) or (mode=='common' and r['pred']) or r['pred'].get(mode,-999)>=-.5]
   def stats(key):return [r[key] for r in b if r[key]!=None]
   x=stats('gross')
   def hg(k):return [r['hedge'][k] for r in b if k in r['hedge']]
   fs.append(dict(group=g,queue=q,mode=mode,fills=len(b),symbols=len(set(r['s'] for r in b)),usd=round(sum(stats('notional')),1),mark_n=len(stats('mark')),mark=avg(stats('mark')),closed=len(x),gross=avg(x),L_n=len(hg('L')),L_gross=avg(hg('L')),A_n=len(hg('A')),A_gross=avg(hg('A'))))
  for s,n in Counter(r['s'] for r in a).most_common():
   b=[r for r in a if r['s']==s]
   elements.append(dict(symbol=s,queue=q,n=n,usd=round(sum(stats('notional')),1),mark=avg(stats('mark')),closed=len(stats('gross')),gross=avg(stats('gross')),L=avg(hg('L')),A=avg(hg('A'))))
save('signals',ps);save('comparison',fs);save('by_symbol',elements)
for r in ps:print(*r.values())
for r in fs:
 if r['queue']==1 or r['mode']=='all':print(*r.values())
print([list(r.values()) for r in elements if r['queue']==1][:14])
