from pathlib import Path
import csv,json,math
p=Path(__file__).resolve().parent
def read(n):return [json.loads(r) for r in (p/n).read_text().splitlines()]
def rows(n):return list(csv.DictReader((p/n).open()))
x=read('output.jsonl');y=read('arcus.jsonl')
assert x[0]==y[0]
assert sum(int(r['n']) for r in rows('market.csv'))==x[0]['trades']
fills={}
for r in x:
 if r['kind']!='fill':continue
 k=(r['s'],r['t'],r['side'])
 assert (r['t']>=x[0]['split'])==(r['part']=='test')
 assert 0<=r['notional']<=250
 assert r['queue'] not in fills.setdefault(k,{})
 fills[k][r['queue']]=r['notional']
for v in fills.values():assert v.get(0,0)>=v.get(.5,0)>=v.get(1,0)
c={}
for r in y:
 if r['kind']!='candidate':continue
 k=r['s'],r['sec'],r['d']
 assert r['sec']>=x[0]['split'] and r['qty']>0
 assert abs(r['qty']*r['p']-fills[k][1])<.001
 c[k]=r
busy={};net={}
for a in rows('roundtrips.csv'):
 k=a['symbol'],int(a['utc_sec']),int(a['direction'])
 r=c[k];z=a['mode'];q=z,k[0]
 assert k[1]*10**9>=busy.get(q,0)
 busy[q]=r['qt'];assert r['qt']>=r['stop']
 net[z]=net.get(z,0)+r['d']*(r['qp']-r['p'])*r['qty']-r['p']*r['qty']/10000
for r in rows('roundtrip_results.csv'):
 if r['target']=='ALL':assert abs(net[r['mode']]-float(r['net']))<.00006
print('OK',net)
