"""Read-only research of observed aggressors. Input: directory with dt/hr partitions."""
import glob,json,duckdb,numpy as np,pandas as pd,sys,math
N=10**9
start=1797409077
end=1797411860
split=(start+end)//2
db=duckdb.connect(config={'threads':2,'memory_limit':'1400MB','temp_directory':''})
tr=db.execute("""select symbol,local_ts_ns t,exch_ts_ns et,side,price,size,trade_id from read_parquet('trades/*/*/trades_*.parquet')
 where source='live' and exch='qfex' and execution_type='NEW' and local_ts_ns>=? and local_ts_ns<? order by local_ts_ns""",[start*N,end*N]).fetchdf()
tr=tr.drop_duplicates(['symbol','trade_id'])
files=[f for f in glob.glob('book/*/*/book_*.parquet') if (start-180)*N<=int(f.split('/')[-1].split('_')[1])<=(end+60)*N]
book=db.execute("""select exch,symbol,local_ts_ns t,bid1_p b,ask1_p a,bid1_q u,ask1_q v from read_parquet(?) where exch in ('lighter','qfex','arcus') order by local_ts_ns""",[files]).fetchdf()
end=min(end,int(book.t.max()//N))
grid=np.arange(start,end-6)*N
train=grid<(split-6)*N
test=grid>=split*N
def emit(kind,**kw):print(json.dumps(dict(kind=kind,**kw),default=float,allow_nan=False,separators=(',',':')))
def snap(z,t):
 if z is None:return [np.full(len(t),np.nan)]*4
 k=z.t.searchsorted(t,'right')-1
 b,a,u,v=z.b[k],z.a[k],z.u[k],z.v[k]
 ok=(k>=0)&(z.t[k]>=t-N)&(a>b)&(b>0)&(a/b<1.003)&(u>0)&(v>0)
 return [np.where(ok,x,np.nan) for x in (b,a,u,v)]
def mid(z,t):
 b,a,*_=snap(z,t);return (a+b)/2
def ret(a,b):return np.log(a/b)*10000
def avg(a):return round(float(np.mean(a)),5) if len(a) else None
def stream(z):
 now=mid(z,grid)
 return np.stack([ret(now,mid(z,grid-200000000)),ret(now,mid(z,grid-N))],1)
def pressure(x):
 t=x.t.values
 p=np.where(x.side.values=='BUY',1.,-1.)*x.price.values*x['size'].values
 a=t.searchsorted(grid-5*N);b=t.searchsorted(grid)
 def vol(v):
  z=np.r_[0,v.cumsum()];return z[b]-z[a]
 return vol(p)/(vol(abs(p))+250)
def fit(X,y,ok):
 # Ridge in bp; no intercept, features clipped to avoid training on outliers
 X=np.clip(X,-10,10);x=X[ok]
 return X@np.linalg.solve(x.T@x+10*np.eye(x.shape[1]),x.T@np.clip(y[ok],-10,10))
def queue(tape,q,sec,b,a,u,v,scale):
 # Trade time for matching; only received messages enter signals. No queue relief from cancels.
 d=1 if tape[0].side=='SELL' else -1
 px=b if d==1 else a;depth=u if d==1 else v
 if not np.isfinite(px):return None
 k=q.t.searchsorted(sec+100000000,'right')-1
 if k<0 or q.t[k]<sec-900000000:return None
 same=q.b[k] if d==1 else q.a[k];opp=q.a[k] if d==1 else q.b[k]
 if (opp-px)*d<=0:return None
 if same==px:depth=max(depth,q.u[k] if d==1 else q.v[k])
 ahead=depth*scale;remain=250/px;fills=[]
 for trade in sorted(tape,key=lambda r:r.et):
  if trade.et<sec+100000000 or trade.et>=sec+N or trade.t<trade.et:continue
  if (trade.price-px)*d>1e-8:continue
  if (trade.price-px)*d<-1e-8:ahead=0
  used=min(ahead,trade.size);ahead-=used
  amount=min(remain,trade.size-used)
  if amount>1e-10:
   fills.append((trade.t,amount));remain-=amount
  if remain<1e-10:break
 return (d,px,fills) if fills else None

emit('scope',start=start,end=end,split=split,files=len(files),trades=len(tr),symbols=tr.symbol.nunique(),median_delay=np.median((tr.t-tr.et)/1e6))
books={(s,e):v[['t','b','a','u','v']].to_records(index=False) for (s,e),v in book.groupby(['symbol','exch'])}
del book
for s,x in tr.groupby('symbol'):
 Q,L,A=[books.get((s,e)) for e in ('qfex','lighter','arcus')]
 if Q is None:continue
 b,a,u,v=snap(Q,grid);m=(b+a)/2;flow=pressure(x)
 y=ret(mid(Q,grid+N),m)
 l,r=stream(L),stream(A)
 common=np.isfinite(r.sum(1)+m)
 ok=train&common&np.isfinite(y)
 valid=test&common&np.isfinite(y)
 score={}
 if ok.sum()>=60 and valid.sum()>=30:
  for model,features in [('A',r),('AF',np.c_[r,flow]),('F',flow[:,None])]:
   z=fit(features,y,ok);score[model]=z
   use=valid&(abs(z)>=.5)
   emit('prediction',s=s,model=model,train=int(ok.sum()),n=int(valid.sum()),mae=avg(abs(y[valid]-z[valid])),baseline=avg(abs(y[valid])),se=avg((y[valid]-z[valid])**2),se0=avg(y[valid]**2),signals=int(use.sum()),move=avg(y[use]*np.sign(z[use])),hits=int((y[use]*z[use]>0).sum()),against=int((y[use]*z[use]<0).sum()))
 groups={}
 for trade in x.itertuples():
  i=int(trade.et//N-start)
  if 0<=i<len(grid):groups.setdefault((i,trade.side),[]).append(trade)
 emit('market',s=s,n=len(x),seconds=len(groups),quotes=int(np.isfinite(m).sum()),joint=int(common.sum()),test_joint=int(valid.sum()))
 for (i,side),tape in groups.items():
  if i<0 or not test[i]:continue
  sec=int(grid[i])
  if not (train[i] or test[i]):continue
  for scale in [1.]:
   res=queue(tape,Q,sec,b[i],a[i],u[i],v[i],scale)
   if not res:continue
   d,p,fills=res
   ts=np.array([ft for ft,w in fills],dtype='int64');weights=np.array([w for ft,w in fills]);qty=weights.sum()
   stop=int(max(ts)+5*N)
   after=mid(Q,ts+N)
   mark=avg(d*ret(after,p)) if np.isfinite(after).all() else None
   qexit=snap(Q,np.array([stop]))
   def deal(vals,d,n):
    bid,ask,bs,az=[z[0] for z in vals]
    return (ask if d>0 else bid) if (az if d>0 else bs)>=n else np.nan
   close=deal(qexit,-d,qty)
   gross=d*(close-p)*1e4/p
   def execute(z,t,d,n):
    if z is None:return None,None
    k=z.t.searchsorted(t,'right')-1
    while k<len(z):
     if z.t[k]>=t-N and z.t[k]<end*N and z.a[k]>z.b[k]>0 and (z.v[k] if d>0 else z.u[k])>=n:
      return max(t,int(z.t[k])),z.a[k] if d>0 else z.b[k]
     k+=1
    return None,None
   qt,qp=execute(Q,stop,-d,qty)
   ht,hp=execute(A,int(max(ts))+100000000,-d,qty)
   at,ap=execute(A,stop,d,qty) if ht and ht<=stop else (None,None)
   emit('candidate',s=s,sec=sec//N,d=d,qty=float(qty),p=float(p),mark=mark,flow=round(d*flow[i],4),
     pred={k:round(d*z[i],4) for k,z in score.items() if np.isfinite(z[i])},qt=qt,qp=qp,ht=ht,hp=hp,at=at,ap=ap,stop=stop)
