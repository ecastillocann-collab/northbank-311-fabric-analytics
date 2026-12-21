"""Recreate the fictional city extracts. Optional. Requires NumPy 2.x."""
import csv
from pathlib import Path
import numpy as np
from datetime import date, timedelta
out = Path(__file__).resolve().parents[1] / 'data'
out.mkdir(exist_ok=True)
rng=np.random.default_rng(3817)
n=1_000_000
start=date(2024,4,1)
days=[(start+timedelta(days=i)).isoformat() for i in range(1100)]
districts=['Westport','Lakeside','Oakfield','Brookside','Hillcrest','Midtown','Eastbank','Northgate']
services=['Roads','Waste','Lighting','Water','Parks']
opened=np.r_[rng.integers(0,365,450000),rng.integers(365,730,550000)]
dist=rng.integers(0,8,n)
service=rng.integers(0,5,n)
urgent=rng.random(n)<.14
duration=rng.exponential(np.array([20,5,12,9,15])[service])
duration*=np.where(urgent,.55,1)
duration*=np.where((dist==6)&(service==0)&(opened>=550),4.,1.)
duration*=np.where((dist==3)&(service==2)&(opened>=550),3.1,1.)
closed=opened+np.minimum(300,duration.astype(int))
def row(i,version,cut):
    return [int(i+1),version,days[opened[i]],days[closed[i]] if closed[i]<=cut else '',districts[dist[i]],services[service[i]],'P1' if urgent[i] else 'P2']
header=['request_id','revision','opened','closed','district','service','priority']
a=np.arange(450000)
carry=a[closed[a]>364]
b=np.r_[carry,np.arange(450000,n)]
# Late receipts from field crews. The closures were effective before year end.
c=rng.choice(np.flatnonzero((closed>729)&(opened<729)),4000,replace=False)
def make(i,batch):
    if batch=='A': return row(i,1,364)
    v=2 if i<450000 else 1
    if batch=='B': return row(i,v,729)
    r=row(i,v+1,729)
    r[3]=days[max(711+int(i%19),int(opened[i]))]
    return r
for key,ids in [('A',a),('B',b),('C',c)]:
    with (out/(key+'.csv')).open('w',newline='') as f:
        w=csv.writer(f); w.writerow(header)
        for i in ids: w.writerow(make(i,key))
        for i in ids[:1000 if key!='C' else 100]: w.writerow(make(i,key))
        if key=='C':
            for i in ids[100:150]:w.writerow(make(i,'B'))
        for j in range(12):
            r=make(ids[j],key)
            r[0]=1000001+12*'ABC'.index(key)+j
            if j%3==0:r[3]='2001-01-01'
            if j%3==1:r[6]='P9'
            if j%3==2:r[2]='2025-02-30'
            w.writerow(r)
    print(key,len(ids))
