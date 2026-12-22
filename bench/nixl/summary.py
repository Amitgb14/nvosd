import csv,sys,collections as C,statistics as S
d=C.defaultdict(list);bad=0
for f in sys.argv[1:]:
  for r in csv.reader(open(f)):
    if r[1]=='FAILED' or r[-1]!='ok': bad+=1;print('BAD',r);continue
    d[r[0],r[1],int(r[4]),int(r[5]),int(r[6]),int(r[3]),int(r[2])].append((float(r[8]),float(r[9]),float(r[11])))
print('bad',bad);print(f"{'label':18}{'op':6}{'MiB':>5}{'keys':>5}{'fl':>4}{'w':>3} | off GB/s [min-max] cpu | on GB/s [min-max] cpu | on/off | p50ms off/on")
for k in sorted({x[:-1] for x in d}):
  a,b=d.get(k+(0,)),d.get(k+(1,))
  if not a or not b: continue
  g=lambda v,i:S.median(x[i] for x in v); R=lambda v:f"{g(v,0):6.2f} [{min(x[0] for x in v):5.2f}-{max(x[0] for x in v):5.2f}] {g(v,2):4.1f}"
  sep='' if max(x[0] for x in a)<min(x[0] for x in b) or max(x[0] for x in b)<min(x[0] for x in a) else ' ~'
  print(f"{k[0]:18}{k[1]:6}{k[2]/1024:5.1f}{k[3]:5}{k[4]:4}{k[5]:3} | {R(a)} | {R(b)} | {g(b,0)/g(a,0):5.2f}{sep:2} | {g(a,1):.1f}/{g(b,1):.1f}")
