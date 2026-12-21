import redis,time,uuid,statistics,concurrent.futures,os
r=redis.Redis(host='redis',decode_responses=True)
for i in range(60):
    try:
        if r.ping(): break
    except redis.ConnectionError: time.sleep(1)
script=r.register_script('''local n=redis.call('INCR',KEYS[1]); if n==1 then redis.call('EXPIRE',KEYS[1],ARGV[1]) end; return {n,redis.call('TTL',KEYS[1])}''')
run=uuid.uuid4().hex; users=100; per=100; limit=30; ttl=60
print(f'Run={run} | users={users} | requests/user={per} | limit={limit}/{ttl}s | workers=16')
def task(u):
    key=f'rl:{run}:{u}'; a=b=0; lat=[]
    for _ in range(per):
        start=time.perf_counter(); n,left=script(keys=[key],args=[ttl]); lat.append((time.perf_counter()-start)*1000)
        a+=n<=limit; b+=n>limit
    return a,b,lat
start=time.perf_counter()
with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex: results=list(ex.map(task,range(users)))
elapsed=time.perf_counter()-start
lat=sorted(x for _,_,ls in results for x in ls); a=sum(x[0] for x in results); b=sum(x[1] for x in results)
print(f'Operations={a+b} Allowed={a} Rejected={b} elapsed={elapsed:.3f}s throughput={(a+b)/elapsed:.1f} ops/s')
print(f'Latency p50={statistics.median(lat):.3f}ms p95={lat[int(len(lat)*.95)-1]:.3f}ms p99={lat[int(len(lat)*.99)-1]:.3f}ms')
key=f'rl:{run}:0'; print(f'Sample key={key} count={r.get(key)} TTL={r.ttl(key)}')
if elapsed<ttl: assert (a,b)==(3000,7000),(a,b)
print('Persistence:',r.info('persistence')['aof_enabled'],'| eviction:',r.config_get('maxmemory-policy'))
