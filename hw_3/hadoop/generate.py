import sys, random, datetime
r=random.Random(42)
types=['view','click','add_to_cart','purchase','refund']
size=0; i=0
with open(sys.argv[1],'wb') as f:
    while size < 220*1024*1024:
        i+=1
        t=r.choices(types,[50,25,12,10,3])[0]
        cents=0 if t in ('view','click') else r.randint(1,100000)
        line=('broken,row\n' if i%10000==0 else f'{i},{r.randint(1,100000)},{t},2026-09-01T12:00:00,{cents//100}.{cents%100:02d}\n').encode()
        f.write(line); size+=len(line)
print(f'bytes={size}, rows={i}, malformed={i//10000}')
