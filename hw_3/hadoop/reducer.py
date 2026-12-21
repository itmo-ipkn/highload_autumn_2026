import sys,itertools
for key,rows in itertools.groupby((line.rstrip('\n').split('\t',1) for line in sys.stdin),lambda x:x[0]):
    n=s=0
    for _,v in rows:
        a,b=map(int,v.split(',')); n+=a; s+=b
    print(f'{key}\t{n},{s}')
