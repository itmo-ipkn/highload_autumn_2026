import sys,csv,datetime
from decimal import Decimal, InvalidOperation
for line in sys.stdin:
    try:
        eid,uid,t,ts,a=next(csv.reader([line]))
        if int(eid)<=0 or int(uid)<=0 or t not in ('view','click','add_to_cart','purchase','refund'): raise ValueError()
        datetime.datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S")
        d=Decimal(a)*100
        if not d.is_finite() or d!=d.to_integral_value(): raise ValueError()
        print(f'{t}\t1,{int(d)}')
    except (ValueError,InvalidOperation,csv.Error,OverflowError):
        print('reporter:counter:Quality,Malformed,1',file=sys.stderr)
