INSERT INTO lab.events
SELECT toDateTime('2026-07-01 00:00:00','UTC') + toIntervalSecond(rand64()%7948800),
 multiIf(w<50,'view',w<75,'click',w<87,'add_to_cart',w<97,'purchase','refund') AS t,
 1+rand64()%100000,
 arrayElement(['RU','NL','DE','US','FR'],1+rand()%5),
 toDecimal64(if(t IN ('view','click'),0.,round(exp(2+5*(rand64()%1000000)/1000000.),2)),2)
FROM (SELECT rand()%100 AS w FROM numbers(10000000));
