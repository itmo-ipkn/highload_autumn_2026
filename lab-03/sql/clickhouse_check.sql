select event_type, count(*)
from lab03.events
group by event_type;

select toStartOfHour(event_time) AS hour, count(*) AS events
from lab03.events
group by hour
order by hour;

select extract(month from event_time), count(*)
from events
group by extract(month from event_time);

select user_id, count() AS purchases, sum(amount) AS total_amount
from lab03.events
where event_type = 'purchase'
group by user_id
order by total_amount desc
limit 10;

select country, count() AS events, quantiles(0.5, 0.9, 0.99)(amount) AS quantil
from lab03.events
group by country
order by country;