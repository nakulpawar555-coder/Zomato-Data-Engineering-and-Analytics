with spine as (
  select dateadd(day, row_number() over (order by seq4()) - 1, '2024-01-01'::date) as date_day
  from table(generator(rowcount => 1096))
)
select date_day, year(date_day) as year, month(date_day) as month,
       monthname(date_day) as month_name, dayname(date_day) as day_name,
       dayofweekiso(date_day)>=6 as is_weekend, day(date_day) as day_number,
       'Q'||quarter(date_day) as quarter_name, to_char(date_day,'YYYY-MM') as year_month,
       year(date_day)*100+month(date_day) as year_month_sort
from spine
