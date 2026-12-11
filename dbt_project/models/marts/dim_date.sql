{{ config(grants={'select': ['analyst', 'pii_reader']}) }}

-- One row per calendar day, from the earliest date quality accepts (2000-01-01) to 2030.
-- The weekend follows the UAE: Friday and Saturday until 2021, Saturday and Sunday from 2022. Holidays are the fixed-date ones in seeds/holidays.csv.
with days as (
    select cast(day as date) as date_actual
    from
        generate_series(
            timestamp '2000-01-01', timestamp '2030-12-31', interval '1 day'
        ) as series (day)
)

select
    cast(to_char(d.date_actual, 'YYYYMMDD') as integer) as date_key,
    d.date_actual,
    cast(extract(isodow from d.date_actual) as integer) as day_of_week,
    to_char(d.date_actual, 'FMDay') as day_name,
    cast(extract(month from d.date_actual) as integer) as month_number,
    to_char(d.date_actual, 'FMMonth') as month_name,
    cast(extract(quarter from d.date_actual) as integer) as quarter,
    cast(extract(year from d.date_actual) as integer) as year,
    case
        when d.date_actual < date '2022-01-01' then extract(isodow from d.date_actual) in (5, 6)
        else extract(isodow from d.date_actual) in (6, 7)
    end as is_weekend,
    h.date_actual is not null as is_holiday,
    h.holiday_name
from days as d
left join {{ ref('holidays') }} as h on h.date_actual = d.date_actual
