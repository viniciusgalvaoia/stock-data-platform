-- Staging model for stock prices
-- Cleans and standardizes price data from multiple sources

with stock_prices as (
    select
        symbol,
        datetime,
        open,
        high,
        low,
        close,
        volume,
        data_type,
        source,
        ingested_at,
        -- Add data quality checks
        case 
            when open > 0 and high > 0 and low > 0 and close > 0 then true
            else false
        end as has_valid_prices,
        case 
            when high >= low and high >= open and high >= close then true
            else false
        end as has_valid_high,
        case 
            when low <= high and low <= open and low <= close then true
            else false
        end as has_valid_low,
        case 
            when volume >= 0 then true
            else false
        end as has_valid_volume,
        -- Calculate price metrics
        high - low as price_range,
        close - open as price_change,
        case 
            when open > 0 then (close - open) / open * 100
            else null
        end as price_change_percent,
        case 
            when high > 0 and low > 0 then (high - low) / low * 100
            else null
        end as volatility_percent,
        -- Extract date parts
        date(datetime) as price_date,
        hour(datetime) as price_hour,
        dayofweek(datetime) as price_day_of_week
    from {{ source('raw', 'stock_prices') }}
    where ingested_at >= dateadd(day, -30, current_timestamp()) -- Only recent data
),

-- Add data quality flags
prices_with_quality as (
    select
        *,
        case 
            when has_valid_prices and has_valid_high and has_valid_low and has_valid_volume then 'high'
            when has_valid_prices and has_valid_volume then 'medium'
            else 'low'
        end as data_quality
    from stock_prices
)

select
    symbol,
    datetime,
    open,
    high,
    low,
    close,
    volume,
    data_type,
    source,
    ingested_at,
    has_valid_prices,
    has_valid_high,
    has_valid_low,
    has_valid_volume,
    price_range,
    price_change,
    price_change_percent,
    volatility_percent,
    price_date,
    price_hour,
    price_day_of_week,
    data_quality,
    current_timestamp() as processed_at
from prices_with_quality
where data_quality in ('high', 'medium') -- Filter out low quality data
