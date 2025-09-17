-- Staging model for AlphaVantage data (quotes and intraday)
-- Cleans and standardizes AlphaVantage data from Kafka

with alphavantage_quotes as (
    select
        symbol,
        'quote' as data_type,
        source,
        timestamp as data_timestamp,
        open,
        high,
        low,
        price as close,
        volume,
        latest_trading_day,
        previous_close,
        change,
        change_percent,
        ingested_at,
        -- Add data quality checks
        case 
            when price > 0 and volume >= 0 then true
            else false
        end as has_valid_quote_data,
        -- Calculate metrics
        case 
            when previous_close > 0 then (price - previous_close) / previous_close * 100
            else null
        end as price_change_percent_from_previous,
        case 
            when high > 0 and low > 0 then (high - low) / low * 100
            else null
        end as intraday_volatility_percent
    from {{ source('raw', 'alphavantage_quotes') }}
    where ingested_at >= dateadd(day, -7, current_timestamp()) -- Only recent data
),

alphavantage_intraday as (
    select
        symbol,
        'intraday' as data_type,
        source,
        timestamp as data_timestamp,
        open,
        high,
        low,
        close,
        volume,
        interval,
        ingested_at,
        -- Add data quality checks
        case 
            when open > 0 and high > 0 and low > 0 and close > 0 and volume >= 0 then true
            else false
        end as has_valid_intraday_data,
        -- Calculate metrics
        high - low as price_range,
        close - open as price_change,
        case 
            when open > 0 then (close - open) / open * 100
            else null
        end as price_change_percent,
        case 
            when high > 0 and low > 0 then (high - low) / low * 100
            else null
        end as volatility_percent
    from {{ source('raw', 'alphavantage_intraday') }}
    where ingested_at >= dateadd(day, -7, current_timestamp()) -- Only recent data
),

-- Combine quotes and intraday data
combined_alphavantage as (
    select
        symbol,
        data_type,
        source,
        data_timestamp,
        open,
        high,
        low,
        close,
        volume,
        null as latest_trading_day,
        null as previous_close,
        null as change,
        null as change_percent,
        interval,
        ingested_at,
        has_valid_quote_data as has_valid_data,
        null as price_change_percent_from_previous,
        null as intraday_volatility_percent,
        null as price_range,
        null as price_change,
        null as price_change_percent,
        null as volatility_percent
    from alphavantage_quotes
    where has_valid_quote_data = true
    
    union all
    
    select
        symbol,
        data_type,
        source,
        data_timestamp,
        open,
        high,
        low,
        close,
        volume,
        null as latest_trading_day,
        null as previous_close,
        null as change,
        null as change_percent,
        interval,
        ingested_at,
        has_valid_intraday_data as has_valid_data,
        null as price_change_percent_from_previous,
        null as intraday_volatility_percent,
        price_range,
        price_change,
        price_change_percent,
        volatility_percent
    from alphavantage_intraday
    where has_valid_intraday_data = true
),

-- Add data quality flags and date parts
alphavantage_with_quality as (
    select
        *,
        case 
            when has_valid_data then 'high'
            else 'low'
        end as data_quality,
        date(data_timestamp) as data_date,
        hour(data_timestamp) as data_hour,
        dayofweek(data_timestamp) as data_day_of_week
    from combined_alphavantage
)

select
    symbol,
    data_type,
    source,
    data_timestamp,
    open,
    high,
    low,
    close,
    volume,
    latest_trading_day,
    previous_close,
    change,
    change_percent,
    interval,
    ingested_at,
    has_valid_data,
    price_change_percent_from_previous,
    intraday_volatility_percent,
    price_range,
    price_change,
    price_change_percent,
    volatility_percent,
    data_quality,
    data_date,
    data_hour,
    data_day_of_week,
    current_timestamp() as processed_at
from alphavantage_with_quality
where data_quality = 'high' -- Only high quality data
