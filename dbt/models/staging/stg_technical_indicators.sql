-- Staging model for technical indicators
-- Cleans and standardizes technical indicator data

with technical_indicators as (
    select
        symbol,
        datetime,
        indicator,
        value,
        macd,
        macd_signal,
        macd_histogram,
        bb_upper,
        bb_middle,
        bb_lower,
        stoch_k,
        stoch_d,
        data_type,
        source,
        ingested_at,
        -- Add data quality checks
        case 
            when indicator in ('sma', 'ema', 'rsi') and value is not null then true
            when indicator = 'macd' and macd is not null and macd_signal is not null then true
            when indicator = 'bbands' and bb_upper is not null and bb_middle is not null and bb_lower is not null then true
            when indicator = 'stoch' and stoch_k is not null and stoch_d is not null then true
            else false
        end as has_valid_indicator_data,
        -- Extract date parts
        date(datetime) as indicator_date,
        hour(datetime) as indicator_hour,
        dayofweek(datetime) as indicator_day_of_week
    from {{ source('raw', 'technical_indicators') }}
    where ingested_at >= dateadd(day, -30, current_timestamp()) -- Only recent data
),

-- Add data quality flags
indicators_with_quality as (
    select
        *,
        case 
            when has_valid_indicator_data then 'high'
            else 'low'
        end as data_quality
    from technical_indicators
)

select
    symbol,
    datetime,
    indicator,
    value,
    macd,
    macd_signal,
    macd_histogram,
    bb_upper,
    bb_middle,
    bb_lower,
    stoch_k,
    stoch_d,
    data_type,
    source,
    ingested_at,
    has_valid_indicator_data,
    indicator_date,
    indicator_hour,
    indicator_day_of_week,
    data_quality,
    current_timestamp() as processed_at
from indicators_with_quality
where data_quality = 'high' -- Only high quality indicator data
