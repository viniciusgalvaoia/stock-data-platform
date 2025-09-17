-- Dimension table for stock and crypto symbols
-- Aggregates symbol information from all data sources

with symbol_sources as (
    -- Get symbols from news articles
    select
        symbol,
        'stock' as symbol_type,
        min(published_date) as first_seen_date,
        max(published_date) as last_seen_date,
        array_agg(distinct source) as data_sources
    from {{ ref('stg_news') }}
    cross join lateral flatten(input => symbols) as f
    where f.value is not null
    group by symbol
    
    union all
    
    -- Get symbols from price data
    select
        symbol,
        'stock' as symbol_type,
        min(price_date) as first_seen_date,
        max(price_date) as last_seen_date,
        array_agg(distinct source) as data_sources
    from {{ ref('stg_prices') }}
    group by symbol
    
    union all
    
    -- Get symbols from technical indicators
    select
        symbol,
        'stock' as symbol_type,
        min(indicator_date) as first_seen_date,
        max(indicator_date) as last_seen_date,
        array_agg(distinct source) as data_sources
    from {{ ref('stg_technical_indicators') }}
    group by symbol
    
    union all
    
    -- Get symbols from AlphaVantage data
    select
        symbol,
        'stock' as symbol_type,
        min(data_date) as first_seen_date,
        max(data_date) as last_seen_date,
        array_agg(distinct source) as data_sources
    from {{ ref('stg_alphavantage') }}
    group by symbol
),

-- Aggregate symbol information
symbol_aggregated as (
    select
        symbol,
        symbol_type,
        min(first_seen_date) as first_seen_date,
        max(last_seen_date) as last_seen_date,
        array_agg(distinct source) as data_sources
    from symbol_sources
    group by symbol, symbol_type
),

-- Add additional symbol metadata
symbols_with_metadata as (
    select
        symbol,
        symbol_type,
        first_seen_date,
        last_seen_date,
        data_sources,
        -- Determine if symbol is active (seen in last 7 days)
        case 
            when last_seen_date >= dateadd(day, -7, current_date()) then true
            else false
        end as is_active,
        -- Count of data sources
        array_size(data_sources) as source_count,
        -- Days since first seen
        datediff(day, first_seen_date, current_date()) as days_since_first_seen,
        -- Days since last seen
        datediff(day, last_seen_date, current_date()) as days_since_last_seen
    from symbol_aggregated
)

select
    symbol,
    symbol_type,
    first_seen_date,
    last_seen_date,
    data_sources,
    is_active,
    source_count,
    days_since_first_seen,
    days_since_last_seen,
    current_timestamp() as created_at,
    current_timestamp() as updated_at
from symbols_with_metadata
order by symbol
