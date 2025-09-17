-- Fact table for price movements and technical indicators
-- Combines price data with technical indicators

with price_data as (
    select
        symbol,
        price_date,
        open as open_price,
        high as high_price,
        low as low_price,
        close as close_price,
        volume,
        price_change_percent,
        volatility_percent,
        source as price_source
    from {{ ref('stg_prices') }}
    where data_quality in ('high', 'medium')
),

technical_indicators as (
    select
        symbol,
        indicator_date as price_date,
        indicator,
        value,
        macd,
        macd_signal,
        macd_histogram,
        bb_upper,
        bb_middle,
        bb_lower,
        stoch_k,
        stoch_d
    from {{ ref('stg_technical_indicators') }}
    where data_quality = 'high'
),

-- Pivot technical indicators
indicators_pivoted as (
    select
        symbol,
        price_date,
        max(case when indicator = 'rsi' then value end) as rsi,
        max(case when indicator = 'sma' then value end) as sma_20,
        max(case when indicator = 'ema' then value end) as ema_20,
        max(case when indicator = 'macd' then macd end) as macd,
        max(case when indicator = 'macd' then macd_signal end) as macd_signal,
        max(case when indicator = 'macd' then macd_histogram end) as macd_histogram,
        max(case when indicator = 'bbands' then bb_upper end) as bb_upper,
        max(case when indicator = 'bbands' then bb_middle end) as bb_middle,
        max(case when indicator = 'bbands' then bb_lower end) as bb_lower,
        max(case when indicator = 'stoch' then stoch_k end) as stoch_k,
        max(case when indicator = 'stoch' then stoch_d end) as stoch_d
    from technical_indicators
    group by symbol, price_date
),

-- Combine price data with technical indicators
price_movements as (
    select
        p.symbol,
        p.price_date,
        p.open_price,
        p.high_price,
        p.low_price,
        p.close_price,
        p.volume,
        p.price_change_percent,
        p.volatility_percent,
        p.price_source,
        i.rsi,
        i.sma_20,
        i.ema_20,
        i.macd,
        i.macd_signal,
        i.macd_histogram,
        i.bb_upper,
        i.bb_middle,
        i.bb_lower,
        i.stoch_k,
        i.stoch_d
    from price_data p
    left join indicators_pivoted i
        on p.symbol = i.symbol
        and p.price_date = i.price_date
),

-- Add calculated fields
price_movements_with_calculations as (
    select
        *,
        -- Price relative to moving averages
        case 
            when sma_20 > 0 then (close_price - sma_20) / sma_20 * 100
            else null
        end as price_vs_sma_20_percent,
        case 
            when ema_20 > 0 then (close_price - ema_20) / ema_20 * 100
            else null
        end as price_vs_ema_20_percent,
        -- Bollinger Bands position
        case 
            when bb_upper > 0 and bb_lower > 0 then 
                (close_price - bb_lower) / (bb_upper - bb_lower) * 100
            else null
        end as bb_position_percent,
        -- Technical signal flags
        case when rsi > 70 then true else false end as rsi_overbought,
        case when rsi < 30 then true else false end as rsi_oversold,
        case when macd > macd_signal then true else false end as macd_bullish,
        case when close_price > bb_upper then true else false end as price_above_bb_upper,
        case when close_price < bb_lower then true else false end as price_below_bb_lower,
        -- Volume analysis
        case 
            when volume > 0 then volume
            else null
        end as valid_volume
    from price_movements
)

select
    symbol,
    price_date,
    open_price,
    high_price,
    low_price,
    close_price,
    volume,
    price_change_percent,
    volatility_percent,
    price_source,
    rsi,
    sma_20,
    ema_20,
    macd,
    macd_signal,
    macd_histogram,
    bb_upper,
    bb_middle,
    bb_lower,
    stoch_k,
    stoch_d,
    price_vs_sma_20_percent,
    price_vs_ema_20_percent,
    bb_position_percent,
    rsi_overbought,
    rsi_oversold,
    macd_bullish,
    price_above_bb_upper,
    price_below_bb_lower,
    valid_volume,
    current_timestamp() as created_at,
    current_timestamp() as updated_at
from price_movements_with_calculations
order by symbol, price_date desc
