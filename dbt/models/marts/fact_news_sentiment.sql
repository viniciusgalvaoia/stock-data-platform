-- Fact table for news sentiment analysis
-- Aggregates news sentiment data by symbol and date

with news_sentiment as (
    select
        id as news_id,
        symbol,
        published_date,
        sentiment,
        source,
        category,
        data_quality,
        content_length,
        symbol_count
    from {{ ref('stg_news') }}
    cross join lateral flatten(input => symbols) as f
    where f.value is not null
      and data_quality in ('high', 'medium')
      and sentiment is not null
),

-- Aggregate sentiment by symbol and date
sentiment_aggregated as (
    select
        symbol,
        published_date,
        count(*) as article_count,
        avg(sentiment) as avg_sentiment_score,
        min(sentiment) as min_sentiment_score,
        max(sentiment) as max_sentiment_score,
        stddev(sentiment) as sentiment_volatility,
        -- Count by sentiment categories
        sum(case when sentiment > 0.1 then 1 else 0 end) as positive_articles,
        sum(case when sentiment < -0.1 then 1 else 0 end) as negative_articles,
        sum(case when sentiment between -0.1 and 0.1 then 1 else 0 end) as neutral_articles,
        -- Count by source
        sum(case when source = 'eodhd' then 1 else 0 end) as eodhd_articles,
        sum(case when source = 'coindesk' then 1 else 0 end) as coindesk_articles,
        sum(case when source = 'cointelegraph' then 1 else 0 end) as cointelegraph_articles,
        -- Average content metrics
        avg(content_length) as avg_content_length,
        avg(symbol_count) as avg_symbol_count
    from news_sentiment
    group by symbol, published_date
),

-- Add sentiment labels and additional metrics
sentiment_with_labels as (
    select
        symbol,
        published_date,
        article_count,
        avg_sentiment_score,
        min_sentiment_score,
        max_sentiment_score,
        sentiment_volatility,
        positive_articles,
        negative_articles,
        neutral_articles,
        eodhd_articles,
        coindesk_articles,
        cointelegraph_articles,
        avg_content_length,
        avg_symbol_count,
        -- Sentiment label based on average score
        case 
            when avg_sentiment_score > 0.1 then 'positive'
            when avg_sentiment_score < -0.1 then 'negative'
            else 'neutral'
        end as sentiment_label,
        -- Sentiment strength
        case 
            when abs(avg_sentiment_score) > 0.5 then 'strong'
            when abs(avg_sentiment_score) > 0.2 then 'moderate'
            else 'weak'
        end as sentiment_strength,
        -- Sentiment consistency
        case 
            when sentiment_volatility < 0.2 then 'consistent'
            when sentiment_volatility < 0.5 then 'moderate'
            else 'volatile'
        end as sentiment_consistency,
        -- News volume category
        case 
            when article_count >= 10 then 'high'
            when article_count >= 5 then 'medium'
            else 'low'
        end as news_volume_category
    from sentiment_aggregated
)

select
    symbol,
    published_date,
    article_count,
    avg_sentiment_score,
    min_sentiment_score,
    max_sentiment_score,
    sentiment_volatility,
    positive_articles,
    negative_articles,
    neutral_articles,
    eodhd_articles,
    coindesk_articles,
    cointelegraph_articles,
    avg_content_length,
    avg_symbol_count,
    sentiment_label,
    sentiment_strength,
    sentiment_consistency,
    news_volume_category,
    current_timestamp() as created_at,
    current_timestamp() as updated_at
from sentiment_with_labels
order by symbol, published_date desc
