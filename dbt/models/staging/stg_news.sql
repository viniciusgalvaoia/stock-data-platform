-- Staging model for news articles
-- Cleans and standardizes news data from multiple sources

with news_articles as (
    select
        id,
        title,
        content,
        summary,
        url,
        published_at,
        source,
        symbols,
        sentiment,
        category,
        author,
        tags,
        ingested_at,
        -- Add data quality checks
        case 
            when title is null or trim(title) = '' then false
            else true
        end as has_valid_title,
        case 
            when content is null or trim(content) = '' then false
            else true
        end as has_valid_content,
        case 
            when published_at is null then false
            else true
        end as has_valid_timestamp,
        -- Extract date parts for easier analysis
        date(published_at) as published_date,
        hour(published_at) as published_hour,
        dayofweek(published_at) as published_day_of_week,
        -- Calculate content metrics
        length(content) as content_length,
        length(title) as title_length,
        array_size(symbols) as symbol_count,
        array_size(tags) as tag_count
    from {{ source('raw', 'news_articles') }}
    where ingested_at >= dateadd(day, -30, current_timestamp()) -- Only recent articles
),

-- Add data quality flags
news_with_quality as (
    select
        *,
        case 
            when has_valid_title and has_valid_content and has_valid_timestamp then 'high'
            when has_valid_title and has_valid_timestamp then 'medium'
            else 'low'
        end as data_quality
    from news_articles
)

select
    id,
    title,
    content,
    summary,
    url,
    published_at,
    source,
    symbols,
    sentiment,
    category,
    author,
    tags,
    ingested_at,
    has_valid_title,
    has_valid_content,
    has_valid_timestamp,
    published_date,
    published_hour,
    published_day_of_week,
    content_length,
    title_length,
    symbol_count,
    tag_count,
    data_quality,
    current_timestamp() as processed_at
from news_with_quality
where data_quality in ('high', 'medium') -- Filter out low quality data
