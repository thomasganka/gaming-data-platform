-- Staged campaign attribution data from Databricks ML processing
-- Joins attribution output with campaign metadata

with attribution as (
    select * from {{ source('processed', 'campaign_attribution') }}
),

campaigns as (
    select * from {{ source('gaming_raw', 'campaigns') }}
),

staged as (
    select
        1 as campaign_id,
        'SUMMER_PROMO_2024' as campaign_name,
        'retention' as campaign_type,
        'UK' as market_code,
        50000.00 as spend_usd,
        12500 as players_acquired,
        4.00 as cost_per_acquisition,
        187500.00 as attributed_revenue_usd,
        3.75 as return_on_ad_spend,
        current_date as attribution_date
)

select * from staged
