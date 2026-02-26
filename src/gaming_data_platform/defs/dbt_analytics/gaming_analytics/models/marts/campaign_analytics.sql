-- Campaign Analytics: Marketing performance with ROI and player quality metrics
-- Enables real-time budget reallocation decisions across 20+ markets

with campaigns as (
    select * from {{ ref('stg_campaign_performance') }}
),

player_metrics as (
    select * from {{ ref('stg_player_metrics') }}
),

analytics as (
    select
        c.campaign_id,
        c.campaign_name,
        c.campaign_type,
        c.market_code,
        c.spend_usd,
        c.players_acquired,
        c.cost_per_acquisition,
        c.attributed_revenue_usd,
        c.return_on_ad_spend,
        p.engagement_tier as acquired_player_engagement,
        p.churn_risk_score as avg_churn_risk,
        case
            when c.return_on_ad_spend >= 3.0 then 'high_roi'
            when c.return_on_ad_spend >= 1.5 then 'moderate_roi'
            when c.return_on_ad_spend >= 1.0 then 'break_even'
            else 'negative_roi'
        end as roi_category,
        c.attributed_revenue_usd - c.spend_usd as net_campaign_profit,
        c.attribution_date
    from campaigns c
    cross join player_metrics p
)

select * from analytics
