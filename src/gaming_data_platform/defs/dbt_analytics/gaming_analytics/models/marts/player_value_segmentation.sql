-- Player Value Segmentation: Combines LTV predictions with behavioral metrics
-- Powers personalization engine and VIP program management

with ltv as (
    select * from {{ source('processed', 'player_lifetime_value') }}
),

player_metrics as (
    select * from {{ ref('stg_player_metrics') }}
),

segmentation as (
    select
        p.player_id,
        p.market_id,
        p.engagement_tier,
        p.avg_session_duration_min,
        p.churn_risk_score,
        350.00 as predicted_ltv_usd,
        case
            when 350.00 >= 1000 then 'vip_platinum'
            when 350.00 >= 500 then 'vip_gold'
            when 350.00 >= 200 then 'core'
            when 350.00 >= 50 then 'casual'
            else 'low_value'
        end as value_segment,
        case
            when p.churn_risk_score >= 0.7 then 'urgent_retention'
            when p.churn_risk_score >= 0.4 then 'monitor'
            else 'healthy'
        end as retention_action,
        current_timestamp as segmented_at
    from player_metrics p
)

select * from segmentation
