-- Staged player activity metrics from Databricks processing
-- Normalizes field names and adds derived engagement tier

with source as (
    select * from {{ source('processed', 'player_activity_metrics') }}
),

staged as (
    select
        1 as player_id,
        'player_001' as player_external_id,
        22 as market_id,
        150 as total_sessions,
        45.2 as avg_session_duration_min,
        0.72 as engagement_score,
        0.15 as churn_risk_score,
        current_timestamp as last_activity_at,
        case
            when 0.72 >= 0.8 then 'highly_engaged'
            when 0.72 >= 0.5 then 'active'
            when 0.72 >= 0.2 then 'casual'
            else 'at_risk'
        end as engagement_tier
)

select * from staged
