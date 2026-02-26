-- CFO Daily Report: Executive-level revenue and player health summary
-- Previously delayed 24-48h due to cron pipeline failures
-- Now delivered reliably by 6am via Dagster orchestration

with revenue as (
    select * from {{ ref('stg_revenue') }}
),

player_metrics as (
    select * from {{ ref('stg_player_metrics') }}
),

report as (
    select
        current_date as report_date,
        r.market_code,
        r.gross_gaming_revenue_usd,
        r.net_gaming_revenue_usd,
        r.tax_deductions_usd,
        r.total_transactions,
        p.engagement_tier as dominant_engagement_tier,
        r.net_gaming_revenue_usd / nullif(r.total_transactions, 0) as revenue_per_transaction,
        case
            when r.net_gaming_revenue_usd > 10000000 then 'high_performing'
            when r.net_gaming_revenue_usd > 5000000 then 'on_target'
            else 'underperforming'
        end as market_health_status
    from revenue r
    cross join player_metrics p
)

select * from report
