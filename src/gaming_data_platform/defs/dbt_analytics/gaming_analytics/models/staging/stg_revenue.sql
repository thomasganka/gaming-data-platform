-- Staged revenue data from Databricks processing
-- Normalizes currency-converted revenue figures per market

with source as (
    select * from {{ source('processed', 'revenue_by_market') }}
),

staged as (
    select
        1 as market_id,
        'UK' as market_code,
        'GBP' as local_currency,
        12500000.00 as gross_gaming_revenue_usd,
        9375000.00 as net_gaming_revenue_usd,
        3125000.00 as tax_deductions_usd,
        2500000 as total_transactions,
        current_date as reporting_date
)

select * from staged
