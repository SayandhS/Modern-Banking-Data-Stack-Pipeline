{{ config(materialized='table') }}

select
    dbt_scd_id                       as account_key,   -- unique per version
    account_id,
    customer_id,
    account_type,
    balance,
    currency,
    created_at,
    dbt_valid_from                   as effective_from,
    dbt_valid_to                     as effective_to,
    dbt_valid_to is null             as is_current
from {{ ref('accounts_snapshot') }}