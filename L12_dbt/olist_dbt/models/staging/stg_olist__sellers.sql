-- TODO (step 4): staging model for sellers, same pattern as stg_olist__customers.sql
--   * select from {{ source('olist', 'sellers') }}
--   * zip code prefix -> 5-char text with leading zeros (lpad)
--   * city -> initcap, state -> upper(trim(...))
--   * keep seller_id and updated_at
select
    seller_id,
    lpad(seller_zip_code_prefix::text, 5, '0') as seller_zip_code_prefix,
    initcap(trim(seller_city))                 as seller_city,
    upper(trim(seller_state))                  as seller_state,
    updated_at
from {{ source('olist', 'sellers') }}

