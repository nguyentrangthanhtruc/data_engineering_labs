-- TODO (step 6): seller dimension = stg_olist__sellers + state name/region from the brazil_states seed
--   columns: seller_key (= seller_id), seller_zip_code_prefix, seller_city, seller_state,
--            seller_state_name, seller_region
select
    s.seller_id              as seller_key,
    s.seller_zip_code_prefix,
    s.seller_city,
    s.seller_state,
    b.state_name             as seller_state_name,
    b.region                 as seller_region
from {{ ref('stg_olist__sellers') }} s
left join {{ ref('brazil_states') }} b
    on s.seller_state = b.state_code

