with base as (

    select * except (game_edition_sk)
    from {{ ref('trf_game_editions_scd2') }}

),

dates as (

    SELECT day
    FROM UNNEST((
        SELECT GENERATE_DATE_ARRAY(MIN(valid_from), GREATEST(MAX(valid_from), CURRENT_DATE()))
        FROM base
    )) AS day

)

select base.*, dates.day as reference_date
from base
    join dates on dates.day between base.valid_from and coalesce(base.valid_to, current_date())
