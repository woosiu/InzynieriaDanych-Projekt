{{
    config(
        materialized = 'table'
    )
}}

with base as (

    select
        ge.*,
        g.rls_region,
        g.rls_role,
        CAST(DATE(ge.updated_at) AS DATE) as reference_date
    from {{ source("landing", "game_editions") }} ge
    left join {{ ref('trf_games_scd1') }} g
        on ge.game_id = g.game_id

),

last_version_per_day as (

    select *
    from base
    qualify row_number() over (partition by edition_id, reference_date order by updated_at desc) = 1

),

version_bounds as (

    select
        edition_id,
        game_id,
        platform_id,
        price,
        stock_quantity,
        rls_region,
        rls_role,
        reference_date,
        reference_date as valid_from,
        lead(reference_date) over (partition by edition_id order by reference_date) - 1 as valid_to
    from last_version_per_day

)

select
    md5(cast(edition_id as string) || cast(reference_date as string)) as game_edition_sk,
    edition_id,
    game_id,
    platform_id,
    price,
    stock_quantity,
    rls_region,
    rls_role,
    valid_from,
    valid_to,
    case when valid_to is null then true else false end as is_active
from version_bounds
