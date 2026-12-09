select
    g.*,
    case
        when p.country in ('Poland') then 'EMEA'
        when p.country in ('Japan') then 'APAC'
        else 'AMERICAS'
    end as rls_region,
    'analyst_store' as rls_role
from {{ source("landing", "games") }} g
left join (
    select publisher_id, country
    from {{ source("landing", "publishers") }}
    qualify row_number() over (partition by publisher_id order by updated_at desc) = 1
) p on g.publisher_id = p.publisher_id
qualify row_number() over (partition by g.game_id order by g.updated_at desc) = 1
