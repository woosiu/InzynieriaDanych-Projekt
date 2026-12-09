select
    ge.*,
    g.rls_region,
    g.rls_role
from {{ source("landing", "game_editions") }} ge
left join {{ ref('trf_games_scd1') }} g
    on ge.game_id = g.game_id
qualify row_number() over (partition by ge.edition_id order by ge.updated_at desc) = 1
