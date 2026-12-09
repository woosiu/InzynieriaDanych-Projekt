select *
from {{ source("landing", "game_editions") }}
qualify row_number() over (partition by edition_id order by updated_at desc) = 1
