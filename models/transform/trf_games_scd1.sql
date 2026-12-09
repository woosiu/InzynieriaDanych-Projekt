select *
from {{ source("landing", "games") }}
qualify row_number() over (partition by game_id order by updated_at desc) = 1
