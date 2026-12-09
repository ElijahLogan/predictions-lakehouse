-- The current version of every prediction, with its model's baseline for that day and stat,
-- and the player's team as of the game date.

with predictions as (
    select
        p.game_date,
        p.player_key,
        p.player_name,
        p.model_name,
        p.model_family,
        p.model_variant,
        p.target,
        p.predicted_value,
        p.__START_AT                         as first_seen_at,
        p.was_swapped,
        b.baseline_value,
        p.predicted_value = b.baseline_value as is_default
    from {{ source('silver', 'player_predictions') }} p
    left join {{ source('silver', 'model_baselines') }} b
        on  b.game_date  = p.game_date
        and b.model_name = p.model_name
        and b.target     = p.target
    where p.__END_AT is null
),

team_history as (
    select player_key, game_date as team_date, player_team
    from {{ source('silver', 'player_box_scores') }}
    where did_play
)

select
    p.*,
    t.player_team as latest_known_team,
    t.team_date   as team_as_of
from predictions p
left join team_history t
    on  t.player_key = p.player_key
    and t.team_date <= p.game_date
qualify row_number() over (
    partition by p.game_date, p.player_key, p.model_name, p.target
    order by t.team_date desc
) = 1