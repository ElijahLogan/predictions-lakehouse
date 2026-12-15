-- Every current prediction next to what actually happened.

with predictions as (
    select * from {{ ref('int_current_predictions') }}
),

actuals as (
    select * from {{ ref('int_actuals_long') }}
),

teams_played as (       -- which teams have box scores on each date
    select distinct game_date, player_team from {{ source('silver', 'player_box_scores') }}
),

dates_loaded as (       -- which dates have any box scores at all
    select distinct game_date from {{ source('silver', 'player_box_scores') }}
),

today_et as (
    select to_date(from_utc_timestamp(
        to_utc_timestamp(current_timestamp(), current_timezone()), 'America/New_York')) as d
)

select
    p.*,
    coalesce(a.player_team, p.latest_known_team)                           as player_team,
    a.did_play,
    a.minutes_played,
    a.actual_value,
    case
        when a.player_key is not null and a.did_play then 'evaluated'
        when a.player_key is not null                then 'did_not_play'
        when p.game_date >= t.d                      then 'not_played_yet'
        when dl.game_date is null                    then 'no_box_score'          -- no box scores loaded for that date at all
        when p.latest_known_team is null             then 'never_in_box_score'    -- no games this season yet
        when tp.player_team is null                  then 'no_game'               -- his team didn't play that day
        else 'absent_from_box_score'                                              -- team played; inactive, or a name mismatch
    end                                                                    as outcome_status,
    case when a.did_play then p.predicted_value - a.actual_value end      as error,
    case when a.did_play then abs(p.predicted_value - a.actual_value) end as abs_error,
    case when a.did_play then abs(p.baseline_value - a.actual_value) end  as baseline_abs_error
from predictions p
cross join today_et t
left join actuals a
    on  a.game_date  = p.game_date
    and a.player_key = p.player_key
    and a.target     = p.target
left join dates_loaded dl
    on  dl.game_date = p.game_date
left join teams_played tp
    on  tp.game_date   = p.game_date
    and tp.player_team = p.latest_known_team