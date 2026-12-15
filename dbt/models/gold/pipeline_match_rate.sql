-- Pipeline health: of the predictions that should have a box score, how many found one?

select
    game_date,
    count(*)                                            as predictions,
    count_if(outcome_status = 'evaluated')              as evaluated,
    count_if(outcome_status = 'did_not_play')           as did_not_play,
    count_if(outcome_status = 'absent_from_box_score')  as absent_from_box_score,
    count_if(outcome_status = 'no_box_score')           as no_box_score,
    count_if(outcome_status = 'no_game')                as no_game,
    count_if(outcome_status = 'never_in_box_score')     as never_in_box_score,
    round(
        count_if(outcome_status in ('evaluated', 'did_not_play'))
        / nullif(count_if(outcome_status in
              ('evaluated', 'did_not_play', 'absent_from_box_score', 'no_box_score')), 0), 3
    )                                                   as match_rate
from {{ ref('fct_prediction_outcomes') }}
group by game_date