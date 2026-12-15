# Business context for the ask agent

The agent reads this file on every question. It explains what the tables mean, which the raw
column list can't. Edit it whenever you learn a question it gets wrong.

## The data

NBA player-stat predictions from several models, compared with actual box scores and
sportsbook prop lines. Catalog `predictions`. Query only the `gold` and `intermediate` schemas.

## Key tables

- `predictions.gold.fct_prediction_outcomes`: one row per prediction (game_date, player_key,
  model_name, target). Has predicted_value, actual_value, error, abs_error, outcome_status,
  player_name, player_team.
- `predictions.gold.model_leaderboard`: one row per model_name and target, all-time accuracy.
- `predictions.gold.model_daily_performance`: one row per game_date, model_name and target, with
  daily MAE and a rolling 7-game-day MAE.
- `predictions.gold.pipeline_match_rate`: one row per game_date, data health.
- `predictions.gold.prop_line_movement`: one row per game_date, player_key, target and bookmaker,
  with opening_line, latest_line, line_move and prices.

## Rules for writing queries

- **Accuracy questions use only graded rows:** `WHERE outcome_status = 'evaluated'`.
- **outcome_status values:** evaluated (played, has a result), did_not_play, not_played_yet,
  no_box_score (no data loaded for that date), no_game (team didn't play), never_in_box_score
  (no games this season), absent_from_box_score (team played, player not in the box score).
- **error = predicted_value - actual_value.** Negative means the model predicted too low.
- **MAE** (mean absolute error) = avg(abs_error). Lower is better.
- **target values:** 'points', 'total_rebounds', 'assists'. "Rebounds" means total_rebounds.
- **Best models:** amethyst3 for points, emerald3 for total_rebounds and assists.
- **Players:** join and filter on player_key (lowercase, no accents or punctuation, no Jr/Sr/II/III),
  e.g. 'luka doncic', 'jaren jackson'. Show player_name in results.
- **Teams:** three-letter codes in player_team, e.g. 'BOS', 'ORL', 'MEM'.
- **Dates:** game_date is the Eastern-time game date. "Yesterday" or "last night" means
  `date_sub(current_date(), 1)`; "last week" means the last 7 days.
- **Prop lines:** bookmaker is 'fanduel' or 'draftkings'. A pick is OVER when
  predicted_value > latest_line, otherwise UNDER.
- **Small samples:** when ranking players, require at least 5 games (`HAVING count(*) >= 5`).
- Round decimals to 2 places.
