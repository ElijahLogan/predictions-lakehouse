WITH best AS (
  SELECT 'points' AS target, 'amethyst3' AS model_name UNION ALL
  SELECT 'total_rebounds', 'emerald3' UNION ALL
  SELECT 'assists',        'emerald3'
),
today AS (
  SELECT to_date(from_utc_timestamp(current_timestamp(), 'America/New_York')) AS d
),
fd AS (
  SELECT game_date, player_key, player_name, target,
         opening_line, latest_line AS line, line_move,
         latest_over_price, latest_under_price
  FROM predictions.gold.prop_line_movement, today
  WHERE bookmaker = 'fanduel' AND game_date = today.d
),
dk AS (
  SELECT game_date, player_key, target, latest_line AS dk_line
  FROM predictions.gold.prop_line_movement, today
  WHERE bookmaker = 'draftkings' AND game_date = today.d
),
picks AS (
  SELECT
    fd.player_name, fd.target, o.model_name,
    fd.line, dk.dk_line, fd.opening_line, fd.line_move,
    round(o.predicted_value, 1)                          AS predicted,
    round(o.predicted_value - fd.line, 2)                AS edge,
    lb.mae,
    round(abs(o.predicted_value - fd.line) / lb.mae, 2)  AS edge_in_maes,
    CASE WHEN o.predicted_value > fd.line THEN 'OVER' ELSE 'UNDER' END AS pick,
    CASE WHEN o.predicted_value > fd.line THEN fd.latest_over_price
         ELSE fd.latest_under_price END                  AS price
  FROM fd
  JOIN best b ON b.target = fd.target
  JOIN predictions.gold.fct_prediction_outcomes o
    ON  o.game_date = fd.game_date AND o.player_key = fd.player_key
    AND o.target = fd.target AND o.model_name = b.model_name
  JOIN predictions.gold.model_leaderboard lb
    ON  lb.model_name = o.model_name AND lb.target = o.target
  LEFT JOIN dk
    ON  dk.game_date = fd.game_date AND dk.player_key = fd.player_key AND dk.target = fd.target
  WHERE o.predicted_value <> fd.line
    AND NOT o.is_default                       -- skip players who got the Reserves default
)
SELECT
  player_name, target, pick, line, predicted, edge, edge_in_maes, price,
  round(100 * CASE WHEN price < 0 THEN abs(price) / (abs(price) + 100.0)
                   ELSE 100.0 / (price + 100) END, 1)          AS breakeven_pct,
  dk_line, opening_line, line_move,
  CASE WHEN line_move = 0 THEN 'no move'
       WHEN sign(line_move) = sign(edge) THEN 'moving toward model'
       ELSE 'moving away' END                                   AS market
FROM picks
ORDER BY edge_in_maes DESC
LIMIT 25;