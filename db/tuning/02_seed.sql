-- Test data for schema "before".
-- 1M players, 3 seasons x 2 modes = 6 leaderboards,
-- 10M 1v1 matches = 20M rows in match_results (Jun-Nov 2026).
-- leaderboard_entries is aggregated from match_results.
-- Players with small ids play more often (random()^2).
SET search_path = before;
SET synchronous_commit = off;
SELECT setseed(0.42);

INSERT INTO players (id, username, region, created_at)
SELECT g,
       'player_' || g,
       (ARRAY['KZ','US','KR','RU','DE','BR','JP','TR'])[1 + (g % 8)],
       timestamptz '2025-01-01' + (g % 500) * interval '1 day'
FROM generate_series(1, 1000000) g;

INSERT INTO seasons VALUES
 (1, '2026-06-01', '2026-08-01', false),
 (2, '2026-08-01', '2026-10-01', false),
 (3, '2026-10-01', '2026-12-01', true);

INSERT INTO leaderboards VALUES
 (1, 1, 'ranked'), (2, 1, 'arena'),
 (3, 2, 'ranked'), (4, 2, 'arena'),
 (5, 3, 'ranked'), (6, 3, 'arena');

-- 10M matches, 2 rows each (winner + loser)
INSERT INTO match_results
SELECT m.match_id, r.player_id,
       (m.season - 1) * 2 + m.mode            AS leaderboard_id,
       r.delta, r.is_win, r.placement,
       m.duration_ms, m.finished_at
FROM (
    SELECT x.*,
           CASE WHEN x.finished_at < '2026-08-01' THEN 1
                WHEN x.finished_at < '2026-10-01' THEN 2 ELSE 3 END   AS season
    FROM (
        SELECT md5(g::text)::uuid                                   AS match_id,
               1 + floor(1000000 * random() ^ 2)::bigint            AS p1,
               1 + floor(1000000 * random() ^ 2)::bigint            AS p2,
               -- random() here, not in a LATERAL: there it is evaluated once
               timestamptz '2026-06-01'
                 + random() * (timestamptz '2026-11-28' - timestamptz '2026-06-01') AS finished_at,
               1 + (random() < 0.3)::int                             AS mode,
               (60000 + random() * 1200000)::int                     AS duration_ms
        FROM generate_series(1, 10000000) g
    ) x
) m
CROSS JOIN LATERAL (VALUES
    (m.p1, true,  1::smallint, 20 + (random() * 10)::int),
    (CASE WHEN m.p2 = m.p1 THEN m.p1 % 1000000 + 1 ELSE m.p2 END,
           false, 2::smallint, -10 - (random() * 10)::int)
) AS r(player_id, is_win, placement, delta);

-- leaderboard state from the match log
INSERT INTO leaderboard_entries
SELECT leaderboard_id, player_id,
       greatest(0, 1000 + sum(score_delta))     AS score,
       count(*) FILTER (WHERE is_win)            AS wins,
       count(*) FILTER (WHERE NOT is_win)        AS losses,
       greatest(0, 1000 + max(score_delta) * count(*) FILTER (WHERE is_win) / 3) AS best_score,
       max(finished_at)                          AS updated_at
FROM match_results
GROUP BY leaderboard_id, player_id;

ANALYZE;
