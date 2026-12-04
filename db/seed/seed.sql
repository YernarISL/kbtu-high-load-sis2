-- Test data for the application schema (Flyway V1__schema.sql), same shape as the DB tuning seed
-- (db/tuning/02_seed.sql): 3 seasons x 2 modes = 6 leaderboards (season 3 active), 1v1 matches
-- Jun-Nov 2026, leaderboard_entries aggregated from match_results. Players with small ids play more often.
--
-- Default size is small: 100k players, 500k matches = 1M match_results rows, about 0.3 GB on disk
-- (plus the same on the streaming replica) and well under a minute.
-- The tuning size (1M players, 10M matches = 20M rows) needs ~5 GB on the primary alone, plus WAL and the replica.
--
-- Not a Flyway migration: it takes minutes and is only for dev/bench databases. Run it after the
-- application has migrated the schema once (3-5 min at full size):
--   docker exec -i <postgres container> psql -U postgres -d lb -v ON_ERROR_STOP=1 < db/seed/seed.sql
-- Other size:  ... psql ... -v players=1000000 -v matches=10000000 < db/seed/seed.sql
-- Refuses to run on a database that already has players.
\if :{?players}
\else
  \set players 100000
\endif
\if :{?matches}
\else
  \set matches 500000
\endif

SELECT count(*) = 0 AS is_empty FROM players \gset
\if :is_empty
\else
  \echo 'players is not empty: seed skipped'
  \quit
\endif

SET synchronous_commit = off;
SET maintenance_work_mem = '512MB';
SELECT setseed(0.42);

-- Secondary indexes are dropped for the load and rebuilt at the end (much faster than maintaining
-- them row by row). The definitions below must match V1__schema.sql. IF EXISTS: an interrupted run
-- leaves them dropped; the next run recreates them.
DROP INDEX IF EXISTS entries_lb_score_idx;
DROP INDEX IF EXISTS match_results_player_time_idx;

SELECT ensure_match_partitions('2026-06-01', '2026-12-01');

INSERT INTO players (id, username, region, created_at)
SELECT g,
       'player_' || g,
       (ARRAY['KZ','US','KR','RU','DE','BR','JP','TR'])[1 + (g % 8)],
       timestamptz '2025-01-01' + (g % 500) * interval '1 day'
FROM generate_series(1, :players) g;
-- new players get ids after the seeded ones
SELECT setval(pg_get_serial_sequence('players', 'id'), :players);

INSERT INTO seasons VALUES
 (1, '2026-06-01', '2026-08-01', false),
 (2, '2026-08-01', '2026-10-01', false),
 (3, '2026-10-01', '2026-12-01', true);

INSERT INTO leaderboards VALUES
 (1, 1, 'ranked'), (2, 1, 'arena'),
 (3, 2, 'ranked'), (4, 2, 'arena'),
 (5, 3, 'ranked'), (6, 3, 'arena');

-- :matches matches, 2 rows each (winner + loser)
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
               1 + floor(:players * random() ^ 2)::bigint           AS p1,
               1 + floor(:players * random() ^ 2)::bigint           AS p2,
               -- random() here, not in a LATERAL: there it is evaluated once
               timestamptz '2026-06-01'
                 + random() * (timestamptz '2026-11-28' - timestamptz '2026-06-01') AS finished_at,
               1 + (random() < 0.3)::int                             AS mode,
               (60000 + random() * 1200000)::int                     AS duration_ms
        FROM generate_series(1, :matches) g
    ) x
) m
CROSS JOIN LATERAL (VALUES
    (m.p1, true,  1::smallint, 20 + (random() * 10)::int),
    (CASE WHEN m.p2 = m.p1 THEN m.p1 % :players + 1 ELSE m.p2 END,
           false, 2::smallint, -10 - (random() * 10)::int)
) AS r(player_id, is_win, placement, delta);

-- leaderboard state from the match log (same formulas as the tuning seed)
INSERT INTO leaderboard_entries
SELECT leaderboard_id, player_id,
       greatest(0, 1000 + sum(score_delta))     AS score,
       count(*) FILTER (WHERE is_win)            AS wins,
       count(*) FILTER (WHERE NOT is_win)        AS losses,
       greatest(0, 1000 + max(score_delta) * count(*) FILTER (WHERE is_win) / 3) AS best_score,
       max(finished_at)                          AS updated_at
FROM match_results
GROUP BY leaderboard_id, player_id;

CREATE INDEX entries_lb_score_idx
    ON leaderboard_entries (leaderboard_id, score DESC, player_id DESC);
CREATE INDEX match_results_player_time_idx
    ON match_results (player_id, finished_at DESC);

VACUUM ANALYZE;
