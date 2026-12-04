-- Baseline schema: primary keys only, match_results is not partitioned.
DROP SCHEMA IF EXISTS before CASCADE;
CREATE SCHEMA before;
SET search_path = before;

CREATE TABLE players (
    id          bigint      PRIMARY KEY,
    username    text        NOT NULL,
    region      char(2)     NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE seasons (
    id         smallint    PRIMARY KEY,
    starts_at  timestamptz NOT NULL,
    ends_at    timestamptz NOT NULL,
    is_active  boolean     NOT NULL DEFAULT false
);

CREATE TABLE leaderboards (
    id         int      PRIMARY KEY,
    season_id  smallint NOT NULL REFERENCES seasons(id),
    game_mode  text     NOT NULL
);

-- Aggregated state: one row per (leaderboard, player).
CREATE TABLE leaderboard_entries (
    leaderboard_id int     NOT NULL,
    player_id      bigint  NOT NULL,
    score          int     NOT NULL DEFAULT 0,
    wins           int     NOT NULL DEFAULT 0,
    losses         int     NOT NULL DEFAULT 0,
    best_score     int     NOT NULL DEFAULT 0,
    updated_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (leaderboard_id, player_id)
);

-- Append-only event log: one row per player per finished match.
CREATE TABLE match_results (
    match_id       uuid        NOT NULL,
    player_id      bigint      NOT NULL,
    leaderboard_id int         NOT NULL,
    score_delta    int         NOT NULL,
    is_win         boolean     NOT NULL,
    placement      smallint    NOT NULL,
    duration_ms    int         NOT NULL,
    finished_at    timestamptz NOT NULL,
    PRIMARY KEY (match_id, player_id)
);
