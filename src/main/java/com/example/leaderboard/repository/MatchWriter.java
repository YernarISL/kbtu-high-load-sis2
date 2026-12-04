package com.example.leaderboard.repository;

import com.example.leaderboard.core.Models;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.util.UUID;

/**
 * The write path of a match in plain SQL (the worker transaction from the DB tuning work).
 * Must run inside the caller's transaction.
 */
@Repository
public class MatchWriter {
    /** Score of a player's first match on a board starts from here. */
    public static final int START_SCORE = 1000;

    public record Applied(long playerId, int score, int version) {
    }

    private final NamedParameterJdbcTemplate jdbc;

    public MatchWriter(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Serializes concurrent attempts of one match until commit, whatever finished_at they carry. */
    public void lock(UUID matchId) {
        jdbc.query("SELECT pg_advisory_xact_lock(:k)",
                new MapSqlParameterSource("k", matchId.getMostSignificantBits() ^ matchId.getLeastSignificantBits()),
                (RowCallbackHandler) rs -> {
                });
    }

    public void insertResults(Models.MatchSubmission m) {
        var ts = Timestamp.from(m.finishedAt());
        var batch = m.results().stream().map(r -> new MapSqlParameterSource()
                .addValue("match", m.matchId()).addValue("player", r.playerId()).addValue("lb", m.leaderboardId())
                .addValue("delta", r.scoreDelta()).addValue("win", r.win()).addValue("place", r.placement())
                .addValue("duration", m.durationMs()).addValue("at", ts)).toArray(MapSqlParameterSource[]::new);
        jdbc.batchUpdate("""
                INSERT INTO match_results (match_id, player_id, leaderboard_id, score_delta, is_win, placement, duration_ms, finished_at)
                VALUES (:match, :player, :lb, :delta, :win, :place, :duration, :at)""", batch);
    }

    /**
     * Applies one result to the player's entry. Callers go through the players in player_id order, so two matches
     * that share players lock the rows in the same order and cannot deadlock.
     * The score never drops below 0; version = wins + losses grows by one per applied match.
     */
    public Applied applyResult(int lb, Models.PlayerResult r) {
        var p = new MapSqlParameterSource().addValue("lb", lb).addValue("player", r.playerId())
                .addValue("delta", r.scoreDelta()).addValue("start", START_SCORE)
                .addValue("w", r.win() ? 1 : 0).addValue("l", r.win() ? 0 : 1);
        return jdbc.queryForObject("""
                INSERT INTO leaderboard_entries AS e (leaderboard_id, player_id, score, wins, losses, best_score)
                VALUES (:lb, :player, greatest(0, :start + :delta), :w, :l, greatest(:start, :start + :delta))
                ON CONFLICT (leaderboard_id, player_id) DO UPDATE
                  SET score      = greatest(0, e.score + :delta),
                      wins       = e.wins + EXCLUDED.wins,
                      losses     = e.losses + EXCLUDED.losses,
                      best_score = greatest(e.best_score, e.score + :delta),
                      updated_at = now()
                RETURNING score, wins + losses AS version""", p,
                (rs, i) -> new Applied(r.playerId(), rs.getInt("score"), rs.getInt("version")));
    }
}
