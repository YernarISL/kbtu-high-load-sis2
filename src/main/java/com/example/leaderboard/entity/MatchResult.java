package com.example.leaderboard.entity;

import jakarta.persistence.*;
import org.hibernate.annotations.Immutable;

/** Append-only log row: one per player per finished match (monthly partitions on finished_at). */
@Entity
@Immutable
@Table(name = "match_results")
public class MatchResult {
    @EmbeddedId
    private MatchResultId id;

    @Column(name = "leaderboard_id", nullable = false)
    private int leaderboardId;

    @Column(name = "score_delta", nullable = false)
    private int scoreDelta;

    @Column(name = "is_win", nullable = false)
    private boolean win;

    @Column(nullable = false)
    private short placement;

    @Column(name = "duration_ms", nullable = false)
    private int durationMs;

    protected MatchResult() {
    }

    public MatchResultId getId() {
        return id;
    }

    public int getLeaderboardId() {
        return leaderboardId;
    }

    public int getScoreDelta() {
        return scoreDelta;
    }

    public boolean isWin() {
        return win;
    }

    public short getPlacement() {
        return placement;
    }

    public int getDurationMs() {
        return durationMs;
    }
}
