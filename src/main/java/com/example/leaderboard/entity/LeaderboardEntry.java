package com.example.leaderboard.entity;

import jakarta.persistence.*;
import org.hibernate.annotations.Immutable;

import java.time.Instant;

/**
 * Current standing of a player on one board. Written only by the match upsert in
 * {@link com.example.leaderboard.repository.MatchWriter} (one atomic SQL statement per player), hence immutable here.
 */
@Entity
@Immutable
@Table(name = "leaderboard_entries")
public class LeaderboardEntry {
    @EmbeddedId
    private LeaderboardEntryId id;

    @Column(nullable = false)
    private int score;

    @Column(nullable = false)
    private int wins;

    @Column(nullable = false)
    private int losses;

    @Column(name = "best_score", nullable = false)
    private int bestScore;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected LeaderboardEntry() {
    }

    public LeaderboardEntryId getId() {
        return id;
    }

    public int getScore() {
        return score;
    }

    public int getWins() {
        return wins;
    }

    public int getLosses() {
        return losses;
    }

    public int getBestScore() {
        return bestScore;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
