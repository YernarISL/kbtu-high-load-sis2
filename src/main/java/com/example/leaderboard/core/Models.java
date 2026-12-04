package com.example.leaderboard.core;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class Models {
    private Models() {
    }

    /** rank is 1-based; equal scores are ordered by player id, higher first (Postgres and Redis agree). */
    public record Entry(long playerId, String username, String region, int rank, int score) {
    }

    public record PlayerRank(Entry entry, int wins, int losses, int bestScore) {
    }

    public record Profile(String username, String region) {
    }

    public record PlayerResult(long playerId, int scoreDelta, boolean win, int placement) {
    }

    public record MatchSubmission(int leaderboardId, UUID matchId, Instant finishedAt, int durationMs,
                                  List<PlayerResult> results) {
    }

    /** rank 0 = unknown (the ranking cache is not loaded; rank is not computed in Postgres on the write path). */
    public record PlayerOutcome(long playerId, int score, int rank) {
    }

    public record SubmitResult(List<PlayerOutcome> players, boolean replayed) {
    }

    public record MatchRecord(UUID matchId, int leaderboardId, int scoreDelta, boolean win, int placement,
                              int durationMs, Instant finishedAt) {
    }

    public static class NotFound extends RuntimeException {
        public NotFound(String m) {
            super(m);
        }
    }

    public static class IdempotencyConflict extends RuntimeException {
        public IdempotencyConflict(String m) {
            super(m);
        }
    }

    /** The async write path could not hand the match to Kafka; safe to retry with the same match id. */
    public static class QueueUnavailable extends RuntimeException {
        public QueueUnavailable(String m, Throwable cause) {
            super(m, cause);
        }
    }

    /** The leaderboard's season is not active, so it no longer accepts matches. */
    public static class LeaderboardClosed extends RuntimeException {
        public LeaderboardClosed(String m) {
            super(m);
        }
    }
}
