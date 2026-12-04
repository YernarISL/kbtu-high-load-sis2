package com.example.leaderboard.kafka;

import com.example.leaderboard.core.Models;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Message on the {@code match-results} topic (JSON, key = match id). A flat, explicit format with epoch millis, so
 * the topic does not depend on how the domain records are serialized. Add fields only as optional ones.
 */
public record MatchEvent(int leaderboardId, String matchId, long finishedAtMs, int durationMs,
                         List<Result> results) {
    public record Result(long playerId, int scoreDelta, boolean win, int placement) {
    }

    static MatchEvent of(Models.MatchSubmission m) {
        return new MatchEvent(m.leaderboardId(), m.matchId().toString(), m.finishedAt().toEpochMilli(), m.durationMs(),
                m.results().stream().map(r -> new Result(r.playerId(), r.scoreDelta(), r.win(), r.placement())).toList());
    }

    Models.MatchSubmission toSubmission() {
        return new Models.MatchSubmission(leaderboardId, UUID.fromString(matchId), Instant.ofEpochMilli(finishedAtMs),
                durationMs, results == null ? List.of() : results.stream()
                .map(r -> new Models.PlayerResult(r.playerId(), r.scoreDelta(), r.win(), r.placement())).toList());
    }
}
