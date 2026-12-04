package com.example.leaderboard.grpc;

import com.example.leaderboard.core.Models;
import com.example.leaderboard.grpc.v2.*;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Domain model <-> protobuf mapping. */
final class Pb {
    private Pb() {
    }

    static Entry entry(Models.Entry e) {
        return Entry.newBuilder().setPlayerId(e.playerId()).setUsername(e.username())
                .setRegion(e.region()).setRank(e.rank()).setScore(e.score()).build();
    }

    static GetTopResponse top(List<Models.Entry> es) {
        var b = GetTopResponse.newBuilder();
        es.forEach(e -> b.addEntries(entry(e)));
        return b.build();
    }

    static PlayerRank playerRank(Models.PlayerRank r) {
        return PlayerRank.newBuilder().setEntry(entry(r.entry())).setWins(r.wins()).setLosses(r.losses())
                .setBestScore(r.bestScore()).build();
    }

    static Models.MatchSubmission match(SubmitMatchRequest r) {
        return new Models.MatchSubmission(r.getLeaderboardId(), uuid(r.getMatchId()),
                r.getFinishedAtMs() == 0 ? null : Instant.ofEpochMilli(r.getFinishedAtMs()), r.getDurationMs(),
                r.getResultsList().stream().map(p -> new Models.PlayerResult(p.getPlayerId(), p.getScoreDelta(),
                        p.getIsWin(), p.getPlacement())).toList());
    }

    static SubmitMatchResponse submitted(Models.SubmitResult res) {
        var b = SubmitMatchResponse.newBuilder().setReplayed(res.replayed());
        res.players().forEach(p -> b.addPlayers(PlayerOutcome.newBuilder().setPlayerId(p.playerId())
                .setScore(p.score()).setRank(p.rank())));
        return b.build();
    }

    static GetMatchHistoryResponse history(List<Models.MatchRecord> ms) {
        var b = GetMatchHistoryResponse.newBuilder();
        ms.forEach(m -> b.addMatches(MatchRecord.newBuilder().setMatchId(m.matchId().toString())
                .setLeaderboardId(m.leaderboardId()).setScoreDelta(m.scoreDelta()).setIsWin(m.win())
                .setPlacement(m.placement()).setDurationMs(m.durationMs())
                .setFinishedAtMs(m.finishedAt().toEpochMilli())));
        return b.build();
    }

    static UUID uuid(String s) {
        try {
            return UUID.fromString(s);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("not a valid UUID: '" + s + "'");
        }
    }
}
