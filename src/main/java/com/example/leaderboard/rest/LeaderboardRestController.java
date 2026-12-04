package com.example.leaderboard.rest;

import com.example.leaderboard.core.LeaderboardCore;
import com.example.leaderboard.core.Models;
import com.example.leaderboard.core.TopCache;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * REST/JSON baseline. Calls the same {@link LeaderboardCore} as the gRPC service, so measured
 * differences come from the protocol and serialization, not from business logic.
 */
@RestController
@RequestMapping("/v2")
public class LeaderboardRestController {
    public record EntryDto(long playerId, String username, String region, int rank, int score) {
    }

    public record PlayerRankDto(EntryDto entry, int wins, int losses, int bestScore) {
    }

    public record PlayerResultDto(long playerId, int scoreDelta, boolean isWin, int placement) {
    }

    /** matchId is the idempotency key: send the same body on every retry. */
    public record SubmitMatchBody(String matchId, long finishedAtMs, int durationMs, List<PlayerResultDto> results) {
    }

    public record PlayerOutcomeDto(long playerId, int score, int rank) {
    }

    public record SubmitMatchResp(List<PlayerOutcomeDto> players, boolean replayed) {
    }

    public record MatchRecordDto(String matchId, int leaderboardId, int scoreDelta, boolean isWin, int placement,
                                 int durationMs, long finishedAtMs) {
    }

    private final LeaderboardCore core;
    private final TopCache topCache;

    public LeaderboardRestController(LeaderboardCore core, TopCache topCache) {
        this.core = core;
        this.topCache = topCache;
    }

    static EntryDto dto(Models.Entry e) {
        return new EntryDto(e.playerId(), e.username(), e.region(), e.rank(), e.score());
    }

    @PostMapping("/leaderboards/{lb}/matches")
    public SubmitMatchResp submit(@PathVariable int lb, @RequestBody SubmitMatchBody b) {
        if (b.matchId() == null) throw new IllegalArgumentException("matchId is required");
        UUID matchId;
        try {
            matchId = UUID.fromString(b.matchId());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("not a valid UUID: '" + b.matchId() + "'");
        }
        var results = b.results() == null ? List.<Models.PlayerResult>of() : b.results().stream()
                .map(r -> new Models.PlayerResult(r.playerId(), r.scoreDelta(), r.isWin(), r.placement())).toList();
        var res = core.submitMatch(new Models.MatchSubmission(lb, matchId,
                b.finishedAtMs() == 0 ? null : Instant.ofEpochMilli(b.finishedAtMs()), b.durationMs(), results));
        return new SubmitMatchResp(res.players().stream()
                .map(p -> new PlayerOutcomeDto(p.playerId(), p.score(), p.rank())).toList(), res.replayed());
    }

    @GetMapping("/leaderboards/{lb}/top")
    public List<EntryDto> top(@PathVariable int lb, @RequestParam(defaultValue = "100") int limit,
                              @RequestParam(defaultValue = "0") int offset) {
        return topCache.top(lb, limit, offset).entries().stream().map(LeaderboardRestController::dto).toList();
    }

    @GetMapping("/leaderboards/{lb}/players/{player}/neighbors")
    public List<EntryDto> neighbors(@PathVariable int lb, @PathVariable long player,
                                    @RequestParam(defaultValue = "5") int radius) {
        return core.neighbors(lb, player, radius).stream().map(LeaderboardRestController::dto).toList();
    }

    @GetMapping("/leaderboards/{lb}/players/{player}")
    public PlayerRankDto player(@PathVariable int lb, @PathVariable long player) {
        var r = core.playerRank(lb, player);
        return new PlayerRankDto(dto(r.entry()), r.wins(), r.losses(), r.bestScore());
    }

    @GetMapping("/players/{player}/matches")
    public List<MatchRecordDto> history(@PathVariable long player, @RequestParam(defaultValue = "20") int limit,
                                        @RequestParam(required = false) Long beforeMs) {
        return core.history(player, limit, beforeMs == null ? null : Instant.ofEpochMilli(beforeMs)).stream()
                .map(m -> new MatchRecordDto(m.matchId().toString(), m.leaderboardId(), m.scoreDelta(), m.win(),
                        m.placement(), m.durationMs(), m.finishedAt().toEpochMilli()))
                .toList();
    }
}
