package com.example.leaderboard.rest;

import com.example.leaderboard.core.Models;
import com.example.leaderboard.core.TopCache;
import com.example.leaderboard.resilience.ResilientLeaderboard;
import com.example.leaderboard.resilience.ResilientLeaderboard.Applied;
import com.example.leaderboard.resilience.ResilientLeaderboard.Queued;
import com.example.leaderboard.resilience.ResilientLeaderboard.Submitted;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * REST/JSON baseline. Calls the same {@link ResilientLeaderboard} as the gRPC service, so measured
 * differences come from the protocol and serialization, not from business logic.
 * A read answered from the fallback (last known value, Postgres unavailable) carries {@code X-Data-Stale: true}.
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

    /**
     * The match was not applied in this call. status: "accepted" (async submit, queued in Kafka) or "queued" (sync
     * submit while Postgres is unavailable, queued in Kafka as a fallback), both 202; "applied" (async submit while
     * Kafka is unavailable, written to Postgres as a fallback), 200. Poll {@code statusUrl} until it is applied.
     */
    public record AcceptedResp(String matchId, String status, String statusUrl) {
    }

    static final String STALE_HEADER = "X-Data-Stale";

    public record MatchDto(String matchId, int leaderboardId, long finishedAtMs, int durationMs,
                           List<PlayerResultDto> results) {
    }

    public record MatchRecordDto(String matchId, int leaderboardId, int scoreDelta, boolean isWin, int placement,
                                 int durationMs, long finishedAtMs) {
    }

    private final ResilientLeaderboard leaderboard;
    private final TopCache topCache;

    public LeaderboardRestController(ResilientLeaderboard leaderboard, TopCache topCache) {
        this.leaderboard = leaderboard;
        this.topCache = topCache;
    }

    static EntryDto dto(Models.Entry e) {
        return new EntryDto(e.playerId(), e.username(), e.region(), e.rank(), e.score());
    }

    @PostMapping("/leaderboards/{lb}/matches")
    public ResponseEntity<?> submit(@PathVariable int lb, @RequestBody SubmitMatchBody b) {
        return switch (leaderboard.submitMatch(submission(lb, b))) {
            case Applied a -> ResponseEntity.ok(new SubmitMatchResp(a.result().players().stream()
                    .map(p -> new PlayerOutcomeDto(p.playerId(), p.score(), p.rank())).toList(), a.result().replayed()));
            case Queued q -> accepted(q, "queued");
        };
    }

    private static ResponseEntity<AcceptedResp> accepted(Submitted s, String status) {
        var body = new AcceptedResp(s.matchId().toString(), status, "/v2/matches/" + s.matchId());
        return ResponseEntity.status(s instanceof Applied ? HttpStatus.OK : HttpStatus.ACCEPTED).body(body);
    }

    private static <T> ResponseEntity<T> read(ResilientLeaderboard.Read<?> r, T body) {
        var res = ResponseEntity.ok();
        if (r.stale()) res.header(STALE_HEADER, "true");
        return res.body(body);
    }

    /**
     * Same body and checks as {@link #submit}, but the match is only published to Kafka; a consumer writes it to
     * Postgres and Redis. 202 = durable in Kafka, not applied yet. Retrying with the same matchId is safe.
     */
    @PostMapping("/leaderboards/{lb}/matches/async")
    public ResponseEntity<AcceptedResp> submitAsync(@PathVariable int lb, @RequestBody SubmitMatchBody b) {
        var s = leaderboard.submitMatchAsync(submission(lb, b));
        return accepted(s, s instanceof Applied ? "applied" : "accepted");
    }

    /** 200 once the match is applied; 404 while it is still queued (or was never submitted, or was rejected). */
    @GetMapping("/matches/{matchId}")
    public ResponseEntity<MatchDto> match(@PathVariable String matchId) {
        var res = leaderboard.findMatch(uuid(matchId));
        var m = res.value().orElseThrow(() -> new Models.NotFound("match " + matchId + " is not applied"));
        return read(res, new MatchDto(m.matchId().toString(), m.leaderboardId(), m.finishedAt().toEpochMilli(), m.durationMs(),
                m.results().stream().map(r -> new PlayerResultDto(r.playerId(), r.scoreDelta(), r.win(), r.placement()))
                        .toList()));
    }

    private static Models.MatchSubmission submission(int lb, SubmitMatchBody b) {
        if (b.matchId() == null) throw new IllegalArgumentException("matchId is required");
        var results = b.results() == null ? List.<Models.PlayerResult>of() : b.results().stream()
                .map(r -> new Models.PlayerResult(r.playerId(), r.scoreDelta(), r.isWin(), r.placement())).toList();
        return new Models.MatchSubmission(lb, uuid(b.matchId()),
                b.finishedAtMs() == 0 ? null : Instant.ofEpochMilli(b.finishedAtMs()), b.durationMs(), results);
    }

    private static UUID uuid(String s) {
        try {
            return UUID.fromString(s);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("not a valid UUID: '" + s + "'");
        }
    }

    @GetMapping("/leaderboards/{lb}/top")
    public ResponseEntity<List<EntryDto>> top(@PathVariable int lb, @RequestParam(defaultValue = "100") int limit,
                                              @RequestParam(defaultValue = "0") int offset) {
        var page = topCache.top(lb, limit, offset);
        return read(new ResilientLeaderboard.Read<>(page, page.stale()),
                page.entries().stream().map(LeaderboardRestController::dto).toList());
    }

    @GetMapping("/leaderboards/{lb}/players/{player}/neighbors")
    public ResponseEntity<List<EntryDto>> neighbors(@PathVariable int lb, @PathVariable long player,
                                                    @RequestParam(defaultValue = "5") int radius) {
        var r = leaderboard.neighbors(lb, player, radius);
        return read(r, r.value().stream().map(LeaderboardRestController::dto).toList());
    }

    @GetMapping("/leaderboards/{lb}/players/{player}")
    public ResponseEntity<PlayerRankDto> player(@PathVariable int lb, @PathVariable long player) {
        var res = leaderboard.playerRank(lb, player);
        var r = res.value();
        return read(res, new PlayerRankDto(dto(r.entry()), r.wins(), r.losses(), r.bestScore()));
    }

    @GetMapping("/players/{player}/matches")
    public ResponseEntity<List<MatchRecordDto>> history(@PathVariable long player,
                                                        @RequestParam(defaultValue = "20") int limit,
                                                        @RequestParam(required = false) Long beforeMs) {
        var r = leaderboard.history(player, limit, beforeMs == null ? null : Instant.ofEpochMilli(beforeMs));
        return read(r, r.value().stream()
                .map(m -> new MatchRecordDto(m.matchId().toString(), m.leaderboardId(), m.scoreDelta(), m.win(),
                        m.placement(), m.durationMs(), m.finishedAt().toEpochMilli()))
                .toList());
    }
}
