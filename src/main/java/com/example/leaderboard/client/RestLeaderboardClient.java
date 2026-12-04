package com.example.leaderboard.client;

import com.example.leaderboard.rest.LeaderboardRestController.EntryDto;
import com.example.leaderboard.rest.LeaderboardRestController.MatchRecordDto;
import com.example.leaderboard.rest.LeaderboardRestController.PlayerRankDto;
import com.example.leaderboard.rest.LeaderboardRestController.PlayerResultDto;
import com.example.leaderboard.rest.LeaderboardRestController.SubmitMatchBody;
import com.example.leaderboard.rest.LeaderboardRestController.SubmitMatchResp;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * REST/JSON client with the same rules as the gRPC client: a total time budget per call,
 * retries on 503 and connection errors only (exponential backoff, full jitter, max 4 attempts),
 * and the same body (same match id, the idempotency key) on every attempt of a write.
 */
public final class RestLeaderboardClient {
    private static final TypeReference<List<EntryDto>> ENTRIES = new TypeReference<>() {
    };
    private final HttpClient http;
    private final JsonMapper json = JsonMapper.builder().build();
    private final String base;
    private final boolean retries;

    public static final class RestException extends RuntimeException {
        public final int status;

        RestException(int status, String body) {
            super("HTTP " + status + ": " + body);
            this.status = status;
        }
    }

    public RestLeaderboardClient(String baseUrl, boolean retries) {
        this.base = baseUrl;
        this.retries = retries;
        this.http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(500)).build();
    }

    private static final TypeReference<List<MatchRecordDto>> MATCHES = new TypeReference<>() {
    };

    /** A finished 1v1 match with a fresh match id, like {@link LeaderboardClient#oneVsOne}. */
    public static SubmitMatchBody oneVsOne(long winner, long loser, int delta) {
        return new SubmitMatchBody(UUID.randomUUID().toString(), System.currentTimeMillis(), 600_000,
                List.of(new PlayerResultDto(winner, delta, true, 1), new PlayerResultDto(loser, -delta, false, 2)));
    }

    public SubmitMatchResp submitMatch(int lb, SubmitMatchBody body) {
        var req = HttpRequest.newBuilder(URI.create(base + "/v2/leaderboards/" + lb + "/matches"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(json.writeValueAsBytes(body)));
        try {
            return json.readValue(send(req, LeaderboardClient.WRITE_MS), SubmitMatchResp.class);
        } catch (Timeout t) {
            // Budget spent, outcome unknown: the match id makes one more attempt safe.
            return json.readValue(send(req, LeaderboardClient.WRITE_MS), SubmitMatchResp.class);
        }
    }

    public List<EntryDto> top(int lb, int limit) {
        return json.readValue(get("/v2/leaderboards/" + lb + "/top?limit=" + limit), ENTRIES);
    }

    public List<EntryDto> neighbors(int lb, long player, int radius) {
        return json.readValue(get("/v2/leaderboards/" + lb + "/players/" + player + "/neighbors?radius=" + radius), ENTRIES);
    }

    public PlayerRankDto playerRank(int lb, long player) {
        return json.readValue(get("/v2/leaderboards/" + lb + "/players/" + player), PlayerRankDto.class);
    }

    public List<MatchRecordDto> history(long player, int limit) {
        return json.readValue(get("/v2/players/" + player + "/matches?limit=" + limit), MATCHES);
    }

    private byte[] get(String path) {
        return send(HttpRequest.newBuilder(URI.create(base + path)).GET(), LeaderboardClient.READ_MS);
    }

    private static final class Timeout extends RuntimeException {
        Timeout() {
            super("deadline exceeded");
        }
    }

    private byte[] send(HttpRequest.Builder rb, long budgetMs) {
        long deadline = System.nanoTime() + budgetMs * 1_000_000;
        int maxAttempts = retries ? RetryConfig.MAX_ATTEMPTS : 1;
        for (int attempt = 1; ; attempt++) {
            long remaining = (deadline - System.nanoTime()) / 1_000_000;
            if (remaining <= 0) throw new Timeout();
            try {
                var resp = http.send(rb.timeout(Duration.ofMillis(remaining)).build(),
                        HttpResponse.BodyHandlers.ofByteArray());
                if (resp.statusCode() == 200) return resp.body();
                if (resp.statusCode() != 503 || attempt >= maxAttempts)
                    throw new RestException(resp.statusCode(), new String(resp.body()));
            } catch (HttpTimeoutException e) {
                throw new Timeout();
            } catch (IOException e) {                       // connection refused / reset: retryable
                if (attempt >= maxAttempts) throw new RestException(0, e.toString());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RestException(0, "interrupted");
            }
            backoff(attempt, deadline);
        }
    }

    /** Same schedule as the gRPC policy: random(0, min(1 s, 100 ms * 2^(n-1))). */
    private static void backoff(int attempt, long deadline) {
        long cap = Math.min(1000, 100L << (attempt - 1));
        long sleep = Math.min(ThreadLocalRandom.current().nextLong(cap + 1), (deadline - System.nanoTime()) / 1_000_000);
        if (sleep > 0) {
            try {
                Thread.sleep(sleep);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
