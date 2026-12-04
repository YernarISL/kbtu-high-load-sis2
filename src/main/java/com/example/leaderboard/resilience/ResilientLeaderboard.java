package com.example.leaderboard.resilience;

import com.example.leaderboard.core.LeaderboardCore;
import com.example.leaderboard.core.Models;
import com.example.leaderboard.kafka.MatchPublisher;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

import static com.example.leaderboard.resilience.ResilienceConfig.*;

/**
 * The API's entry point to {@link LeaderboardCore}: every call goes through timeout + retry + circuit breaker
 * ({@link Resilience}) and has a fallback.
 * <ul>
 *   <li><b>Sync write</b> (Postgres): if Postgres fails or its breaker is open, the match is queued in Kafka and
 *   applied by the consumer when the database is back ({@link Queued}, HTTP 202).</li>
 *   <li><b>Async write</b> (Kafka): if Kafka fails or its breaker is open, the match is written to Postgres right
 *   away ({@link Applied}, HTTP 200).</li>
 *   <li><b>Reads</b> (Postgres, Redis first inside the core): if Postgres fails or its breaker is open, the last
 *   successful answer for the same request is returned, marked stale ({@link Read#stale()}); without one the
 *   failure is reported (503 / UNAVAILABLE).</li>
 * </ul>
 * Both write fallbacks are safe because a match is applied once by match id, whichever path reaches Postgres
 * first. A fallback never falls back again: with Postgres and Kafka both down the write fails with 503.
 */
@Service
public class ResilientLeaderboard {
    private static final Logger log = LoggerFactory.getLogger(ResilientLeaderboard.class);

    public record Read<T>(T value, boolean stale) {
    }

    public sealed interface Submitted permits Applied, Queued {
        UUID matchId();
    }

    /** Written to Postgres (and Redis). */
    public record Applied(UUID matchId, Models.SubmitResult result) implements Submitted {
    }

    /** Durable in Kafka; the consumer will apply it. */
    public record Queued(UUID matchId) implements Submitted {
    }

    private final LeaderboardCore core;
    private final MatchPublisher publisher;
    private final Resilience resilience;
    private final MeterRegistry meters;
    private final Cache<String, Object> lastGood;

    public ResilientLeaderboard(LeaderboardCore core, MatchPublisher publisher, Resilience resilience,
                                MeterRegistry meters,
                                @Value("${leaderboard.fallback.stale-for:10m}") Duration staleFor,
                                @Value("${leaderboard.fallback.max-entries:10000}") long maxEntries) {
        this.core = core;
        this.publisher = publisher;
        this.resilience = resilience;
        this.meters = meters;
        this.lastGood = Caffeine.newBuilder().maximumSize(maxEntries).expireAfterWrite(staleFor).build();
    }

    // ------------------------------------------------------------------ writes

    public Submitted submitMatch(Models.MatchSubmission m) {
        try {
            return new Applied(m.matchId(), writeToDb(m));
        } catch (RuntimeException e) {
            if (!dbDown(e)) throw e;
            log.warn("Postgres unavailable ({}): queueing match {} in Kafka", reason(e), m.matchId());
            try {
                publisher.publish(m);
            } catch (RuntimeException queueFailed) {
                queueFailed.addSuppressed(e);
                throw queueFailed;
            }
            fallback("submit", "queued");
            return new Queued(m.matchId());
        }
    }

    public Submitted submitMatchAsync(Models.MatchSubmission m) {
        try {
            publisher.publish(m);
            return new Queued(m.matchId());
        } catch (Models.QueueUnavailable e) {
            log.warn("Kafka unavailable ({}): writing match {} to Postgres directly", reason(e), m.matchId());
            Models.SubmitResult r;
            try {
                r = writeToDb(m);
            } catch (RuntimeException dbFailed) {
                if (!dbDown(dbFailed)) throw dbFailed;
                e.addSuppressed(dbFailed);
                throw e;                                     // both down: 503, retry with the same match id
            }
            fallback("submit-async", "applied");
            return new Applied(m.matchId(), r);
        }
    }

    private Models.SubmitResult writeToDb(Models.MatchSubmission m) {
        return resilience.call(DB_WRITE, DB, DB_WRITE, () -> core.submitMatch(m));
    }

    // ------------------------------------------------------------------ reads

    public Read<List<Models.Entry>> top(int lb, int limit, int offset) {
        return read("top:" + lb + ":" + limit + ":" + offset, () -> core.top(lb, limit, offset));
    }

    public Read<List<Models.Entry>> neighbors(int lb, long player, int radius) {
        return read("nb:" + lb + ":" + player + ":" + radius, () -> core.neighbors(lb, player, radius));
    }

    public Read<Models.PlayerRank> playerRank(int lb, long player) {
        return read("rank:" + lb + ":" + player, () -> core.playerRank(lb, player));
    }

    public Read<List<Models.MatchRecord>> history(long player, int limit, Instant before) {
        return read("hist:" + player + ":" + limit + ":" + before, () -> core.history(player, limit, before));
    }

    public Read<Optional<Models.MatchSubmission>> findMatch(UUID matchId) {
        return read("match:" + matchId, () -> core.findMatch(matchId));
    }

    @SuppressWarnings("unchecked")
    private <T> Read<T> read(String key, Supplier<T> fn) {
        try {
            T v = resilience.call(DB_READ, DB, DB_READ, fn);
            lastGood.put(key, v);
            return new Read<>(v, false);
        } catch (RuntimeException e) {
            if (!dbDown(e)) throw e;
            Object v = lastGood.getIfPresent(key);
            if (v == null) throw e;
            log.debug("Postgres unavailable ({}): stale answer for {}", reason(e), key);
            fallback("read", "stale");
            return new Read<>((T) v, true);
        }
    }

    // ------------------------------------------------------------------ helpers

    private static boolean dbDown(Throwable e) {
        return Failures.isDbFailure(e) || Failures.isOpenCircuit(e) || e instanceof Resilience.DependencyTimeout;
    }

    private void fallback(String op, String result) {
        meters.counter("leaderboard.fallbacks", "op", op, "result", result).increment();
    }

    private static String reason(Throwable e) {
        Throwable t = Failures.unwrap(e);
        if (Failures.isOpenCircuit(t)) return "circuit open";
        while (t.getCause() != null && t.getCause() != t && !(t instanceof Resilience.DependencyTimeout)) t = t.getCause();
        return t.getClass().getSimpleName() + ": " + t.getMessage();
    }
}
