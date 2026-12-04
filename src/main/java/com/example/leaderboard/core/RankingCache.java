package com.example.leaderboard.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import com.example.leaderboard.resilience.ResilienceConfig;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

/**
 * Redis cache of the rankings: one ZSET per leaderboard (O(log N) rank, top-N and neighbours).
 * Postgres is the source of truth; every read that cannot be answered here returns {@code null} and the caller
 * runs the indexed Postgres query instead.
 *
 * <p>Keys per leaderboard (one Redis Cluster hash tag, so every script touches one slot):
 * <pre>
 * lb:{id}:z        ZSET  member = player id zero-padded to 19 digits, score = score.
 *                        Equal scores are ordered by member, so ZREVRANGE gives (score DESC, player_id DESC),
 *                        the same order as the Postgres index.
 * lb:{id}:v        HASH  member -> version (wins + losses, +1 per applied match). An update is applied only if
 *                        its version is newer, so out-of-order writes and replays cannot roll a score back.
 * lb:{id}:ready    the ZSET is complete and may be read; expires after the TTL, which forces a periodic rebuild.
 * lb:{id}:building rebuild lock (holds a token); while it exists, writes also go to the staging keys
 * lb:{id}:bz / bv  staging ZSET and HASH filled by the rebuild, renamed over z / v when it finishes.
 * </pre>
 * Every command goes through the Resilience4j circuit breaker {@code redis}: the timeout is the Lettuce command
 * timeout (200 ms), there is no retry (the fallback, Postgres, is cheaper than a second try), and once the breaker
 * opens the cache is skipped without waiting for a timeout per request.
 */
@Component
public class RankingCache {
    private static final Logger log = LoggerFactory.getLogger(RankingCache.class);

    public record Row(long playerId, int score) {
    }

    public record Neighbors(long firstRank0, List<Row> rows) {
    }

    /** Applies (member, score, version) if the version is newer than the stored one. */
    private static final String PUT = """
            local function put(z, v, m, s, ver)
              local cur = redis.call('HGET', v, m)
              if (not cur) or tonumber(ver) > tonumber(cur) then
                redis.call('ZADD', z, s, m)
                redis.call('HSET', v, m, ver)
              end
            end
            """;

    // KEYS: ready z v building bz bv; ARGV: member score version ... -> {live, rank0 or -1 per member}
    private static final DefaultRedisScript<List> APPLY = new DefaultRedisScript<>(PUT + """
            local live = redis.call('EXISTS', KEYS[1]) == 1
            local building = redis.call('EXISTS', KEYS[4]) == 1
            local out = {live and 1 or 0}
            for i = 1, #ARGV, 3 do
              if live then put(KEYS[2], KEYS[3], ARGV[i], ARGV[i+1], ARGV[i+2]) end
              if building then put(KEYS[5], KEYS[6], ARGV[i], ARGV[i+1], ARGV[i+2]) end
              local r = false
              if live then r = redis.call('ZREVRANK', KEYS[2], ARGV[i]) end
              out[#out+1] = r or -1
            end
            return out
            """, List.class);

    // KEYS: building bz bv; ARGV: token lockTtl -> 1 if this caller now owns the rebuild
    private static final DefaultRedisScript<Long> START = new DefaultRedisScript<>("""
            if not redis.call('SET', KEYS[1], ARGV[1], 'NX', 'EX', tonumber(ARGV[2])) then return 0 end
            redis.call('UNLINK', KEYS[2], KEYS[3])
            return 1
            """, Long.class);

    // KEYS: building bz bv; ARGV: token lockTtl member score version ... -> 0 if the rebuild was cancelled
    private static final DefaultRedisScript<Long> LOAD = new DefaultRedisScript<>(PUT + """
            if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
            for i = 3, #ARGV, 3 do put(KEYS[2], KEYS[3], ARGV[i], ARGV[i+1], ARGV[i+2]) end
            redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
            return 1
            """, Long.class);

    // KEYS: building bz bv z v ready; ARGV: token readyTtl -> 0 if the rebuild was cancelled
    private static final DefaultRedisScript<Long> FINISH = new DefaultRedisScript<>("""
            if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
            redis.call('UNLINK', KEYS[4], KEYS[5])
            if redis.call('EXISTS', KEYS[2]) == 1 then redis.call('RENAME', KEYS[2], KEYS[4]) end
            if redis.call('EXISTS', KEYS[3]) == 1 then redis.call('RENAME', KEYS[3], KEYS[5]) end
            redis.call('SET', KEYS[6], '1', 'EX', tonumber(ARGV[2]))
            redis.call('DEL', KEYS[1])
            return 1
            """, Long.class);

    // List results start with a marker: a nil reply inside a multi-bulk result does not reach Java as null.
    private static final String OK = "ok";

    // KEYS: ready z; ARGV: from to -> {'cold'} if not ready, else {'ok', member, score, ...}
    private static final DefaultRedisScript<List> RANGE = new DefaultRedisScript<>("""
            if redis.call('EXISTS', KEYS[1]) == 0 then return {'cold'} end
            local rows = redis.call('ZREVRANGE', KEYS[2], ARGV[1], ARGV[2], 'WITHSCORES')
            table.insert(rows, 1, 'ok')
            return rows
            """, List.class);

    // KEYS: ready z; ARGV: member radius -> {'cold'} if not ready, {'missing'} if not in the ZSET,
    // else {'ok', from, member, score, ...}
    private static final DefaultRedisScript<List> NEIGHBORS = new DefaultRedisScript<>("""
            if redis.call('EXISTS', KEYS[1]) == 0 then return {'cold'} end
            local r = redis.call('ZREVRANK', KEYS[2], ARGV[1])
            if not r then return {'missing'} end
            local from = math.max(0, r - tonumber(ARGV[2]))
            local rows = redis.call('ZREVRANGE', KEYS[2], from, r + tonumber(ARGV[2]), 'WITHSCORES')
            table.insert(rows, 1, tostring(from))
            table.insert(rows, 1, 'ok')
            return rows
            """, List.class);

    // KEYS: ready z; ARGV: member -> nil if not ready, -1 if not in the ZSET, else rank0
    private static final DefaultRedisScript<Long> RANK = new DefaultRedisScript<>("""
            if redis.call('EXISTS', KEYS[1]) == 0 then return false end
            local r = redis.call('ZREVRANK', KEYS[2], ARGV[1])
            if not r then return -1 end
            return r
            """, Long.class);

    private static final long LOCK_TTL_S = 120;

    private final StringRedisTemplate redis;
    private final long readyTtlSeconds;
    private final CircuitBreaker breaker;

    public RankingCache(StringRedisTemplate redis, @Value("${leaderboard.cache.ttl:6h}") Duration readyTtl,
                        CircuitBreakerRegistry breakers) {
        this.redis = redis;
        this.readyTtlSeconds = Math.max(1, readyTtl.toSeconds());
        this.breaker = breakers.circuitBreaker(ResilienceConfig.REDIS);
    }

    // ------------------------------------------------------------------ keys

    static String member(long playerId) {
        String s = Long.toString(playerId);
        return "0".repeat(19 - s.length()) + s;
    }

    private static String k(int lb, String suffix) {
        return "lb:{" + lb + "}:" + suffix;
    }

    // ------------------------------------------------------------------ reads (null = ask Postgres)

    /** Ranks from0..to0 (0-based, inclusive), best first; null if the cache cannot answer. */
    public List<Row> range(int lb, long from0, long to0) {
        List<?> r = call(() -> redis.execute(RANGE, List.of(k(lb, "ready"), k(lb, "z")),
                Long.toString(from0), Long.toString(to0)));
        return r == null || r.isEmpty() || !OK.equals(r.get(0)) ? null : rows(r, 1);
    }

    /** Null if the cache cannot answer or does not have the player (yet); Postgres decides then. */
    public Neighbors neighbors(int lb, long player, int radius) {
        List<?> r = call(() -> redis.execute(NEIGHBORS, List.of(k(lb, "ready"), k(lb, "z")),
                member(player), Integer.toString(radius)));
        if (r == null || r.isEmpty() || !OK.equals(r.get(0))) return null;
        return new Neighbors(Long.parseLong(r.get(1).toString()), rows(r, 2));
    }

    /** 0-based rank, or null if the cache cannot answer or does not have the player (yet). */
    public Long rank0(int lb, long player) {
        Long r = call(() -> redis.execute(RANK, List.of(k(lb, "ready"), k(lb, "z")), member(player)));
        return r == null || r < 0 ? null : r;
    }

    private static List<Row> rows(List<?> flat, int start) {
        List<Row> out = new ArrayList<>((flat.size() - start) / 2);
        for (int i = start; i + 1 < flat.size(); i += 2)
            out.add(new Row(Long.parseLong(flat.get(i).toString()), (int) Double.parseDouble(flat.get(i + 1).toString())));
        return out;
    }

    // ------------------------------------------------------------------ writes

    public record Versioned(long playerId, int score, int version) {
    }

    /**
     * Applies committed scores. Returns the new 0-based ranks (-1 = unknown) in input order, all -1 if the cache is
     * not loaded, or null if Redis failed: the caller must then {@link #invalidate} the board, because the update
     * may be missing from the cache.
     */
    public long[] apply(int lb, List<Versioned> xs) {
        var args = new ArrayList<String>(xs.size() * 3);
        for (var x : xs) {
            args.add(member(x.playerId()));
            args.add(Integer.toString(x.score()));
            args.add(Integer.toString(x.version()));
        }
        List<?> r = call(() -> redis.execute(APPLY, List.of(k(lb, "ready"), k(lb, "z"), k(lb, "v"),
                k(lb, "building"), k(lb, "bz"), k(lb, "bv")), args.toArray()));
        if (r == null) return null;
        long[] ranks = new long[xs.size()];
        for (int i = 0; i < ranks.length; i++) ranks[i] = ((Number) r.get(i + 1)).longValue();
        return ranks;
    }

    /** Stops reads from the cache and cancels a running rebuild; the next warm-up rebuilds it. False if Redis failed. */
    public boolean invalidate(int lb) {
        return call(() -> redis.delete(List.of(k(lb, "ready"), k(lb, "building")))) != null;
    }

    /** True if the board is loaded or being loaded (by any instance); null if Redis failed. */
    public Boolean loadedOrLoading(int lb) {
        Long n = call(() -> redis.countExistingKeys(List.of(k(lb, "ready"), k(lb, "building"))));
        return n == null ? null : n > 0;
    }

    // ------------------------------------------------------------------ rebuild (driven by RankingCacheLoader)

    /** Takes the rebuild lock and clears the staging keys; null if another instance is rebuilding or Redis failed. */
    String startRebuild(int lb) {
        String token = java.util.UUID.randomUUID().toString();
        Long ok = call(() -> redis.execute(START, List.of(k(lb, "building"), k(lb, "bz"), k(lb, "bv")),
                token, Long.toString(LOCK_TTL_S)));
        return ok != null && ok == 1 ? token : null;
    }

    /** False if the rebuild was cancelled (invalidated) or Redis failed. */
    boolean loadPage(int lb, String token, List<Versioned> page) {
        var args = new ArrayList<String>(2 + page.size() * 3);
        args.add(token);
        args.add(Long.toString(LOCK_TTL_S));
        for (var x : page) {
            args.add(member(x.playerId()));
            args.add(Integer.toString(x.score()));
            args.add(Integer.toString(x.version()));
        }
        Long ok = call(() -> redis.execute(LOAD, List.of(k(lb, "building"), k(lb, "bz"), k(lb, "bv")), args.toArray()));
        return ok != null && ok == 1;
    }

    boolean finishRebuild(int lb, String token) {
        Long ok = call(() -> redis.execute(FINISH, List.of(k(lb, "building"), k(lb, "bz"), k(lb, "bv"),
                k(lb, "z"), k(lb, "v"), k(lb, "ready")), token, Long.toString(readyTtlSeconds)));
        return ok != null && ok == 1;
    }

    // ------------------------------------------------------------------ failure handling

    /** Runs a Redis call through the circuit breaker; null (= ask Postgres) when it fails or the breaker is open. */
    private <T> T call(Supplier<T> op) {
        try {
            return breaker.executeSupplier(op);
        } catch (CallNotPermittedException e) {
            return null;
        } catch (DataAccessException e) {
            log.warn("Redis call failed, serving from Postgres: {}", e.getMessage());
            return null;
        }
    }
}
