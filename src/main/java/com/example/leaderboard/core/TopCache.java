package com.example.leaderboard.core;

import com.example.leaderboard.resilience.ResilientLeaderboard;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Cache-aside for GET top: the first request for a (leaderboard, limit, offset) page computes it
 * ({@link ResilientLeaderboard#top}: Redis ZSET or Postgres, behind timeout + retry + circuit breaker) and stores the result in Redis under
 * {@code top::<lb>:<limit>:<offset>}; later requests read it from there until the TTL
 * ({@code leaderboard.cache.top-ttl}) expires. Entries are not evicted on writes, so a page can be up to one TTL old.
 * WatchTop does not use this cache: it pushes fresh snapshots.
 */
@Component
public class TopCache {
    public static final String NAME = "top";

    /**
     * Wrapper so the cached value has one concrete type for JSON (de)serialization. stale: the page is the last
     * known one, served because Postgres was unavailable (see {@link ResilientLeaderboard}).
     */
    public record TopPage(List<Models.Entry> entries, boolean stale) {
    }

    private final ResilientLeaderboard leaderboard;

    public TopCache(ResilientLeaderboard leaderboard) {
        this.leaderboard = leaderboard;
    }

    // sync: concurrent misses for one key in this instance compute the page once
    @Cacheable(cacheNames = NAME, key = "#lb + ':' + #limit + ':' + #offset", sync = true)
    public TopPage top(int lb, int limit, int offset) {
        var r = leaderboard.top(lb, limit, offset);
        return new TopPage(r.value(), r.stale());
    }
}
