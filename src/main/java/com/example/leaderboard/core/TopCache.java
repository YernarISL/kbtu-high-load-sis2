package com.example.leaderboard.core;

import org.springframework.cache.annotation.Cacheable;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Cache-aside for GET top: the first request for a (leaderboard, limit, offset) page computes it
 * ({@link LeaderboardCore#top}: Redis ZSET or Postgres) and stores the result in Redis under
 * {@code top::<lb>:<limit>:<offset>}; later requests read it from there until the TTL
 * ({@code leaderboard.cache.top-ttl}) expires. Entries are not evicted on writes, so a page can be up to one TTL old.
 * WatchTop does not use this cache: it pushes fresh snapshots.
 */
@Component
public class TopCache {
    public static final String NAME = "top";

    /** Wrapper so the cached value has one concrete type for JSON (de)serialization. */
    public record TopPage(List<Models.Entry> entries) {
    }

    private final LeaderboardCore core;

    public TopCache(LeaderboardCore core) {
        this.core = core;
    }

    // sync: concurrent misses for one key in this instance compute the page once
    @Cacheable(cacheNames = NAME, key = "#lb + ':' + #limit + ':' + #offset", sync = true)
    public TopPage top(int lb, int limit, int offset) {
        return new TopPage(core.top(lb, limit, offset));
    }
}
