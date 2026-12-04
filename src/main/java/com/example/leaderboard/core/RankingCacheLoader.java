package com.example.leaderboard.core;

import com.example.leaderboard.repository.LeaderboardEntryRepository;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Fills the Redis ranking cache from Postgres and keeps it honest:
 * <ul>
 *   <li>on startup and every 30 s, every board of the active season that is not cached (or whose cache
 *       expired) is rebuilt in the background; other boards are rebuilt on their first read;</li>
 *   <li>a write whose cache update failed marks its board stale, and the board is invalidated as soon as
 *       Redis answers again, so reads go to Postgres until the next rebuild.</li>
 * </ul>
 * Reads are served from Postgres while a board is being rebuilt.
 */
@Component
public class RankingCacheLoader {
    private static final Logger log = LoggerFactory.getLogger(RankingCacheLoader.class);

    private final RankingCache cache;
    private final LeaderboardEntryRepository entries;
    private final LeaderboardCatalog catalog;
    private final int pageSize;
    private final Set<Integer> inFlight = ConcurrentHashMap.newKeySet();
    private final Set<Integer> stale = ConcurrentHashMap.newKeySet();
    private final ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
        var t = new Thread(r, "ranking-cache-loader");
        t.setDaemon(true);
        return t;
    });

    public RankingCacheLoader(RankingCache cache, LeaderboardEntryRepository entries, LeaderboardCatalog catalog,
                              @Value("${leaderboard.cache.page-size:2000}") int pageSize) {
        this.cache = cache;
        this.entries = entries;
        this.catalog = catalog;
        this.pageSize = pageSize;
    }

    /** Queues a background rebuild unless one is already queued here. */
    public void requestRebuild(int lb) {
        if (inFlight.add(lb)) {
            executor.execute(() -> {
                try {
                    rebuild(lb);
                } catch (RuntimeException e) {
                    log.warn("rebuild of leaderboard {} failed: {}", lb, e.toString());
                } finally {
                    inFlight.remove(lb);
                }
            });
        }
    }

    /**
     * Copies the board from Postgres into Redis page by page and publishes it atomically.
     * Returns false if another instance holds the lock, the rebuild was cancelled, or Redis failed.
     */
    public boolean rebuild(int lb) {
        String token = cache.startRebuild(lb);
        if (token == null) return false;
        long t0 = System.nanoTime(), after = 0, n = 0;
        while (true) {
            List<RankingCache.Versioned> page = entries.cachePage(lb, after, pageSize).stream()
                    .map(r -> new RankingCache.Versioned(r.getPlayerId(), r.getScore(), r.getVersion())).toList();
            if (page.isEmpty()) break;
            if (!cache.loadPage(lb, token, page)) return false;
            after = page.getLast().playerId();
            n += page.size();
        }
        boolean ok = cache.finishRebuild(lb, token);
        if (ok) log.info("ranking cache of leaderboard {} loaded: {} players in {} ms", lb, n, (System.nanoTime() - t0) / 1_000_000);
        return ok;
    }

    /** Called when the cache update after a commit failed. */
    public void markStale(int lb) {
        stale.add(lb);
    }

    @Scheduled(fixedDelay = 1000)
    void invalidateStale() {
        for (Integer lb : stale)
            if (cache.invalidate(lb)) {
                stale.remove(lb);
                log.info("ranking cache of leaderboard {} invalidated after a failed update", lb);
            }
    }

    @EventListener(ApplicationReadyEvent.class)
    @Scheduled(initialDelayString = "${leaderboard.cache.warmup-interval:30s}", fixedDelayString = "${leaderboard.cache.warmup-interval:30s}")
    void warmUp() {
        try {
            for (int lb : catalog.activeIds())
                if (Boolean.FALSE.equals(cache.loadedOrLoading(lb)) && !stale.contains(lb)) requestRebuild(lb);
        } catch (RuntimeException e) {                         // Postgres down: try again on the next tick
            log.warn("ranking cache warm-up skipped: {}", e.toString());
        }
    }

    @PreDestroy
    void stop() {
        executor.shutdownNow();
    }
}
