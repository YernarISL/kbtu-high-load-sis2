package com.example.leaderboard.core;

import com.example.leaderboard.repository.LeaderboardRepository;
import com.example.leaderboard.resilience.Resilience;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static com.example.leaderboard.resilience.ResilienceConfig.DB;
import static com.example.leaderboard.resilience.ResilienceConfig.DB_READ;

/**
 * Which leaderboards exist and accept matches (unknown ids are cached too).
 * <ul>
 *   <li>A status older than {@code refresh-after} (30 s) is reloaded in the background on its next use, and the
 *   caller gets the cached status at once. If the reload fails (Postgres down), the old status stays, so the
 *   write fallbacks keep working through a long outage. A season change shows up within about 30 s.</li>
 *   <li>A status that could not be refreshed for {@code expire-after} (1 h) is dropped.</li>
 *   <li>A load that is not in the cache (first use, or dropped) goes through the {@code db-read} timeout, retry and
 *   circuit breaker, so a frozen Postgres costs at most 800 ms here, not the 30 s socket timeout.</li>
 * </ul>
 */
@Component
public class LeaderboardCatalog implements DisposableBean {
    private final LeaderboardRepository boards;
    private final LoadingCache<Integer, Optional<Boolean>> active;
    // background reloads; a platform thread (see Resilience#workers for why not a virtual one)
    private final ExecutorService refresher = Executors.newSingleThreadExecutor(r -> {
        var t = new Thread(r, "catalog-refresh");
        t.setDaemon(true);
        return t;
    });

    public LeaderboardCatalog(LeaderboardRepository boards, Resilience resilience,
                              @Value("${leaderboard.catalog.refresh-after:30s}") Duration refreshAfter,
                              @Value("${leaderboard.catalog.expire-after:1h}") Duration expireAfter) {
        this.boards = boards;
        this.active = Caffeine.newBuilder().maximumSize(10_000)
                .refreshAfterWrite(refreshAfter)
                .expireAfterWrite(expireAfter)
                .executor(refresher)
                .build(id -> resilience.call(DB_READ, DB, DB_READ,
                        () -> boards.findStatus(id).map(LeaderboardRepository.Status::getActive)));
    }

    public void require(int lb) {
        if (active.get(lb).isEmpty()) throw new Models.NotFound("unknown leaderboard " + lb);
    }

    public void requireOpen(int lb) {
        if (!active.get(lb).orElseThrow(() -> new Models.NotFound("unknown leaderboard " + lb)))
            throw new Models.LeaderboardClosed("leaderboard " + lb + " is closed: its season is not active");
    }

    public List<Integer> activeIds() {
        return boards.findAllStatuses().stream().filter(LeaderboardRepository.Status::getActive)
                .map(LeaderboardRepository.Status::getId).toList();
    }

    @Override
    public void destroy() {
        refresher.shutdownNow();
    }
}
