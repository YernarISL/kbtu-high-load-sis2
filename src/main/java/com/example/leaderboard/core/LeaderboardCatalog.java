package com.example.leaderboard.core;

import com.example.leaderboard.repository.LeaderboardRepository;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

/** Which leaderboards exist and accept matches. Cached for 30 s (unknown ids too), so a season change shows up within that. */
@Component
public class LeaderboardCatalog {
    private final LeaderboardRepository boards;
    private final LoadingCache<Integer, Optional<Boolean>> active;

    public LeaderboardCatalog(LeaderboardRepository boards) {
        this.boards = boards;
        this.active = Caffeine.newBuilder().maximumSize(10_000).expireAfterWrite(Duration.ofSeconds(30))
                .build(id -> boards.findStatus(id).map(LeaderboardRepository.Status::getActive));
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
}
