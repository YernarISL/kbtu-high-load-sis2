package com.example.leaderboard.core;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.example.leaderboard.repository.PlayerRepository;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.*;

/** In-process cache of usernames and regions; misses for a whole page are loaded with one IN query. */
@Component
public class ProfileCache {
    private final Cache<Long, Models.Profile> cache = Caffeine.newBuilder()
            .maximumSize(200_000).expireAfterWrite(Duration.ofMinutes(10)).build();
    private final PlayerRepository players;

    public ProfileCache(PlayerRepository players) {
        this.players = players;
    }

    public Map<Long, Models.Profile> getAll(Collection<Long> ids) {
        Map<Long, Models.Profile> out = new HashMap<>();
        List<Long> missing = new ArrayList<>();
        for (Long id : ids) {
            var p = cache.getIfPresent(id);
            if (p != null) out.put(id, p);
            else missing.add(id);
        }
        if (!missing.isEmpty()) {
            for (var pl : players.findAllById(missing)) {
                var p = new Models.Profile(pl.getUsername(), pl.getRegion());
                cache.put(pl.getId(), p);
                out.put(pl.getId(), p);
            }
        }
        return out;
    }
}
