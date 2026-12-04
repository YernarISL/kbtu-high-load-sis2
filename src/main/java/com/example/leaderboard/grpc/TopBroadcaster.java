package com.example.leaderboard.grpc;

import com.example.leaderboard.core.LeaderboardCore;
import com.example.leaderboard.core.Models;
import com.example.leaderboard.grpc.v2.GetTopResponse;
import io.grpc.stub.ServerCallStreamObserver;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Pushes top-N snapshots to WatchTop subscribers. Score changes only mark a board dirty;
 * a 500 ms flush coalesces bursts. A subscriber that is not ready skips a frame and gets the
 * latest snapshot on the next flush (latest-wins backpressure).
 */
@Component
public class TopBroadcaster {
    private record Sub(int lb, int limit, ServerCallStreamObserver<GetTopResponse> obs) {
    }

    private final Set<Sub> subs = ConcurrentHashMap.newKeySet();
    private final Set<Integer> dirty = ConcurrentHashMap.newKeySet();
    private final LeaderboardCore core;

    public TopBroadcaster(LeaderboardCore core) {
        this.core = core;
    }

    public void register(int lb, int limit, ServerCallStreamObserver<GetTopResponse> obs) {
        var sub = new Sub(lb, Math.min(Math.max(limit, 1), 100), obs);
        var initial = core.top(lb, sub.limit(), 0);          // fails fast for an unknown board
        obs.setOnCancelHandler(() -> subs.remove(sub));
        subs.add(sub);
        push(sub, initial);
    }

    @EventListener
    public void on(LeaderboardCore.ScoreChanged e) {
        dirty.add(e.leaderboardId());
    }

    @Scheduled(fixedDelay = 500)
    void flush() {
        for (int lb : new ArrayList<>(dirty)) {
            dirty.remove(lb);
            for (Sub s : subs) if (s.lb() == lb) push(s, core.top(lb, s.limit(), 0));
        }
    }

    private void push(Sub s, List<Models.Entry> top) {
        synchronized (s.obs()) {                             // StreamObserver is not thread-safe
            try {
                if (s.obs().isCancelled()) subs.remove(s);
                else if (s.obs().isReady()) s.obs().onNext(Pb.top(top));
            } catch (RuntimeException ex) {
                subs.remove(s);
            }
        }
    }
}
