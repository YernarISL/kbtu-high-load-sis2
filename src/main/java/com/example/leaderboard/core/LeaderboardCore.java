package com.example.leaderboard.core;

import com.example.leaderboard.entity.MatchResult;
import com.example.leaderboard.repository.LeaderboardEntryRepository;
import com.example.leaderboard.repository.LeaderboardEntryRepository.RankedRow;
import com.example.leaderboard.repository.MatchResultRepository;
import com.example.leaderboard.repository.MatchWriter;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.data.domain.Limit;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.*;

/**
 * Business logic shared by the gRPC service and the REST baseline.
 * Writes go to Postgres (source of truth) and then to the Redis ranking cache. Reads use the cache when it
 * is loaded and fall back to the indexed Postgres queries when it is not, or when Redis is down.
 */
@Service
public class LeaderboardCore {
    public record ScoreChanged(int leaderboardId) {
    }

    static final int MAX_PLAYERS_PER_MATCH = 100;
    static final Duration MAX_CLOCK_SKEW = Duration.ofMinutes(5);
    private static final Instant NO_UPPER_BOUND = Instant.parse("9999-01-01T00:00:00Z");

    private final TransactionTemplate tx;
    private final MatchWriter writer;
    private final MatchResultRepository matches;
    private final LeaderboardEntryRepository entries;
    private final LeaderboardCatalog catalog;
    private final RankingCache cache;
    private final RankingCacheLoader loader;
    private final ProfileCache profiles;
    private final ApplicationEventPublisher events;

    public LeaderboardCore(PlatformTransactionManager tm, MatchWriter writer, MatchResultRepository matches,
                           LeaderboardEntryRepository entries, LeaderboardCatalog catalog, RankingCache cache,
                           RankingCacheLoader loader, ProfileCache profiles, ApplicationEventPublisher events) {
        this.tx = new TransactionTemplate(tm);
        this.writer = writer;
        this.matches = matches;
        this.entries = entries;
        this.catalog = catalog;
        this.cache = cache;
        this.loader = loader;
        this.profiles = profiles;
        this.events = events;
    }

    // ------------------------------------------------------------------ write

    /**
     * Applies a finished match exactly once. The match id is the idempotency key: a retry of the same match is
     * answered with the current scores and {@code replayed = true}; the same id with a different payload is
     * rejected. Concurrent attempts are serialized by an advisory lock on the match id.
     */
    public Models.SubmitResult submitMatch(Models.MatchSubmission m) {
        checkAcceptable(m);
        // player_id order: matches that share players lock their entry rows in the same order
        var results = m.results().stream().sorted(Comparator.comparingLong(Models.PlayerResult::playerId)).toList();

        record Tx(List<MatchWriter.Applied> applied, boolean replayed) {
        }
        Tx t = tx.execute(st -> {
            writer.lock(m.matchId());
            var stored = matches.findByIdMatchId(m.matchId());
            if (!stored.isEmpty()) {
                if (!sameMatch(stored, m))
                    throw new Models.IdempotencyConflict("match " + m.matchId() + " was already submitted with a different payload");
                var current = entries.versionedScores(m.leaderboardId(), results.stream().map(Models.PlayerResult::playerId).toList())
                        .stream().map(r -> new MatchWriter.Applied(r.getPlayerId(), r.getScore(), r.getVersion()))
                        .sorted(Comparator.comparingLong(MatchWriter.Applied::playerId)).toList();
                return new Tx(current, true);
            }
            writer.insertResults(m);
            List<MatchWriter.Applied> applied = new ArrayList<>(results.size());
            for (var r : results) applied.add(writer.applyResult(m.leaderboardId(), r));
            return new Tx(applied, false);
        });

        // After the commit. A replay re-applies the current state, which repairs a cache update lost earlier.
        long[] ranks = cache.apply(m.leaderboardId(), t.applied().stream()
                .map(a -> new RankingCache.Versioned(a.playerId(), a.score(), a.version())).toList());
        if (ranks == null) loader.markStale(m.leaderboardId());
        if (!t.replayed()) events.publishEvent(new ScoreChanged(m.leaderboardId()));

        List<Models.PlayerOutcome> out = new ArrayList<>(t.applied().size());
        for (int i = 0; i < t.applied().size(); i++) {
            var a = t.applied().get(i);
            int rank = ranks == null || ranks[i] < 0 ? 0 : (int) ranks[i] + 1;
            out.add(new Models.PlayerOutcome(a.playerId(), a.score(), rank));
        }
        return new Models.SubmitResult(out, t.replayed());
    }

    /**
     * The checks that need no lock or write: payload rules and an open leaderboard. The async path runs them before
     * publishing, so a request that can never be applied is rejected right away instead of in the consumer.
     */
    public void checkAcceptable(Models.MatchSubmission m) {
        validate(m);
        catalog.requireOpen(m.leaderboardId());
    }

    private static void validate(Models.MatchSubmission m) {
        if (m.matchId() == null) throw new IllegalArgumentException("match_id is required");
        if (m.finishedAt() == null || m.finishedAt().toEpochMilli() <= 0)
            throw new IllegalArgumentException("finished_at is required");
        if (m.finishedAt().isAfter(Instant.now().plus(MAX_CLOCK_SKEW)))
            throw new IllegalArgumentException("finished_at is in the future");
        if (m.durationMs() < 0) throw new IllegalArgumentException("duration_ms must be >= 0");
        var rs = m.results();
        if (rs == null || rs.isEmpty() || rs.size() > MAX_PLAYERS_PER_MATCH)
            throw new IllegalArgumentException("a match has 1.." + MAX_PLAYERS_PER_MATCH + " results");
        Set<Long> seen = new HashSet<>();
        for (var r : rs) {
            if (r.playerId() <= 0) throw new IllegalArgumentException("player_id must be > 0");
            if (!seen.add(r.playerId())) throw new IllegalArgumentException("player " + r.playerId() + " appears twice");
            if (r.placement() < 1 || r.placement() > Short.MAX_VALUE)
                throw new IllegalArgumentException("placement must be >= 1");
        }
    }

    private static boolean sameMatch(List<MatchResult> stored, Models.MatchSubmission m) {
        if (stored.size() != m.results().size()) return false;
        Map<Long, Models.PlayerResult> byPlayer = new HashMap<>();
        m.results().forEach(r -> byPlayer.put(r.playerId(), r));
        for (var s : stored) {
            var r = byPlayer.get(s.getId().playerId());
            if (r == null || s.getLeaderboardId() != m.leaderboardId() || s.getScoreDelta() != r.scoreDelta()
                    || s.isWin() != r.win() || s.getPlacement() != r.placement() || s.getDurationMs() != m.durationMs()
                    || !s.getId().finishedAt().equals(m.finishedAt()))
                return false;
        }
        return true;
    }

    // ------------------------------------------------------------------ reads

    public List<Models.Entry> top(int lb, int limit, int offset) {
        catalog.require(lb);
        limit = Math.min(Math.max(limit, 1), 1000);
        offset = Math.max(offset, 0);
        var rows = cache.range(lb, offset, offset + limit - 1L);
        if (rows != null) return hydrate(rows, offset);
        loader.requestRebuild(lb);
        return ranked(entries.top(lb, limit, offset), offset + 1);
    }

    public List<Models.Entry> neighbors(int lb, long player, int radius) {
        catalog.require(lb);
        radius = Math.min(Math.max(radius, 1), 50);
        var n = cache.neighbors(lb, player, radius);
        if (n != null) return hydrate(n.rows(), n.firstRank0());
        loader.requestRebuild(lb);

        var me = entries.stats(lb, player).orElseThrow(() -> new Models.NotFound("player is not ranked"));
        int rank = (int) entries.countAbove(lb, me.getScore(), player) + 1;
        var above = new ArrayList<>(entries.above(lb, me.getScore(), player, radius));
        Collections.reverse(above);                         // nearest first -> best first
        var below = entries.below(lb, me.getScore(), player, radius);
        List<Models.Entry> out = new ArrayList<>(above.size() + 1 + below.size());
        out.addAll(ranked(above, rank - above.size()));
        out.add(entry(me, rank));
        out.addAll(ranked(below, rank + 1));
        return out;
    }

    public Models.PlayerRank playerRank(int lb, long player) {
        catalog.require(lb);
        var s = entries.stats(lb, player).orElseThrow(() -> new Models.NotFound("player is not ranked"));
        Long r0 = cache.rank0(lb, player);
        if (r0 == null) loader.requestRebuild(lb);
        int rank = r0 != null ? (int) (r0 + 1) : (int) entries.countAbove(lb, s.getScore(), player) + 1;
        return new Models.PlayerRank(entry(s, rank), s.getWins(), s.getLosses(), s.getBestScore());
    }

    /** Newest first; pass the finished_at of the last record as {@code before} for the next page. */
    public List<Models.MatchRecord> history(long player, int limit, Instant before) {
        limit = Math.min(Math.max(limit, 1), 100);
        return matches.history(player, before == null ? NO_UPPER_BOUND : before, Limit.of(limit)).stream()
                .map(m -> new Models.MatchRecord(m.getId().matchId(), m.getLeaderboardId(), m.getScoreDelta(),
                        m.isWin(), m.getPlacement(), m.getDurationMs(), m.getId().finishedAt()))
                .toList();
    }

    /** The stored match, or empty when it has not been applied (yet). */
    public Optional<Models.MatchSubmission> findMatch(UUID matchId) {
        var rows = matches.findByIdMatchId(matchId);
        if (rows.isEmpty()) return Optional.empty();
        var first = rows.getFirst();
        var results = rows.stream()
                .sorted(Comparator.comparingInt(MatchResult::getPlacement).thenComparingLong(r -> r.getId().playerId()))
                .map(r -> new Models.PlayerResult(r.getId().playerId(), r.getScoreDelta(), r.isWin(), r.getPlacement()))
                .toList();
        return Optional.of(new Models.MatchSubmission(first.getLeaderboardId(), matchId, first.getId().finishedAt(),
                first.getDurationMs(), results));
    }

    private List<Models.Entry> hydrate(List<RankingCache.Row> rows, long firstRank0) {
        var ps = profiles.getAll(rows.stream().map(RankingCache.Row::playerId).toList());
        List<Models.Entry> out = new ArrayList<>(rows.size());
        for (int i = 0; i < rows.size(); i++) {
            var row = rows.get(i);
            var p = ps.get(row.playerId());
            out.add(new Models.Entry(row.playerId(), p == null ? "?" : p.username(), p == null ? "?" : p.region(),
                    (int) (firstRank0 + i + 1), row.score()));
        }
        return out;
    }

    private static List<Models.Entry> ranked(List<? extends RankedRow> rows, int firstRank) {
        List<Models.Entry> out = new ArrayList<>(rows.size());
        for (int i = 0; i < rows.size(); i++) out.add(entry(rows.get(i), firstRank + i));
        return out;
    }

    private static Models.Entry entry(RankedRow r, int rank) {
        return new Models.Entry(r.getPlayerId(), r.getUsername(), r.getRegion(), rank, r.getScore());
    }
}
