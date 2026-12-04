package com.example.leaderboard;

import com.example.leaderboard.client.LeaderboardClient;
import com.example.leaderboard.client.RestLeaderboardClient;
import com.example.leaderboard.core.LeaderboardCore;
import com.example.leaderboard.core.Models;
import com.example.leaderboard.core.RankingCache;
import com.example.leaderboard.core.RankingCacheLoader;
import com.example.leaderboard.core.TopCache;
import com.example.leaderboard.resilience.ResilienceConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import com.example.leaderboard.rest.LeaderboardRestController.PlayerResultDto;
import com.example.leaderboard.rest.LeaderboardRestController.SubmitMatchBody;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.io.IOException;
import java.net.ServerSocket;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doNothing;

/** Match writes, idempotency, cache/Postgres consistency and error mapping against real PostgreSQL and Redis. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"leaderboard.cache.warmup-interval=1h", "leaderboard.cache.top-ttl=2s",
                // the async path has its own test (KafkaAsyncIntegrationTest); never touch a local broker from here
                "spring.kafka.bootstrap-servers=localhost:1", "spring.kafka.listener.auto-startup=false",
                "spring.kafka.admin.auto-create=false"})
@Testcontainers
class LeaderboardServiceIntegrationTest {
    @Container
    static PostgreSQLContainer pg = new PostgreSQLContainer("postgres:16");
    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7").withExposedPorts(6379);
    static final int GRPC_PORT = freePort();
    static final AtomicInteger BOARDS = new AtomicInteger(100);
    static final AtomicLong PLAYERS = new AtomicLong(10_000);
    static final int OPEN_SEASON = 1, CLOSED_SEASON = 2;
    static boolean seasonsCreated;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", pg::getJdbcUrl);
        r.add("spring.datasource.username", pg::getUsername);
        r.add("spring.datasource.password", pg::getPassword);
        r.add("spring.data.redis.host", redis::getHost);
        r.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
        r.add("spring.grpc.server.port", () -> GRPC_PORT);
    }

    static int freePort() {
        try (var s = new ServerSocket(0)) {
            return s.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    @Autowired
    LeaderboardCore core;
    @Autowired
    RankingCache cache;
    /** Background rebuilds are switched off, so each test decides when the cache is loaded. */
    @MockitoSpyBean
    RankingCacheLoader loader;
    @Autowired
    JdbcTemplate jdbc;
    @Autowired
    TopCache topCache;
    @Autowired
    CircuitBreakerRegistry breakers;
    @Autowired
    StringRedisTemplate redisTemplate;
    @LocalServerPort
    int httpPort;

    static LeaderboardClient grpc;
    int lb, closedLb;
    long winner, loser;

    @BeforeAll
    static void client() {
        grpc = new LeaderboardClient("localhost:" + GRPC_PORT);
    }

    @AfterAll
    static void closeClient() {
        grpc.close();
    }

    @BeforeEach
    void seed() {
        doNothing().when(loader).requestRebuild(anyInt());
        if (!seasonsCreated) {
            jdbc.update("INSERT INTO seasons VALUES (?, now() - interval '30 days', now() + interval '30 days', true)", OPEN_SEASON);
            jdbc.update("INSERT INTO seasons VALUES (?, now() - interval '90 days', now() - interval '30 days', false)", CLOSED_SEASON);
            seasonsCreated = true;
        }
        lb = board(OPEN_SEASON);
        closedLb = board(CLOSED_SEASON);
        winner = player();
        loser = player();
        // a previous test may have paused Redis: wait until the cache stops skipping it
        long until = System.nanoTime() + 10_000_000_000L;
        while (cache.loadedOrLoading(lb) == null && System.nanoTime() < until) Thread.onSpinWait();
    }

    int board(int season) {
        int id = BOARDS.incrementAndGet();
        jdbc.update("INSERT INTO leaderboards VALUES (?, ?, ?)", id, season, "mode-" + id);
        return id;
    }

    long player() {
        long id = PLAYERS.incrementAndGet();
        jdbc.update("INSERT INTO players (id, username, region) VALUES (?, ?, 'KZ')", id, "p-" + id);
        return id;
    }

    static Models.MatchSubmission match(int lb, long winner, long loser, int delta) {
        return new Models.MatchSubmission(lb, UUID.randomUUID(), Instant.now().truncatedTo(ChronoUnit.MILLIS), 600_000,
                List.of(new Models.PlayerResult(winner, delta, true, 1), new Models.PlayerResult(loser, -delta, false, 2)));
    }

    Map<String, Object> entry(int lb, long player) {
        return jdbc.queryForMap("SELECT score, wins, losses, best_score FROM leaderboard_entries "
                + "WHERE leaderboard_id = ? AND player_id = ?", lb, player);
    }

    // ------------------------------------------------------------ writes and idempotency

    @Test
    void concurrentAttemptsOfOneMatch_applyOnce() throws Exception {
        var m = match(lb, winner, loser, 25);
        var pool = Executors.newFixedThreadPool(16);
        List<Future<Models.SubmitResult>> fs = new ArrayList<>();
        for (int i = 0; i < 16; i++) fs.add(pool.submit(() -> core.submitMatch(m)));
        int replays = 0;
        for (var f : fs) {
            var r = f.get();
            assertEquals(List.of(winner, loser), r.players().stream().map(Models.PlayerOutcome::playerId).sorted().toList());
            if (r.replayed()) replays++;
        }
        pool.shutdown();
        assertEquals(15, replays);
        assertEquals(2, jdbc.queryForObject("SELECT count(*) FROM match_results WHERE match_id = ?", Integer.class, m.matchId()));
        assertEquals(Map.of("score", 1025, "wins", 1, "losses", 0, "best_score", 1025), entry(lb, winner));
        assertEquals(Map.of("score", 975, "wins", 0, "losses", 1, "best_score", 1000), entry(lb, loser));
    }

    @Test
    void sameMatchIdWithAnotherPayload_isRejected() {
        var m = match(lb, winner, loser, 25);
        core.submitMatch(m);
        var otherDelta = new Models.MatchSubmission(lb, m.matchId(), m.finishedAt(), m.durationMs(),
                List.of(new Models.PlayerResult(winner, 99, true, 1), new Models.PlayerResult(loser, -25, false, 2)));
        assertThrows(Models.IdempotencyConflict.class, () -> core.submitMatch(otherDelta));
        // finished_at is part of the primary key, so this one would not even conflict on insert
        var otherTime = new Models.MatchSubmission(lb, m.matchId(), m.finishedAt().minusSeconds(60), m.durationMs(), m.results());
        assertThrows(Models.IdempotencyConflict.class, () -> core.submitMatch(otherTime));
        assertEquals(1025, entry(lb, winner).get("score"));
    }

    @Test
    void scoreNeverDropsBelowZero_bestScoreKeepsTheMaximum() {
        core.submitMatch(match(lb, winner, loser, 300));
        core.submitMatch(match(lb, winner, loser, 900));
        assertEquals(Map.of("score", 2200, "wins", 2, "losses", 0, "best_score", 2200), entry(lb, winner));
        assertEquals(Map.of("score", 0, "wins", 0, "losses", 2, "best_score", 1000), entry(lb, loser));
        core.submitMatch(match(lb, loser, winner, 50));
        assertEquals(Map.of("score", 2150, "wins", 2, "losses", 1, "best_score", 2200), entry(lb, winner));
        assertEquals(50, entry(lb, loser).get("score"));
    }

    @Test
    void invalidMatches_areRejected() {
        assertThrows(Models.NotFound.class, () -> core.submitMatch(match(999_999, winner, loser, 10)));
        assertThrows(Models.LeaderboardClosed.class, () -> core.submitMatch(match(closedLb, winner, loser, 10)));
        assertThrows(DataIntegrityViolationException.class, () -> core.submitMatch(match(lb, winner, 987_654_321L, 10)));
        assertThrows(IllegalArgumentException.class, () -> core.submitMatch(match(lb, winner, winner, 10)));
        var future = new Models.MatchSubmission(lb, UUID.randomUUID(), Instant.now().plus(1, ChronoUnit.HOURS), 1,
                List.of(new Models.PlayerResult(winner, 1, true, 1)));
        assertThrows(IllegalArgumentException.class, () -> core.submitMatch(future));
        // the failed insert rolled back: nothing was written for the unknown player's match
        assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM leaderboard_entries WHERE leaderboard_id = ?", Integer.class, lb));
    }

    @Test
    void historyIsNewestFirst_withKeysetPaging() {
        var t0 = Instant.now().minus(10, ChronoUnit.MINUTES).truncatedTo(ChronoUnit.MILLIS);
        for (int i = 0; i < 5; i++)
            core.submitMatch(new Models.MatchSubmission(lb, UUID.randomUUID(), t0.plusSeconds(i), 1000,
                    List.of(new Models.PlayerResult(winner, i, true, 1), new Models.PlayerResult(loser, -i, false, 2))));
        var page1 = core.history(winner, 3, null);
        assertEquals(List.of(4, 3, 2), page1.stream().map(Models.MatchRecord::scoreDelta).toList());
        var page2 = core.history(winner, 3, page1.getLast().finishedAt());
        assertEquals(List.of(1, 0), page2.stream().map(Models.MatchRecord::scoreDelta).toList());
    }

    // ------------------------------------------------------------ Redis cache vs Postgres

    /** 20 players in tied pairs: both paths must order (score DESC, player_id DESC) and rank the same way. */
    @Test
    void cacheAndPostgresAgree_onOrderTiesAndRanks() {
        List<Long> ps = new ArrayList<>();
        for (int i = 0; i < 20; i++) ps.add(player());
        for (int i = 0; i < 20; i += 2) {                     // ps[i], ps[i+1] both end at 1000 + 10*i
            core.submitMatch(new Models.MatchSubmission(lb, UUID.randomUUID(), Instant.now().truncatedTo(ChronoUnit.MILLIS), 1,
                    List.of(new Models.PlayerResult(ps.get(i), 10 * i, true, 1), new Models.PlayerResult(ps.get(i + 1), 10 * i, true, 1))));
        }
        long mid = ps.get(9);
        var pgTop = core.top(lb, 100, 0);
        var pgTopPage = core.top(lb, 5, 3);
        var pgNeighbors = core.neighbors(lb, mid, 3);
        var pgRank = core.playerRank(lb, mid);

        assertTrue(loader.rebuild(lb));
        assertNotNull(cache.range(lb, 0, 0), "cache should be loaded");
        assertEquals(pgTop, core.top(lb, 100, 0));
        assertEquals(pgTopPage, core.top(lb, 5, 3));
        assertEquals(pgNeighbors, core.neighbors(lb, mid, 3));
        assertEquals(pgRank, core.playerRank(lb, mid));

        // expected order: higher score first, then higher player id
        var expected = new ArrayList<>(ps);
        expected.sort(Comparator.comparingInt((Long p) -> ps.indexOf(p) / 2).reversed().thenComparing(Comparator.reverseOrder()));
        assertEquals(expected, pgTop.stream().map(Models.Entry::playerId).toList());
        // pairs 9..5 hold ranks 1-10; in pair 4 ps[9] (higher id) is 11th
        assertEquals(11, pgRank.entry().rank());
        assertEquals(List.of(8, 9, 10, 11, 12, 13, 14), pgNeighbors.stream().map(Models.Entry::rank).toList());
    }

    @Test
    void writesUpdateALoadedCache_andReportRanks() {
        assertTrue(loader.rebuild(lb));                       // empty board, loaded
        var r = core.submitMatch(match(lb, winner, loser, 25));
        assertEquals(List.of(1, 2), r.players().stream().sorted(Comparator.comparingInt(Models.PlayerOutcome::score).reversed())
                .map(Models.PlayerOutcome::rank).toList());
        assertEquals(0L, cache.rank0(lb, winner));
        var again = core.submitMatch(new Models.MatchSubmission(lb, UUID.randomUUID(), Instant.now(), 1,
                List.of(new Models.PlayerResult(loser, 500, true, 1))));
        assertEquals(1, again.players().getFirst().rank());
        assertEquals(1475, core.playerRank(lb, loser).entry().score());
    }

    /** Redis is a cache: writes keep working while it is down, reads come from Postgres, and the board is rebuilt after. */
    @Test
    void redisOutage_writesSucceed_readsFallBack_cacheIsInvalidatedAndRebuilt() throws Exception {
        core.submitMatch(match(lb, winner, loser, 25));
        assertTrue(loader.rebuild(lb));
        var docker = redis.getDockerClient();
        docker.pauseContainerCmd(redis.getContainerId()).exec();
        Models.SubmitResult during;
        try {
            during = core.submitMatch(match(lb, loser, winner, 100));      // loser: 975 -> 1075, winner: 1025 -> 925
            assertFalse(during.replayed());
            assertTrue(during.players().stream().allMatch(p -> p.rank() == 0), "rank unknown while the cache is down");
            assertEquals(loser, core.top(lb, 1, 0).getFirst().playerId());  // served by Postgres
        } finally {
            docker.unpauseContainerCmd(redis.getContainerId()).exec();
        }
        // the failed update marked the board stale; it is invalidated once Redis answers again
        long until = System.nanoTime() + 10_000_000_000L;
        while (!Boolean.FALSE.equals(cache.loadedOrLoading(lb)) && System.nanoTime() < until) Thread.sleep(100);
        assertEquals(Boolean.FALSE, cache.loadedOrLoading(lb));
        assertNull(cache.range(lb, 0, 0));

        assertTrue(loader.rebuild(lb));
        assertEquals(List.of(loser, winner), cache.range(lb, 0, 1).stream().map(RankingCache.Row::playerId).toList());
        assertEquals(1075, core.top(lb, 1, 0).getFirst().score());
    }

    // ------------------------------------------------------------ cache-aside for GET top (@Cacheable + TTL)

    @Test
    void topIsCacheAside_withTtl() throws Exception {
        core.submitMatch(match(lb, winner, loser, 25));
        String key = "top::" + lb + ":10:0";
        assertEquals(Boolean.FALSE, redisTemplate.hasKey(key));

        assertEquals(2, topCache.top(lb, 10, 0).entries().size());          // miss: computed and stored
        // Spring Data Redis 4 writes cache entries asynchronously: the SET follows the response by a moment
        long stored = System.nanoTime() + 2_000_000_000L;
        while (!Boolean.TRUE.equals(redisTemplate.hasKey(key)) && System.nanoTime() < stored) Thread.sleep(10);
        assertEquals(Boolean.TRUE, redisTemplate.hasKey(key), () -> {
            var cb = breakers.circuitBreaker(ResilienceConfig.REDIS);
            return "page not stored: redis breaker " + cb.getState() + ", not permitted "
                    + cb.getMetrics().getNumberOfNotPermittedCalls() + ", keys " + redisTemplate.keys("top::*");
        });
        long ttlMs = redisTemplate.getExpire(key, java.util.concurrent.TimeUnit.MILLISECONDS);
        assertTrue(ttlMs > 0 && ttlMs <= 2000, "TTL " + ttlMs);

        core.submitMatch(match(lb, player(), player(), 10));                  // the board changes
        assertEquals(2, topCache.top(lb, 10, 0).entries().size(), "hit: the cached page is served");
        assertEquals(2, grpc.top(lb, 10).getEntriesCount(), "gRPC GetTop goes through the same cache");
        assertEquals(4, core.top(lb, 10, 0).size(), "the uncached path sees the change");

        long until = System.nanoTime() + 5_000_000_000L;                     // after the TTL: miss again
        while (Boolean.TRUE.equals(redisTemplate.hasKey(key)) && System.nanoTime() < until) Thread.sleep(100);
        assertEquals(4, topCache.top(lb, 10, 0).entries().size());
        assertEquals(4, new RestLeaderboardClient("http://localhost:" + httpPort, true).top(lb, 10).size());
    }

    @Test
    void topCache_unknownBoardIsNotCached() {
        assertThrows(Models.NotFound.class, () -> topCache.top(999_998, 10, 0));
        assertEquals(Boolean.FALSE, redisTemplate.hasKey("top::999998:10:0"));
    }

    // ------------------------------------------------------------ partitions

    @Test
    void ensurePartitions_movesRowsOutOfDefault() {
        var far = Instant.parse("2031-03-15T10:00:00Z");
        jdbc.update("INSERT INTO match_results VALUES (gen_random_uuid(), 1, 1, 1, true, 1, 1, ?)", java.sql.Timestamp.from(far));
        assertEquals("match_results_default", jdbc.queryForObject(
                "SELECT tableoid::regclass::text FROM match_results WHERE finished_at = ?", String.class, java.sql.Timestamp.from(far)));
        assertEquals(1, jdbc.queryForObject("SELECT ensure_match_partitions('2031-03-01', '2031-03-01')", Integer.class));
        assertEquals("match_results_2031_03", jdbc.queryForObject(
                "SELECT tableoid::regclass::text FROM match_results WHERE finished_at = ?", String.class, java.sql.Timestamp.from(far)));
        assertEquals(0, jdbc.queryForObject("SELECT ensure_match_partitions('2031-03-01', '2031-03-01')", Integer.class));
    }

    // ------------------------------------------------------------ gRPC end to end

    @Test
    void grpc_retryIsReplayed_andReadsWork() {
        // warm-up, so the first attempt below does not run into the 2 s deadline on a cold JVM
        // (the client would then retry and the first response would already be a replay)
        grpc.submitMatch(LeaderboardClient.oneVsOne(lb, player(), player(), 1));
        var req = LeaderboardClient.oneVsOne(lb, winner, loser, 25);
        var first = grpc.submitMatch(req);
        var again = grpc.submitMatch(req);
        assertFalse(first.getReplayed());
        assertTrue(again.getReplayed());
        assertEquals(first.getPlayersList().stream().map(p -> p.getScore()).toList(),
                again.getPlayersList().stream().map(p -> p.getScore()).toList());

        assertEquals(4, grpc.top(lb, 10).getEntriesCount());
        var me = grpc.playerRank(lb, winner);
        assertEquals("p-" + winner, me.getEntry().getUsername());
        assertEquals(1, me.getEntry().getRank());
        assertEquals(1, me.getWins());
        assertEquals(4, grpc.neighbors(lb, winner, 5).getEntriesCount());
        assertEquals(req.getMatchId(), grpc.history(winner, 10).getMatches(0).getMatchId());
    }

    @Test
    void grpc_statusCodes() {
        assertEquals(Status.Code.NOT_FOUND, grpcError(() -> grpc.playerRank(lb, winner)));          // not ranked yet
        assertEquals(Status.Code.NOT_FOUND, grpcError(() -> grpc.top(999_999, 10)));
        assertEquals(Status.Code.INVALID_ARGUMENT, grpcError(() -> grpc.submitMatch(
                LeaderboardClient.oneVsOne(lb, winner, loser, 1).toBuilder().setMatchId("not-a-uuid").build())));
        assertEquals(Status.Code.INVALID_ARGUMENT,          // unknown player violates the foreign key
                grpcError(() -> grpc.submitMatch(LeaderboardClient.oneVsOne(lb, winner, 987_654_321L, 1))));
        assertEquals(Status.Code.FAILED_PRECONDITION,
                grpcError(() -> grpc.submitMatch(LeaderboardClient.oneVsOne(closedLb, winner, loser, 1))));
        var req = LeaderboardClient.oneVsOne(lb, winner, loser, 1);
        grpc.submitMatch(req);
        assertEquals(Status.Code.ALREADY_EXISTS, grpcError(() -> grpc.submitMatch(req.toBuilder().setDurationMs(5).build())));
    }

    static Status.Code grpcError(Runnable r) {
        return assertThrows(StatusRuntimeException.class, r::run).getStatus().getCode();
    }

    // ------------------------------------------------------------ REST baseline

    @Test
    void rest_sameDataAndSameSemantics() {
        var rest = new RestLeaderboardClient("http://localhost:" + httpPort, true);
        var body = RestLeaderboardClient.oneVsOne(winner, loser, 40);
        var first = rest.submitMatch(lb, body);
        var again = rest.submitMatch(lb, body);
        assertFalse(first.replayed());
        assertTrue(again.replayed());

        var restMe = rest.playerRank(lb, winner);
        var grpcMe = grpc.playerRank(lb, winner);
        assertEquals(grpcMe.getEntry().getScore(), restMe.entry().score());
        assertEquals(grpcMe.getEntry().getRank(), restMe.entry().rank());
        assertEquals(grpcMe.getEntry().getUsername(), restMe.entry().username());
        assertEquals(grpcMe.getBestScore(), restMe.bestScore());
        assertEquals(body.matchId(), rest.history(winner, 5).getFirst().matchId());

        var changed = new SubmitMatchBody(body.matchId(), body.finishedAtMs(), body.durationMs(),
                List.of(new PlayerResultDto(winner, 41, true, 1), new PlayerResultDto(loser, -40, false, 2)));
        assertEquals(409, restError(() -> rest.submitMatch(lb, changed)));
        assertEquals(422, restError(() -> rest.submitMatch(closedLb, RestLeaderboardClient.oneVsOne(winner, loser, 1))));
        assertEquals(404, restError(() -> rest.playerRank(lb, 987_654_321L)));
        assertEquals(400, restError(() -> rest.submitMatch(lb, RestLeaderboardClient.oneVsOne(winner, 987_654_321L, 1))));
    }

    static int restError(Runnable r) {
        return assertThrows(RestLeaderboardClient.RestException.class, r::run).status;
    }
}
