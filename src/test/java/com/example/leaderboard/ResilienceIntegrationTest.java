package com.example.leaderboard;

import com.example.leaderboard.core.LeaderboardCore;
import com.example.leaderboard.core.RankingCacheLoader;
import com.example.leaderboard.core.TopCache;
import com.example.leaderboard.resilience.ResilienceConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Resilience4j around every dependency: timeouts, circuit breakers and fallbacks, with Postgres, Kafka and Redis
 * paused in turn (a paused container accepts connections but never answers: the worst case for timeouts).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "leaderboard.cache.warmup-interval=1h",
        "leaderboard.catalog.refresh-after=1s",
        // small windows so a test opens a breaker with a few calls
        "resilience4j.circuitbreaker.instances.db-read.sliding-window-size=4",
        "resilience4j.circuitbreaker.instances.db-read.minimum-number-of-calls=4",
        "resilience4j.circuitbreaker.instances.db-read.wait-duration-in-open-state=2s"})
@Testcontainers
class ResilienceIntegrationTest {
    @Container
    static PostgreSQLContainer pg = new PostgreSQLContainer("postgres:16");
    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7").withExposedPorts(6379);
    @Container
    static ConfluentKafkaContainer kafka = new ConfluentKafkaContainer("confluentinc/cp-kafka:7.5.0")
            .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx256m");
    static final int GRPC_PORT = freePort();
    static final AtomicInteger BOARDS = new AtomicInteger(300);
    static final AtomicLong PLAYERS = new AtomicLong(30_000);
    static boolean seasonCreated;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", pg::getJdbcUrl);
        r.add("spring.datasource.username", pg::getUsername);
        r.add("spring.datasource.password", pg::getPassword);
        r.add("spring.data.redis.host", redis::getHost);
        r.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
        r.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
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
    CircuitBreakerRegistry breakers;
    @Autowired
    LeaderboardCore core;
    @Autowired
    RankingCacheLoader loader;
    @Autowired
    TopCache topCache;
    @Autowired
    JdbcTemplate jdbc;
    @LocalServerPort
    int httpPort;

    final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    int lb;
    long winner, loser;

    @BeforeEach
    void seed() {
        breakers.getAllCircuitBreakers().forEach(CircuitBreaker::reset);
        if (!seasonCreated) {
            jdbc.update("INSERT INTO seasons VALUES (1, now() - interval '30 days', now() + interval '30 days', true)");
            seasonCreated = true;
        }
        lb = BOARDS.incrementAndGet();
        jdbc.update("INSERT INTO leaderboards VALUES (?, 1, ?)", lb, "mode-" + lb);
        winner = player();
        loser = player();
    }

    long player() {
        long id = PLAYERS.incrementAndGet();
        jdbc.update("INSERT INTO players (id, username, region) VALUES (?, ?, 'KZ')", id, "p-" + id);
        return id;
    }

    int score(long player) {
        return jdbc.queryForObject("SELECT score FROM leaderboard_entries WHERE leaderboard_id = ? AND player_id = ?",
                Integer.class, lb, player);
    }

    HttpResponse<String> post(String path, String body) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + httpPort + path))
                        .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + httpPort + path)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    String body(String matchId, int delta) {
        return """
                {"matchId":"%s","finishedAtMs":%d,"durationMs":600000,"results":[
                 {"playerId":%d,"scoreDelta":%d,"isWin":true,"placement":1},
                 {"playerId":%d,"scoreDelta":%d,"isWin":false,"placement":2}]}"""
                .formatted(matchId, System.currentTimeMillis(), winner, delta, loser, -delta);
    }

    void paused(GenericContainer<?> c, ThrowingRunnable r) throws Exception {
        var docker = c.getDockerClient();
        docker.pauseContainerCmd(c.getContainerId()).exec();
        try {
            r.run();
        } finally {
            docker.unpauseContainerCmd(c.getContainerId()).exec();
        }
    }

    interface ThrowingRunnable {
        void run() throws Exception;
    }

    static long ms(long t0) {
        return (System.nanoTime() - t0) / 1_000_000;
    }

    // ------------------------------------------------------------ Postgres

    /** Write fallback: Postgres hangs -> TimeLimiter gives up -> the match is queued in Kafka (202) and applied later. */
    @Test
    void postgresDown_syncWriteIsQueuedInKafka_andAppliedWhenItIsBack() throws Exception {
        assertEquals(200, post("/v2/leaderboards/" + lb + "/matches", body(UUID.randomUUID().toString(), 10)).statusCode());
        String id = UUID.randomUUID().toString();
        paused(pg, () -> {
            long t0 = System.nanoTime();
            var r = post("/v2/leaderboards/" + lb + "/matches", body(id, 20));
            assertEquals(202, r.statusCode(), r.body());
            assertTrue(r.body().contains("\"status\":\"queued\""), r.body());
            assertTrue(ms(t0) < 6000, "db-write TimeLimiter (1.5 s) + publish, not the 30 s socket timeout: " + ms(t0));
        });
        await().atMost(Duration.ofSeconds(30)).until(() -> get("/v2/matches/" + id).statusCode() == 200);
        assertEquals(1030, score(winner));
    }

    /**
     * The leaderboard status is older than refresh-after when Postgres freezes: the old status is used (its background
     * reload fails) and the write is queued in time. Before, the status expired and its reload hung for 30 s.
     */
    @Test
    void postgresDown_staleLeaderboardStatusIsKept_writeIsStillQueued() throws Exception {
        assertEquals(200, post("/v2/leaderboards/" + lb + "/matches", body(UUID.randomUUID().toString(), 10)).statusCode());
        Thread.sleep(2500);                                   // > refresh-after (1 s in this test)
        String id = UUID.randomUUID().toString();
        paused(pg, () -> {
            for (int i = 0; i < 2; i++) {                     // the 2nd one runs while the 1st refresh has failed
                long t0 = System.nanoTime();
                var r = post("/v2/leaderboards/" + lb + "/matches", body(i == 0 ? id : UUID.randomUUID().toString(), 5));
                assertEquals(202, r.statusCode(), r.body());
                // 1.5 s db-write timeout + the publish (the first one in a context also fetches topic metadata);
                // the point is: far below the 30 s socket timeout the status reload used to hang on
                assertTrue(ms(t0) < 6000, "no 30 s hang on the status reload: " + ms(t0));
            }
            // a status never loaded: one bounded load attempt (db-read TimeLimiter), then 503
            long t0 = System.nanoTime();
            var unknown = post("/v2/leaderboards/" + (lb + 50_000) + "/matches", body(UUID.randomUUID().toString(), 5));
            assertEquals(503, unknown.statusCode(), unknown.body());
            assertTrue(ms(t0) < 5000, "bounded cold load: " + ms(t0));
        });
        await().atMost(Duration.ofSeconds(30)).until(() -> get("/v2/matches/" + id).statusCode() == 200);
    }

    /** Read fallback: the last known answer, marked stale; nothing known -> 503. Then the breaker opens and fails fast. */
    @Test
    void postgresDown_readsServeTheLastKnownAnswer_andTheBreakerOpens() throws Exception {
        assertEquals(200, post("/v2/leaderboards/" + lb + "/matches", body(UUID.randomUUID().toString(), 10)).statusCode());
        var fresh = get("/v2/leaderboards/" + lb + "/players/" + winner);
        assertEquals(200, fresh.statusCode());
        assertTrue(fresh.headers().firstValue("X-Data-Stale").isEmpty());
        CircuitBreaker cb = breakers.circuitBreaker(ResilienceConfig.DB_READ);

        paused(pg, () -> {
            var stale = get("/v2/leaderboards/" + lb + "/players/" + winner);
            assertEquals(200, stale.statusCode());
            assertEquals("true", stale.headers().firstValue("X-Data-Stale").orElseThrow());
            assertEquals(fresh.body(), stale.body());
            assertEquals(503, get("/v2/leaderboards/" + lb + "/players/" + loser).statusCode(), "never read before");

            // 4 calls in the window (sliding-window-size=4 in this test), all timed out -> open
            for (int i = 0; i < 4 && cb.getState() != CircuitBreaker.State.OPEN; i++)
                get("/v2/leaderboards/" + lb + "/players/" + winner);
            assertEquals(CircuitBreaker.State.OPEN, cb.getState());
            long t0 = System.nanoTime();
            var fast = get("/v2/leaderboards/" + lb + "/players/" + winner);
            assertEquals("true", fast.headers().firstValue("X-Data-Stale").orElseThrow());
            assertTrue(ms(t0) < 300, "open breaker: no call to Postgres, no 800 ms timeout: " + ms(t0));
        });
        // half-open after 2 s, closed after 3 successful trial calls
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(300)).until(() -> {
            var r = get("/v2/leaderboards/" + lb + "/players/" + winner);
            return r.headers().firstValue("X-Data-Stale").isEmpty() && cb.getState() == CircuitBreaker.State.CLOSED;
        });
    }

    // ------------------------------------------------------------ Kafka

    @Test
    void kafkaDown_asyncWriteFallsBackToPostgres_andTheBreakerOpens() throws Exception {
        CircuitBreaker cb = breakers.circuitBreaker(ResilienceConfig.KAFKA);
        paused(kafka, () -> {
            var r = post("/v2/leaderboards/" + lb + "/matches/async", body(UUID.randomUUID().toString(), 7));
            assertEquals(200, r.statusCode(), r.body());
            assertTrue(r.body().contains("\"status\":\"applied\""), r.body());
            assertEquals(1007, score(winner));
            for (int i = 0; i < 5 && cb.getState() != CircuitBreaker.State.OPEN; i++)
                post("/v2/leaderboards/" + lb + "/matches/async", body(UUID.randomUUID().toString(), 1));
            assertEquals(CircuitBreaker.State.OPEN, cb.getState());
            long t0 = System.nanoTime();
            assertEquals(200, post("/v2/leaderboards/" + lb + "/matches/async", body(UUID.randomUUID().toString(), 1)).statusCode());
            assertTrue(ms(t0) < 1000, "open breaker: straight to the fallback: " + ms(t0));
        });
    }

    @Test
    void postgresAndKafkaDown_writeFailsWith503() throws Exception {
        assertEquals(200, post("/v2/leaderboards/" + lb + "/matches", body(UUID.randomUUID().toString(), 10)).statusCode());
        paused(kafka, () -> paused(pg, () -> {
            var r = post("/v2/leaderboards/" + lb + "/matches", body(UUID.randomUUID().toString(), 3));
            assertEquals(503, r.statusCode(), r.body());
        }));
    }

    // ------------------------------------------------------------ Redis

    /** Redis hangs: the breaker opens after a few 200 ms timeouts; after that reads go to Postgres at once. */
    @Test
    void redisDown_breakerOpens_readsComeFromPostgresWithoutWaiting() throws Exception {
        assertEquals(200, post("/v2/leaderboards/" + lb + "/matches", body(UUID.randomUUID().toString(), 10)).statusCode());
        assertTrue(loader.rebuild(lb));
        CircuitBreaker cb = breakers.circuitBreaker(ResilienceConfig.REDIS);
        paused(redis, () -> {
            for (int i = 0; i < 10 && cb.getState() != CircuitBreaker.State.OPEN; i++) core.top(lb, 10, 0);
            assertEquals(CircuitBreaker.State.OPEN, cb.getState());
            long t0 = System.nanoTime();
            assertEquals(winner, core.top(lb, 10, 0).getFirst().playerId());
            assertEquals(winner, topCache.top(lb, 10, 0).entries().getFirst().playerId());   // Spring Cache too
            assertTrue(ms(t0) < 150, "no Redis timeouts while open: " + ms(t0));
        });
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(300)).until(() -> {
            core.top(lb, 10, 0);
            return cb.getState() == CircuitBreaker.State.CLOSED;
        });
    }
}
