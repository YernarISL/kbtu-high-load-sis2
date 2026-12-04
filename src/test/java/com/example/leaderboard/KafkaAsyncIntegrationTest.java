package com.example.leaderboard;

import com.example.leaderboard.core.LeaderboardCore;
import com.example.leaderboard.core.Models;
import com.example.leaderboard.core.RankingCache;
import com.example.leaderboard.core.RankingCacheLoader;
import com.example.leaderboard.kafka.MatchPublisher;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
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
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

/** Async write path: REST -> Kafka -> consumer -> Postgres + Redis, at-least-once delivery, dead letters, outages. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"leaderboard.cache.warmup-interval=1h"})
@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class KafkaAsyncIntegrationTest {
    @Container
    static PostgreSQLContainer pg = new PostgreSQLContainer("postgres:16");
    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7").withExposedPorts(6379);
    @Container
    static ConfluentKafkaContainer kafka = new ConfluentKafkaContainer("confluentinc/cp-kafka:7.5.0")
            .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx256m");
    static final int GRPC_PORT = freePort();
    static final AtomicInteger BOARDS = new AtomicInteger(200);
    static final AtomicLong PLAYERS = new AtomicLong(20_000);
    static final Duration APPLIED_WITHIN = Duration.ofSeconds(30);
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
    LeaderboardCore core;
    @Autowired
    MatchPublisher publisher;
    @Autowired
    KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    RankingCache cache;
    @Autowired
    RankingCacheLoader loader;
    @Autowired
    JdbcTemplate jdbc;
    @Value("${leaderboard.kafka.topic}")
    String topic;
    @Value("${leaderboard.kafka.dead-letter-topic}")
    String dlt;
    @LocalServerPort
    int httpPort;

    final HttpClient http = HttpClient.newHttpClient();
    int lb;
    long winner, loser;

    @BeforeEach
    void seed() {
        if (!seasonCreated) {
            jdbc.update("INSERT INTO seasons VALUES (1, now() - interval '30 days', now() + interval '30 days', true)");
            jdbc.update("INSERT INTO seasons VALUES (2, now() - interval '90 days', now() - interval '30 days', false)");
            seasonCreated = true;
        }
        lb = board(1);
        winner = player();
        loser = player();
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

    Map<String, Object> entry(long player) {
        return jdbc.queryForMap("SELECT score, wins, losses FROM leaderboard_entries "
                + "WHERE leaderboard_id = ? AND player_id = ?", lb, player);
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

    static String body(String matchId, long winner, long loser, int delta) {
        return """
                {"matchId":"%s","finishedAtMs":%d,"durationMs":600000,"results":[
                 {"playerId":%d,"scoreDelta":%d,"isWin":true,"placement":1},
                 {"playerId":%d,"scoreDelta":%d,"isWin":false,"placement":2}]}"""
                .formatted(matchId, System.currentTimeMillis(), winner, delta, loser, -delta);
    }

    @Test
    @Order(1)
    void asyncSubmit_isAppliedByTheConsumer_toPostgresAndRedis() throws Exception {
        assertTrue(loader.rebuild(lb));                       // empty board, ranking cache loaded
        String id = UUID.randomUUID().toString();
        var accepted = post("/v2/leaderboards/" + lb + "/matches/async", body(id, winner, loser, 30));
        assertEquals(202, accepted.statusCode(), accepted.body());
        assertTrue(accepted.body().contains("/v2/matches/" + id));

        await().atMost(APPLIED_WITHIN).until(() -> get("/v2/matches/" + id).statusCode() == 200);
        assertEquals(Map.of("score", 1030, "wins", 1, "losses", 0), entry(winner));
        assertEquals(Map.of("score", 970, "wins", 0, "losses", 1), entry(loser));
        // Redis was updated by the consumer, not rebuilt from Postgres
        assertEquals(List.of(new RankingCache.Row(winner, 1030), new RankingCache.Row(loser, 970)), cache.range(lb, 0, 1));
    }

    @Test
    @Order(2)
    void requestsThatCanNeverBeApplied_areRejectedBeforePublishing() throws Exception {
        int closed = board(2);
        assertEquals(422, post("/v2/leaderboards/" + closed + "/matches/async",
                body(UUID.randomUUID().toString(), winner, loser, 5)).statusCode());
        assertEquals(404, post("/v2/leaderboards/999999/matches/async",
                body(UUID.randomUUID().toString(), winner, loser, 5)).statusCode());
        assertEquals(400, post("/v2/leaderboards/" + lb + "/matches/async",
                body("not-a-uuid", winner, loser, 5)).statusCode());
        assertEquals(400, post("/v2/leaderboards/" + lb + "/matches/async",
                body(UUID.randomUUID().toString(), winner, winner, 5)).statusCode());
    }

    /** Kafka delivers at least once and clients retry: the same match published 3 times changes the score once. */
    @Test
    @Order(3)
    void duplicatePublishes_areAppliedOnce() {
        var m = match(lb, winner, loser, 25);
        for (int i = 0; i < 3; i++) publisher.publish(m);
        await().atMost(APPLIED_WITHIN).until(() -> core.findMatch(m.matchId()).isPresent());
        // the 2nd and 3rd copies are behind the 1st in the same partition (key = match id)
        var marker = match(lb, player(), player(), 1);
        kafkaTemplate.send(topic, m.matchId().toString(), json(marker));
        await().atMost(APPLIED_WITHIN).until(() -> core.findMatch(marker.matchId()).isPresent());
        assertEquals(Map.of("score", 1025, "wins", 1, "losses", 0), entry(winner));
        assertEquals(m, core.findMatch(m.matchId()).orElseThrow());
    }

    /** A record that can never be applied goes to the dead-letter topic and does not block the records behind it. */
    @Test
    @Order(4)
    void poisonRecords_goToTheDeadLetterTopic_andDoNotBlockThePartition() throws Exception {
        String key = "same-partition-" + UUID.randomUUID();
        var unknownPlayer = match(lb, winner, 987_654_321L, 10);
        kafkaTemplate.send(topic, key, "{not json").get();
        kafkaTemplate.send(topic, key, json(unknownPlayer)).get();
        var good = match(lb, winner, loser, 10);
        kafkaTemplate.send(topic, key, json(good)).get();

        await().atMost(APPLIED_WITHIN).until(() -> core.findMatch(good.matchId()).isPresent());
        assertTrue(core.findMatch(unknownPlayer.matchId()).isEmpty());
        assertEquals(1010, entry(winner).get("score"));

        try (var c = new KafkaConsumer<String, String>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-dlt-reader-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"), new StringDeserializer(), new StringDeserializer())) {
            c.subscribe(List.of(dlt));
            List<String> values = new ArrayList<>();
            await().atMost(APPLIED_WITHIN).until(() -> {
                c.poll(Duration.ofMillis(500)).forEach(r -> {
                    if (key.equals(r.key())) values.add(r.value());
                });
                return values.size() >= 2;
            });
            assertEquals("{not json", values.get(0));
            assertTrue(values.get(1).contains(unknownPlayer.matchId().toString()));
        }
    }

    /** Postgres down: the consumer retries and catches up when it is back; nothing is lost or skipped. */
    @Test
    @Order(5)
    void postgresOutage_consumerRetriesUntilTheDatabaseIsBack() throws Exception {
        var docker = pg.getDockerClient();
        var m = match(lb, winner, loser, 40);
        core.checkAcceptable(m);                              // leaderboard status is now in the catalog cache
        docker.pauseContainerCmd(pg.getContainerId()).exec();
        try {
            // accepted while Postgres is paused: the acceptance checks are served from the catalog cache
            publisher.publish(m);
            Thread.sleep(3000);                               // the consumer is failing/waiting meanwhile
        } finally {
            docker.unpauseContainerCmd(pg.getContainerId()).exec();
        }
        await().atMost(APPLIED_WITHIN).until(() -> core.findMatch(m.matchId()).isPresent());
        assertEquals(Map.of("score", 1040, "wins", 1, "losses", 0), entry(winner));
    }

    /** Kafka down: the async submit falls back to a direct Postgres write (200 "applied"), within seconds. */
    @Test
    @Order(6)
    void kafkaOutage_asyncSubmitFallsBackToADirectWrite() throws Exception {
        var docker = kafka.getDockerClient();
        String id = UUID.randomUUID().toString();
        String req = body(id, winner, loser, 5);              // the same body on every attempt
        docker.pauseContainerCmd(kafka.getContainerId()).exec();
        try {
            long t0 = System.nanoTime();
            var r = post("/v2/leaderboards/" + lb + "/matches/async", req);
            assertEquals(200, r.statusCode(), r.body());
            assertTrue(r.body().contains("\"status\":\"applied\""), r.body());
            assertTrue(System.nanoTime() - t0 < 6_000_000_000L, "falls back quickly");
            assertEquals(1005, entry(winner).get("score"));   // applied before the response
        } finally {
            docker.unpauseContainerCmd(kafka.getContainerId()).exec();
        }
        // a retry after the outage goes through Kafka and is a replay: applied once, nothing in the dead-letter topic
        await().atMost(APPLIED_WITHIN).ignoreExceptions().until(() ->
                post("/v2/leaderboards/" + lb + "/matches/async", req).statusCode() == 202);
        var marker = match(lb, player(), player(), 1);
        kafkaTemplate.send(topic, id, json(marker));          // same key = same partition, behind the retry
        await().atMost(APPLIED_WITHIN).until(() -> core.findMatch(marker.matchId()).isPresent());
        assertEquals(1005, entry(winner).get("score"));
    }

    static String json(Models.MatchSubmission m) {
        var rs = m.results().stream().map(r -> """
                {"playerId":%d,"scoreDelta":%d,"win":%b,"placement":%d}""".formatted(
                r.playerId(), r.scoreDelta(), r.win(), r.placement())).toList();
        return """
                {"leaderboardId":%d,"matchId":"%s","finishedAtMs":%d,"durationMs":%d,"results":[%s]}""".formatted(
                m.leaderboardId(), m.matchId(), m.finishedAt().toEpochMilli(), m.durationMs(), String.join(",", rs));
    }
}
