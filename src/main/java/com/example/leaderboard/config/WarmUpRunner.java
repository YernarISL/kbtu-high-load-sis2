package com.example.leaderboard.config;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.time.Duration;

/**
 * JIT warm-up before the pod takes traffic. A new JVM answers its first requests slowly (interpreted code, a
 * CPU limit of 1 core): slow enough to hit the 800 ms read TimeLimiter and open the {@code db-read} breaker, so
 * every pod the HPA adds would start with a burst of 503s. This runner sends {@code leaderboard.warmup.requests}
 * rounds of read requests (top, rank, neighbors, history) to the app's own REST API: through MVC, Jackson,
 * Resilience4j, Redis and Postgres. Nothing is written.
 * <p>
 * Runners finish before Spring Boot reports readiness, so the readiness probe (/actuator/health/readiness) only
 * passes after the warm-up; liveness is already up, so the pod is not restarted meanwhile. Breakers are reset
 * at the end: failures of cold calls must not count against the dependencies. Off by default (0); the
 * Kubernetes ConfigMap turns it on.
 */
@Component
public class WarmUpRunner implements ApplicationRunner {
    private static final Logger log = LoggerFactory.getLogger(WarmUpRunner.class);

    private final WebServerApplicationContext context;
    private final CircuitBreakerRegistry breakers;
    private final int rounds;
    private final int board;
    private final Duration maxDuration;

    public WarmUpRunner(WebServerApplicationContext context, CircuitBreakerRegistry breakers,
                        @Value("${leaderboard.warmup.requests:0}") int rounds,
                        @Value("${leaderboard.warmup.board:5}") int board,
                        @Value("${leaderboard.warmup.max-duration:60s}") Duration maxDuration) {
        this.context = context;
        this.breakers = breakers;
        this.rounds = rounds;
        this.board = board;
        this.maxDuration = maxDuration;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (rounds <= 0) return;
        var http = RestClient.create("http://localhost:" + context.getWebServer().getPort());
        long t0 = System.nanoTime(), deadline = t0 + maxDuration.toNanos();
        int done = 0, failed = 0;
        String[] paths = new String[4];
        for (int i = 0; i < rounds && System.nanoTime() < deadline; i++, done++) {
            long player = 1 + (i % 1000);
            paths[0] = "/v2/leaderboards/" + board + "/top?limit=50&offset=" + 50 * (i % 20);
            paths[1] = "/v2/leaderboards/" + board + "/players/" + player;
            paths[2] = "/v2/leaderboards/" + board + "/players/" + player + "/neighbors?radius=5";
            paths[3] = "/v2/players/" + player + "/matches?limit=20";
            for (String p : paths) {
                try {
                    http.get().uri(p).retrieve().toBodilessEntity();
                } catch (RestClientException e) {
                    if (failed++ == 0) log.info("warm-up: first failed request {}: {}", p, e.getMessage());
                }
            }
        }
        breakers.getAllCircuitBreakers().forEach(CircuitBreaker::reset);
        log.info("warm-up: {} rounds ({} requests, {} not 2xx) in {} ms", done, done * paths.length, failed,
                (System.nanoTime() - t0) / 1_000_000);
    }
}
