package com.example.leaderboard.kafka;

import com.example.leaderboard.core.LeaderboardCore;
import com.example.leaderboard.core.Models;
import com.example.leaderboard.resilience.Failures;
import com.example.leaderboard.resilience.Resilience;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

import static com.example.leaderboard.resilience.ResilienceConfig.KAFKA;

/**
 * Async write path, producer side: checks the match and publishes it to Kafka. Postgres and Redis are updated later
 * by {@link MatchConsumer}. Returns only after the broker has acknowledged the record (acks=all, idempotent
 * producer), so an accepted match is durable in Kafka. The send runs through the {@code kafka} timeout, retry and
 * circuit breaker; any broker failure is reported as {@link Models.QueueUnavailable}.
 * The record key is the match id: retries of one match land in one partition, and the consumer applies it once.
 */
@Service
public class MatchPublisher {
    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;
    private final LeaderboardCore core;
    private final Resilience resilience;
    private final String topic;

    public MatchPublisher(KafkaTemplate<String, String> kafka, JsonMapper json, LeaderboardCore core,
                          Resilience resilience, @Value("${leaderboard.kafka.topic}") String topic) {
        this.kafka = kafka;
        this.json = json;
        this.core = core;
        this.resilience = resilience;
        this.topic = topic;
    }

    public void publish(Models.MatchSubmission m) {
        core.checkAcceptable(m);
        String key = m.matchId().toString();
        String value = json.writeValueAsString(MatchEvent.of(m));
        try {
            resilience.callAsync(KAFKA, KAFKA, KAFKA, () -> kafka.send(topic, key, value));
        } catch (RuntimeException e) {
            if (Failures.isKafkaFailure(e) || Failures.isOpenCircuit(e) || e instanceof Resilience.DependencyTimeout)
                throw new Models.QueueUnavailable("could not publish match " + key, e);
            throw e;
        }
    }
}
