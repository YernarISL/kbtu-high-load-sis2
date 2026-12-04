package com.example.leaderboard.kafka;

import com.example.leaderboard.core.LeaderboardCore;
import com.example.leaderboard.core.Models;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Async write path, producer side: checks the match and publishes it to Kafka. Postgres and Redis are updated later
 * by {@link MatchConsumer}. Returns only after the broker has acknowledged the record (acks=all, idempotent
 * producer), so an accepted match is durable in Kafka; a failure is reported as {@link Models.QueueUnavailable}.
 * The record key is the match id: retries of one match land in one partition, and the consumer applies it once.
 */
@Service
public class MatchPublisher {
    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;
    private final LeaderboardCore core;
    private final String topic;
    private final Duration sendTimeout;

    public MatchPublisher(KafkaTemplate<String, String> kafka, JsonMapper json, LeaderboardCore core,
                          @Value("${leaderboard.kafka.topic}") String topic,
                          @Value("${leaderboard.kafka.send-timeout:5s}") Duration sendTimeout) {
        this.kafka = kafka;
        this.json = json;
        this.core = core;
        this.topic = topic;
        this.sendTimeout = sendTimeout;
    }

    public void publish(Models.MatchSubmission m) {
        core.checkAcceptable(m);
        String key = m.matchId().toString();
        try {
            kafka.send(topic, key, json.writeValueAsString(MatchEvent.of(m)))
                    .get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new Models.QueueUnavailable("interrupted while publishing match " + key, e);
        } catch (ExecutionException | TimeoutException | org.apache.kafka.common.KafkaException e) {
            throw new Models.QueueUnavailable("could not publish match " + key, e);
        }
    }
}
