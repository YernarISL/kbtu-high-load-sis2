package com.example.leaderboard.kafka;

import com.example.leaderboard.core.Models;
import com.example.leaderboard.grpc.GrpcErrors;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.ExponentialBackOff;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

/**
 * Topics and consumer error handling for the async write path.
 * <ul>
 *   <li>Postgres unavailable (pool timeout, statement timeout, server down): retried with backoff without limit.
 *   The partition waits; nothing is skipped or lost, and the consumer catches up when the database is back.</li>
 *   <li>A match that can never be applied (unreadable record, unknown player, payload conflict, closed season):
 *   sent to the dead-letter topic at once, so it does not block the matches behind it.</li>
 *   <li>Anything else (a bug): a few retries, then the dead-letter topic.</li>
 * </ul>
 * Retention is short and size-capped: the topics are a hand-off queue, Postgres keeps the history.
 */
@Configuration
public class KafkaConfig {
    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);

    @Bean
    NewTopic matchTopic(@Value("${leaderboard.kafka.topic}") String topic,
                        @Value("${leaderboard.kafka.partitions:3}") int partitions) {
        return TopicBuilder.name(topic).partitions(partitions).replicas(1)
                .config("retention.ms", String.valueOf(24 * 3600_000L))
                .config("retention.bytes", String.valueOf(128L << 20))     // per partition
                .config("segment.bytes", String.valueOf(32 << 20))
                .build();
    }

    @Bean
    NewTopic deadLetterTopic(@Value("${leaderboard.kafka.dead-letter-topic}") String topic) {
        return TopicBuilder.name(topic).partitions(1).replicas(1)
                .config("retention.ms", String.valueOf(7 * 24 * 3600_000L))
                .config("retention.bytes", String.valueOf(64L << 20))
                .config("segment.bytes", String.valueOf(16 << 20))
                .build();
    }

    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template,
                                          @Value("${leaderboard.kafka.dead-letter-topic}") String dlt) {
        var recoverer = new DeadLetterPublishingRecoverer(template, (rec, ex) -> {
            log.error("match {} moved to {}: {}", rec.key(), dlt, rootMessage(ex));
            return new TopicPartition(dlt, -1);                  // -1: the producer picks the partition
        });
        var handler = new DefaultErrorHandler(recoverer, unlimited());
        handler.setBackOffFunction(KafkaConfig::backOff);
        handler.addNotRetryableExceptions(MatchConsumer.BadEvent.class, IllegalArgumentException.class,
                DataIntegrityViolationException.class, Models.IdempotencyConflict.class,
                Models.LeaderboardClosed.class, Models.NotFound.class);
        return handler;
    }

    static BackOff backOff(ConsumerRecord<?, ?> rec, Exception e) {
        if (isTransient(e)) return unlimited();
        var b = new ExponentialBackOffWithMaxRetries(3);
        b.setInitialInterval(200);
        b.setMultiplier(2);
        return b;
    }

    private static ExponentialBackOff unlimited() {
        var b = new ExponentialBackOff(500, 2);
        b.setMaxInterval(10_000);
        return b;
    }

    static boolean isTransient(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause() == t ? null : t.getCause())
            if (GrpcErrors.isTransient(t)) return true;
        return false;
    }

    private static String rootMessage(Throwable e) {
        Throwable t = e;
        while (t.getCause() != null && t.getCause() != t) t = t.getCause();
        return t.getClass().getSimpleName() + ": " + t.getMessage();
    }
}
