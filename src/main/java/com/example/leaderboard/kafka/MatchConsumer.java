package com.example.leaderboard.kafka;

import com.example.leaderboard.core.LeaderboardCore;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Async write path, consumer side: applies each match with the same code as the synchronous API, i.e. one Postgres
 * transaction (match_results + leaderboard_entries) and then the Redis ranking cache. Kafka delivers at least once;
 * {@link LeaderboardCore#submitMatch} is idempotent by match id, so a redelivered record is a replay, not a second
 * score change. Failures are handled by {@link KafkaConfig#kafkaErrorHandler}.
 */
@Component
public class MatchConsumer {
    private static final Logger log = LoggerFactory.getLogger(MatchConsumer.class);

    /** The record is not a valid {@link MatchEvent}; retrying cannot help. */
    static class BadEvent extends RuntimeException {
        BadEvent(String m, Throwable cause) {
            super(m, cause);
        }
    }

    private final LeaderboardCore core;
    private final JsonMapper json;

    public MatchConsumer(LeaderboardCore core, JsonMapper json) {
        this.core = core;
        this.json = json;
    }

    @KafkaListener(id = "match-consumer", idIsGroup = false, topics = "${leaderboard.kafka.topic}")  // group: spring.kafka.consumer.group-id
    void onMatch(ConsumerRecord<String, String> rec) {
        MatchEvent e;
        try {
            e = json.readValue(rec.value(), MatchEvent.class);
            if (e == null) throw new IllegalArgumentException("empty record");
        } catch (JacksonException | IllegalArgumentException ex) {
            throw new BadEvent("unreadable match event at " + rec.topic() + "-" + rec.partition() + "@" + rec.offset(), ex);
        }
        var res = core.submitMatch(e.toSubmission());
        log.debug("match {} applied from {}-{}@{} (replayed={})", e.matchId(), rec.topic(), rec.partition(),
                rec.offset(), res.replayed());
    }
}
