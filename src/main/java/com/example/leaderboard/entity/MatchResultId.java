package com.example.leaderboard.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;

import java.io.Serializable;
import java.time.Instant;
import java.util.UUID;

/** finished_at is part of the key because match_results is partitioned by it. */
@Embeddable
public record MatchResultId(
        @Column(name = "match_id") UUID matchId,
        @Column(name = "player_id") long playerId,
        @Column(name = "finished_at") Instant finishedAt) implements Serializable {
}
