package com.example.leaderboard.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;

import java.io.Serializable;

@Embeddable
public record LeaderboardEntryId(
        @Column(name = "leaderboard_id") int leaderboardId,
        @Column(name = "player_id") long playerId) implements Serializable {
}
