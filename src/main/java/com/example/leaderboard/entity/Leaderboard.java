package com.example.leaderboard.entity;

import jakarta.persistence.*;

/** One board per (season, game mode). Accepts matches only while its season is active. */
@Entity
@Table(name = "leaderboards")
public class Leaderboard {
    @Id
    private Integer id;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "season_id", nullable = false)
    private Season season;

    @Column(name = "game_mode", nullable = false)
    private String gameMode;

    protected Leaderboard() {
    }

    public Leaderboard(int id, Season season, String gameMode) {
        this.id = id;
        this.season = season;
        this.gameMode = gameMode;
    }

    public Integer getId() {
        return id;
    }

    public Season getSeason() {
        return season;
    }

    public String getGameMode() {
        return gameMode;
    }
}
