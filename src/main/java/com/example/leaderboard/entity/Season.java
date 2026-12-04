package com.example.leaderboard.entity;

import jakarta.persistence.*;

import java.time.Instant;

/** At most one season is active (partial unique index seasons_one_active). */
@Entity
@Table(name = "seasons")
public class Season {
    @Id
    private Short id;

    @Column(name = "starts_at", nullable = false)
    private Instant startsAt;

    @Column(name = "ends_at", nullable = false)
    private Instant endsAt;

    @Column(name = "is_active", nullable = false)
    private boolean active;

    protected Season() {
    }

    public Season(short id, Instant startsAt, Instant endsAt, boolean active) {
        this.id = id;
        this.startsAt = startsAt;
        this.endsAt = endsAt;
        this.active = active;
    }

    public Short getId() {
        return id;
    }

    public Instant getStartsAt() {
        return startsAt;
    }

    public Instant getEndsAt() {
        return endsAt;
    }

    public boolean isActive() {
        return active;
    }
}
