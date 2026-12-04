package com.example.leaderboard.repository;

import com.example.leaderboard.entity.Player;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

/** findAllById (one IN query) hydrates usernames and regions for a ranked page (see ProfileCache). */
public interface PlayerRepository extends JpaRepository<Player, Long> {
    Optional<Player> findByUsername(String username);
}
