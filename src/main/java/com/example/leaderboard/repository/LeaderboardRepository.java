package com.example.leaderboard.repository;

import com.example.leaderboard.entity.Leaderboard;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.util.List;
import java.util.Optional;

public interface LeaderboardRepository extends JpaRepository<Leaderboard, Integer> {
    interface Status {
        int getId();

        boolean getActive();
    }

    @Query("select l.id as id, s.active as active from Leaderboard l join l.season s")
    List<Status> findAllStatuses();

    @Query("select l.id as id, s.active as active from Leaderboard l join l.season s where l.id = :id")
    Optional<Status> findStatus(int id);
}
