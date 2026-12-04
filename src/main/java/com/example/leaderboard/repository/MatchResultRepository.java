package com.example.leaderboard.repository;

import com.example.leaderboard.entity.MatchResult;
import com.example.leaderboard.entity.MatchResultId;
import org.springframework.data.domain.Limit;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface MatchResultRepository extends JpaRepository<MatchResult, MatchResultId> {

    /** Q5: newest first; Merge Append over the per-partition (player_id, finished_at DESC) indexes. */
    @Query("select m from MatchResult m where m.id.playerId = :player and m.id.finishedAt < :before " +
            "order by m.id.finishedAt desc")
    List<MatchResult> history(long player, Instant before, Limit limit);

    /** All rows of one match, whatever its finished_at (probes the PK index of every partition). */
    List<MatchResult> findByIdMatchId(UUID matchId);
}
