package com.example.leaderboard.repository;

import com.example.leaderboard.entity.LeaderboardEntry;
import com.example.leaderboard.entity.LeaderboardEntryId;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

/**
 * The ranking queries from the DB tuning work, all served by
 * {@code entries_lb_score_idx (leaderboard_id, score DESC, player_id DESC)} or the primary key.
 * Order everywhere: score DESC, player_id DESC (the same order as the Redis ZSET).
 * Native SQL because the row-value comparison {@code (score, player_id) > (s, p)} is what turns
 * into a single index range.
 */
public interface LeaderboardEntryRepository extends JpaRepository<LeaderboardEntry, LeaderboardEntryId> {

    interface RankedRow {
        long getPlayerId();

        String getUsername();

        String getRegion();

        int getScore();
    }

    interface Stats extends RankedRow {
        int getWins();

        int getLosses();

        int getBestScore();
    }

    /** Score plus a version that grows with every applied match; used to load and update the Redis cache. */
    interface VersionedScore {
        long getPlayerId();

        int getScore();

        int getVersion();
    }

    /** Q1: top-N page (Index Scan of LIMIT + OFFSET rows). */
    @Query(nativeQuery = true, value = """
            SELECT e.player_id AS playerId, p.username AS username, p.region AS region, e.score AS score
            FROM leaderboard_entries e JOIN players p ON p.id = e.player_id
            WHERE e.leaderboard_id = :lb
            ORDER BY e.score DESC, e.player_id DESC
            LIMIT :limit OFFSET :offset""")
    List<RankedRow> top(int lb, int limit, long offset);

    /** Q2: one player's score and stats (primary key lookup). */
    @Query(nativeQuery = true, value = """
            SELECT e.player_id AS playerId, p.username AS username, p.region AS region, e.score AS score,
                   e.wins AS wins, e.losses AS losses, e.best_score AS bestScore
            FROM leaderboard_entries e JOIN players p ON p.id = e.player_id
            WHERE e.leaderboard_id = :lb AND e.player_id = :player""")
    Optional<Stats> stats(int lb, long player);

    /** Q3: players ranked above (score, player); rank = this + 1. Index-only scan, O(rank): Redis is the fast path. */
    @Query(nativeQuery = true, value = """
            SELECT count(*) FROM leaderboard_entries e
            WHERE e.leaderboard_id = :lb AND (e.score, e.player_id) > (:score, :player)""")
    long countAbove(int lb, int score, long player);

    /** Q4, upper half: the n entries directly above, nearest first. */
    @Query(nativeQuery = true, value = """
            SELECT e.player_id AS playerId, p.username AS username, p.region AS region, e.score AS score
            FROM leaderboard_entries e JOIN players p ON p.id = e.player_id
            WHERE e.leaderboard_id = :lb AND (e.score, e.player_id) > (:score, :player)
            ORDER BY e.score, e.player_id
            LIMIT :n""")
    List<RankedRow> above(int lb, int score, long player, int n);

    /** Q4, lower half: the n entries directly below, nearest first. */
    @Query(nativeQuery = true, value = """
            SELECT e.player_id AS playerId, p.username AS username, p.region AS region, e.score AS score
            FROM leaderboard_entries e JOIN players p ON p.id = e.player_id
            WHERE e.leaderboard_id = :lb AND (e.score, e.player_id) < (:score, :player)
            ORDER BY e.score DESC, e.player_id DESC
            LIMIT :n""")
    List<RankedRow> below(int lb, int score, long player, int n);

    /** Cache load: one keyset page in primary key order, so every page is a short PK range scan. */
    @Query(nativeQuery = true, value = """
            SELECT player_id AS playerId, score AS score, wins + losses AS version
            FROM leaderboard_entries
            WHERE leaderboard_id = :lb AND player_id > :afterPlayer
            ORDER BY player_id
            LIMIT :limit""")
    List<VersionedScore> cachePage(int lb, long afterPlayer, int limit);

    @Query(nativeQuery = true, value = """
            SELECT player_id AS playerId, score AS score, wins + losses AS version
            FROM leaderboard_entries
            WHERE leaderboard_id = :lb AND player_id IN (:players)""")
    List<VersionedScore> versionedScores(int lb, Collection<Long> players);
}
