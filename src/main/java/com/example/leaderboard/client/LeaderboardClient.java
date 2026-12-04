package com.example.leaderboard.client;

import com.example.leaderboard.grpc.v2.*;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** gRPC client with per-call deadlines and channel-level retries. */
public final class LeaderboardClient implements AutoCloseable {
    public static final long WRITE_MS = 2000, READ_MS = 1000;   // total budget, retries included
    private final ManagedChannel channel;
    private final LeaderboardServiceGrpc.LeaderboardServiceBlockingStub stub;

    public LeaderboardClient(String target) {
        this(target, true);
    }

    public LeaderboardClient(String target, boolean retries) {
        var b = ManagedChannelBuilder.forTarget(target).usePlaintext().keepAliveTime(30, TimeUnit.SECONDS);
        if (retries) b.defaultServiceConfig(RetryConfig.serviceConfig()).enableRetry();
        else b.disableRetry();
        this.channel = b.build();
        this.stub = LeaderboardServiceGrpc.newBlockingStub(channel);
    }

    /** A finished 1v1 match with a fresh match id: the winner gains {@code delta}, the loser loses it. */
    public static SubmitMatchRequest oneVsOne(int lb, long winner, long loser, int delta) {
        return SubmitMatchRequest.newBuilder().setLeaderboardId(lb).setMatchId(UUID.randomUUID().toString())
                .setFinishedAtMs(System.currentTimeMillis()).setDurationMs(600_000)
                .addResults(PlayerResult.newBuilder().setPlayerId(winner).setScoreDelta(delta).setIsWin(true).setPlacement(1))
                .addResults(PlayerResult.newBuilder().setPlayerId(loser).setScoreDelta(-delta).setIsWin(false).setPlacement(2))
                .build();
    }

    /** One logical write = one match id, however many attempts it takes: always resend the same request. */
    public SubmitMatchResponse submitMatch(SubmitMatchRequest req) {
        try {
            return stub.withDeadlineAfter(WRITE_MS, TimeUnit.MILLISECONDS).submitMatch(req);
        } catch (StatusRuntimeException e) {
            // The channel never retries DEADLINE_EXCEEDED (the budget is spent) and the outcome is unknown.
            // The match id makes one more attempt safe.
            if (e.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED)
                return stub.withDeadlineAfter(WRITE_MS, TimeUnit.MILLISECONDS).submitMatch(req);
            throw e;
        }
    }

    public GetTopResponse top(int lb, int limit) {
        return stub.withDeadlineAfter(READ_MS, TimeUnit.MILLISECONDS)
                .getTop(GetTopRequest.newBuilder().setLeaderboardId(lb).setLimit(limit).build());
    }

    public GetNeighborsResponse neighbors(int lb, long player, int radius) {
        return stub.withDeadlineAfter(READ_MS, TimeUnit.MILLISECONDS).getNeighbors(
                GetNeighborsRequest.newBuilder().setLeaderboardId(lb).setPlayerId(player).setRadius(radius).build());
    }

    public PlayerRank playerRank(int lb, long player) {
        return stub.withDeadlineAfter(READ_MS, TimeUnit.MILLISECONDS).getPlayerRank(
                GetPlayerRankRequest.newBuilder().setLeaderboardId(lb).setPlayerId(player).build());
    }

    public GetMatchHistoryResponse history(long player, int limit) {
        return stub.withDeadlineAfter(READ_MS, TimeUnit.MILLISECONDS).getMatchHistory(
                GetMatchHistoryRequest.newBuilder().setPlayerId(player).setLimit(limit).build());
    }

    @Override
    public void close() {
        channel.shutdown();
    }
}
