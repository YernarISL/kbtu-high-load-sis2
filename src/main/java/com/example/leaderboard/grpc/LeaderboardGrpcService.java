package com.example.leaderboard.grpc;

import com.example.leaderboard.core.TopCache;
import com.example.leaderboard.grpc.v2.*;
import com.example.leaderboard.resilience.ResilientLeaderboard;
import com.example.leaderboard.resilience.ResilientLeaderboard.Applied;
import com.example.leaderboard.resilience.ResilientLeaderboard.Queued;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import org.springframework.grpc.server.service.GrpcService;

import java.time.Instant;

@GrpcService
public class LeaderboardGrpcService extends LeaderboardServiceGrpc.LeaderboardServiceImplBase {
    private final ResilientLeaderboard leaderboard;
    private final TopCache topCache;
    private final TopBroadcaster broadcaster;

    public LeaderboardGrpcService(ResilientLeaderboard leaderboard, TopCache topCache, TopBroadcaster broadcaster) {
        this.leaderboard = leaderboard;
        this.topCache = topCache;
        this.broadcaster = broadcaster;
    }

    @Override
    public void submitMatch(SubmitMatchRequest r, StreamObserver<SubmitMatchResponse> out) {
        Deadlines.check();
        out.onNext(switch (leaderboard.submitMatch(Pb.match(r))) {
            case Applied a -> Pb.submitted(a.result());
            case Queued q -> SubmitMatchResponse.newBuilder().setQueued(true).build();
        });
        out.onCompleted();
    }

    @Override
    public void submitMatchAsync(SubmitMatchRequest r, StreamObserver<SubmitMatchAccepted> out) {
        Deadlines.check();
        var s = leaderboard.submitMatchAsync(Pb.match(r));
        out.onNext(SubmitMatchAccepted.newBuilder().setMatchId(s.matchId().toString())
                .setApplied(s instanceof Applied).build());
        out.onCompleted();
    }

    @Override
    public void getTop(GetTopRequest r, StreamObserver<GetTopResponse> out) {
        Deadlines.check();
        out.onNext(Pb.top(topCache.top(r.getLeaderboardId(), r.getLimit(), r.getOffset()).entries()));
        out.onCompleted();
    }

    @Override
    public void getNeighbors(GetNeighborsRequest r, StreamObserver<GetNeighborsResponse> out) {
        Deadlines.check();
        var b = GetNeighborsResponse.newBuilder();
        leaderboard.neighbors(r.getLeaderboardId(), r.getPlayerId(), r.getRadius()).value().forEach(e -> b.addEntries(Pb.entry(e)));
        out.onNext(b.build());
        out.onCompleted();
    }

    @Override
    public void getPlayerRank(GetPlayerRankRequest r, StreamObserver<PlayerRank> out) {
        Deadlines.check();
        out.onNext(Pb.playerRank(leaderboard.playerRank(r.getLeaderboardId(), r.getPlayerId()).value()));
        out.onCompleted();
    }

    @Override
    public void getMatchHistory(GetMatchHistoryRequest r, StreamObserver<GetMatchHistoryResponse> out) {
        Deadlines.check();
        var before = r.getBeforeMs() == 0 ? null : Instant.ofEpochMilli(r.getBeforeMs());
        out.onNext(Pb.history(leaderboard.history(r.getPlayerId(), r.getLimit(), before).value()));
        out.onCompleted();
    }

    @Override
    public void watchTop(WatchTopRequest r, StreamObserver<GetTopResponse> out) {
        broadcaster.register(r.getLeaderboardId(), r.getLimit(), (ServerCallStreamObserver<GetTopResponse>) out);
    }
}
