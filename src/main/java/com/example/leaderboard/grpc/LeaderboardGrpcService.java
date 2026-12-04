package com.example.leaderboard.grpc;

import com.example.leaderboard.core.LeaderboardCore;
import com.example.leaderboard.core.TopCache;
import com.example.leaderboard.grpc.v2.*;
import com.example.leaderboard.kafka.MatchPublisher;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import org.springframework.grpc.server.service.GrpcService;

import java.time.Instant;

@GrpcService
public class LeaderboardGrpcService extends LeaderboardServiceGrpc.LeaderboardServiceImplBase {
    private final LeaderboardCore core;
    private final TopCache topCache;
    private final TopBroadcaster broadcaster;
    private final MatchPublisher publisher;

    public LeaderboardGrpcService(LeaderboardCore core, TopCache topCache, TopBroadcaster broadcaster,
                                  MatchPublisher publisher) {
        this.core = core;
        this.topCache = topCache;
        this.broadcaster = broadcaster;
        this.publisher = publisher;
    }

    @Override
    public void submitMatch(SubmitMatchRequest r, StreamObserver<SubmitMatchResponse> out) {
        Deadlines.check();
        out.onNext(Pb.submitted(core.submitMatch(Pb.match(r))));
        out.onCompleted();
    }

    @Override
    public void submitMatchAsync(SubmitMatchRequest r, StreamObserver<SubmitMatchAccepted> out) {
        Deadlines.check();
        var m = Pb.match(r);
        publisher.publish(m);
        out.onNext(SubmitMatchAccepted.newBuilder().setMatchId(m.matchId().toString()).build());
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
        core.neighbors(r.getLeaderboardId(), r.getPlayerId(), r.getRadius()).forEach(e -> b.addEntries(Pb.entry(e)));
        out.onNext(b.build());
        out.onCompleted();
    }

    @Override
    public void getPlayerRank(GetPlayerRankRequest r, StreamObserver<PlayerRank> out) {
        Deadlines.check();
        out.onNext(Pb.playerRank(core.playerRank(r.getLeaderboardId(), r.getPlayerId())));
        out.onCompleted();
    }

    @Override
    public void getMatchHistory(GetMatchHistoryRequest r, StreamObserver<GetMatchHistoryResponse> out) {
        Deadlines.check();
        var before = r.getBeforeMs() == 0 ? null : Instant.ofEpochMilli(r.getBeforeMs());
        out.onNext(Pb.history(core.history(r.getPlayerId(), r.getLimit(), before)));
        out.onCompleted();
    }

    @Override
    public void watchTop(WatchTopRequest r, StreamObserver<GetTopResponse> out) {
        broadcaster.register(r.getLeaderboardId(), r.getLimit(), (ServerCallStreamObserver<GetTopResponse>) out);
    }
}
