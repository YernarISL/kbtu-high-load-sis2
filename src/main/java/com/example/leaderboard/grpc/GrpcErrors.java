package com.example.leaderboard.grpc;

import com.example.leaderboard.core.Models;
import com.example.leaderboard.resilience.Resilience;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.StatusRuntimeException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.grpc.server.exception.GrpcExceptionHandler;
import org.springframework.stereotype.Component;
import org.springframework.transaction.CannotCreateTransactionException;

/**
 * Maps domain and infrastructure exceptions to gRPC status codes.
 * Only UNAVAILABLE is retried by the client, so transient dependency failures map to it
 * and client mistakes never do.
 */
@Component
public class GrpcErrors implements GrpcExceptionHandler {

    @Override
    public StatusException handleException(Throwable e) {
        return status(e).asException();
    }

    static Status status(Throwable e) {
        if (e instanceof StatusRuntimeException sre) return sre.getStatus();
        if (e instanceof StatusException se) return se.getStatus();
        if (e instanceof IllegalArgumentException) return Status.INVALID_ARGUMENT.withDescription(e.getMessage());
        if (e instanceof DataIntegrityViolationException)
            return Status.INVALID_ARGUMENT.withDescription("unknown player");
        if (e instanceof Models.NotFound) return Status.NOT_FOUND.withDescription(e.getMessage());
        if (e instanceof Models.IdempotencyConflict) return Status.ALREADY_EXISTS.withDescription(e.getMessage());
        if (e instanceof Models.LeaderboardClosed) return Status.FAILED_PRECONDITION.withDescription(e.getMessage());
        if (e instanceof Models.QueueUnavailable)
            return Status.UNAVAILABLE.withDescription("queue unavailable, retry with the same match_id");
        if (isTransient(e) || e instanceof CallNotPermittedException || e instanceof Resilience.DependencyTimeout
                || e instanceof java.util.concurrent.RejectedExecutionException)
            return Status.UNAVAILABLE.withDescription("dependency unavailable");
        return Status.INTERNAL.withDescription("internal error");
    }

    /**
     * Pool exhausted, statement timeout, Postgres down: safe to retry. (Redis failures never reach the caller:
     * Redis is a cache and reads fall back to Postgres.) A pool timeout while opening the
     * transaction surfaces as CannotCreateTransactionException, which is not a DataAccessException.
     */
    public static boolean isTransient(Throwable e) {
        return e instanceof TransientDataAccessException || e instanceof DataAccessResourceFailureException
                || e instanceof CannotCreateTransactionException;
    }
}
