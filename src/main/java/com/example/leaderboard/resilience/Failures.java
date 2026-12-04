package com.example.leaderboard.resilience;

import com.example.leaderboard.core.Models;
import com.example.leaderboard.grpc.GrpcErrors;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.QueryTimeoutException;

import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;

/**
 * Which failures count against a dependency. Only infrastructure failures open a circuit breaker, are retried or
 * trigger a fallback; client mistakes (bad payload, unknown ids, conflicts, closed season) are answered as they are.
 */
public final class Failures {
    private Failures() {
    }

    public static Throwable unwrap(Throwable e) {
        while ((e instanceof CompletionException || e instanceof ExecutionException) && e.getCause() != null)
            e = e.getCause();
        return e;
    }

    private static boolean anyCause(Throwable e, java.util.function.Predicate<Throwable> p) {
        for (Throwable t = unwrap(e); t != null; t = t.getCause() == t ? null : t.getCause())
            if (p.test(t)) return true;
        return false;
    }

    /** Postgres did not answer in time or could not be reached: recorded by the db-* circuit breakers. */
    public static boolean isDbFailure(Throwable e) {
        var t = unwrap(e);
        return t instanceof TimeoutException || t instanceof RejectedExecutionException   // worker pool full
                || anyCause(t, GrpcErrors::isTransient);
    }

    /**
     * Worth one more attempt: a fast failure (no pooled connection, connection refused, deadlock). Not a timeout:
     * that attempt already used the time budget, and a retry would only double the wait.
     */
    public static boolean isDbRetryable(Throwable e) {
        var t = unwrap(e);
        return isDbFailure(t) && !(t instanceof TimeoutException) && !anyCause(t, c -> c instanceof QueryTimeoutException);
    }

    /** Kafka did not acknowledge the record. */
    public static boolean isKafkaFailure(Throwable e) {
        var t = unwrap(e);
        return t instanceof TimeoutException || t instanceof Models.QueueUnavailable
                || anyCause(t, c -> c instanceof org.apache.kafka.common.KafkaException);
    }

    /** A retriable broker error (leader change, network blip), but not a timeout: the producer already waited. */
    public static boolean isKafkaRetryable(Throwable e) {
        return anyCause(e, c -> c instanceof org.apache.kafka.common.errors.RetriableException)
                && !anyCause(e, c -> c instanceof org.apache.kafka.common.errors.TimeoutException
                || c instanceof TimeoutException);
    }

    /** Redis command failed or timed out (Spring Data Redis translates Lettuce errors to DataAccessException). */
    public static boolean isRedisFailure(Throwable e) {
        return anyCause(e, c -> c instanceof DataAccessException || c instanceof io.lettuce.core.RedisException);
    }

    /** The breaker is open (fast failure without calling the dependency). */
    public static boolean isOpenCircuit(Throwable e) {
        return unwrap(e) instanceof CallNotPermittedException;
    }
}
