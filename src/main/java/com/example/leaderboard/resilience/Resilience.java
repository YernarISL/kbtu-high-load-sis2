package com.example.leaderboard.resilience;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryRegistry;
import io.github.resilience4j.timelimiter.TimeLimiter;
import io.github.resilience4j.timelimiter.TimeLimiterRegistry;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.stereotype.Component;

import java.util.concurrent.*;
import java.util.function.Supplier;

/**
 * Composes Resilience4j around a call, in the order the Resilience4j Spring aspects use:
 * {@code Retry( CircuitBreaker( TimeLimiter( call ) ) )}.
 * <ul>
 *   <li>TimeLimiter: the caller gets an answer after the limit even if the dependency hangs (a frozen Postgres
 *   would otherwise hold the thread until the 30 s socket timeout). The call runs on a worker thread, so a
 *   timed-out call does not block a request thread; it ends by itself at statement_timeout / socketTimeout.</li>
 *   <li>CircuitBreaker: counts each attempt; when open, calls fail at once with CallNotPermittedException.</li>
 *   <li>Retry: retries what its predicate allows (fast transient failures), never an open circuit.</li>
 * </ul>
 * Instances are configured in application.properties ({@code resilience4j.*}); the failure predicates are in
 * {@link ResilienceConfig}. Fallbacks are up to the caller ({@link ResilientLeaderboard}).
 */
@Component
public class Resilience implements DisposableBean {
    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(Resilience.class);

    private final CircuitBreakerRegistry breakers;
    private final RetryRegistry retries;
    private final TimeLimiterRegistry limiters;
    /**
     * Platform threads, not virtual ones: calls nest (a read loads the leaderboard status through this class while
     * inside Caffeine's {@code LoadingCache.get}, i.e. inside a {@code synchronized} block). On JDK 21 a virtual
     * thread blocked there pins its carrier; with a 1-CPU container there is one carrier, the inner call never
     * runs and every database call hangs. A worker pool grows on demand (no queue) up to a bound that is
     * larger than all request threads together, so nested calls always find a thread; past it the call is
     * rejected (overload, 503).
     */
    private final ThreadPoolExecutor workers = new ThreadPoolExecutor(0, 512, 30, TimeUnit.SECONDS,
            new SynchronousQueue<>(), r -> {
        var t = new Thread(r, "resilience-worker");
        t.setDaemon(true);
        return t;
    });
    private final ScheduledExecutorService timers = Executors.newScheduledThreadPool(2, r -> {
        var t = new Thread(r, "resilience-timer");
        t.setDaemon(true);
        return t;
    });

    public Resilience(CircuitBreakerRegistry breakers, RetryRegistry retries, TimeLimiterRegistry limiters) {
        this.breakers = breakers;
        this.retries = retries;
        this.limiters = limiters;
        breakers.getAllCircuitBreakers().forEach(Resilience::logTransitions);
        breakers.getEventPublisher().onEntryAdded(e -> logTransitions(e.getAddedEntry()));
    }

    private static void logTransitions(CircuitBreaker cb) {
        cb.getEventPublisher().onStateTransition(e ->
                log.warn("circuit breaker {}: {}", e.getCircuitBreakerName(), e.getStateTransition()));
    }

    public CircuitBreaker breaker(String name) {
        return breakers.circuitBreaker(name);
    }

    /** A blocking call (JDBC), run on a worker thread so the TimeLimiter can give up on it. */
    public <T> T call(String breaker, String retry, String limiter, Supplier<T> fn) {
        return callAsync(breaker, retry, limiter, () -> CompletableFuture.supplyAsync(fn, workers));
    }

    /** A call that is already asynchronous (KafkaTemplate.send). */
    public <T> T callAsync(String breaker, String retry, String limiter, Supplier<? extends CompletionStage<T>> fn) {
        TimeLimiter tl = limiters.timeLimiter(limiter);
        CircuitBreaker cb = breakers.circuitBreaker(breaker);
        Retry r = retries.retry(retry);
        Supplier<CompletionStage<T>> limited = tl.decorateCompletionStage(timers, () -> safely(fn));
        Supplier<CompletionStage<T>> broken = CircuitBreaker.decorateCompletionStage(cb, limited);
        Supplier<CompletionStage<T>> retried = Retry.decorateCompletionStage(r, timers, broken);
        try {
            return retried.get().toCompletableFuture().join();
        } catch (CompletionException | CancellationException e) {
            Throwable t = Failures.unwrap(e);
            if (t instanceof RuntimeException re) throw re;
            if (t instanceof Error err) throw err;
            throw new DependencyTimeout(breaker, t);              // TimeoutException is checked
        }
    }

    /** A supplier that throws instead of returning a failed stage is turned into a failed stage. */
    private static <T> CompletionStage<T> safely(Supplier<? extends CompletionStage<T>> fn) {
        try {
            return fn.get();
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /** The TimeLimiter gave up on the call. */
    public static class DependencyTimeout extends RuntimeException {
        public DependencyTimeout(String dependency, Throwable cause) {
            super(dependency + " did not answer in time", cause);
        }
    }

    @Override
    public void destroy() {
        workers.shutdownNow();
        timers.shutdownNow();
    }
}
