package com.example.leaderboard.config;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cache.Cache;

import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * A Spring {@link Cache} whose Redis operations go through the {@code redis} circuit breaker. Fallback: a failed or
 * skipped lookup is a miss (the method runs), a failed or skipped put is dropped. Only the Redis operations are
 * guarded, not the value loader, so a Postgres failure while computing a value never counts against Redis.
 */
final class CircuitBreakerCache implements Cache {
    private static final Logger log = LoggerFactory.getLogger(CircuitBreakerCache.class);

    private final Cache delegate;
    private final CircuitBreaker breaker;
    private final ConcurrentHashMap<Object, Object> loading = new ConcurrentHashMap<>();

    CircuitBreakerCache(Cache delegate, CircuitBreaker breaker) {
        this.delegate = delegate;
        this.breaker = breaker;
    }

    @Override
    public String getName() {
        return delegate.getName();
    }

    @Override
    public Object getNativeCache() {
        return delegate.getNativeCache();
    }

    @Override
    public ValueWrapper get(Object key) {
        return guard("get " + key, () -> delegate.get(key));
    }

    @Override
    public <T> T get(Object key, Class<T> type) {
        return guard("get " + key, () -> delegate.get(key, type));
    }

    /** sync = true: concurrent misses for one key on this instance compute the value once. */
    @Override
    @SuppressWarnings("unchecked")
    public <T> T get(Object key, Callable<T> loader) {
        ValueWrapper hit = get(key);
        if (hit != null) return (T) hit.get();
        Object lock = loading.computeIfAbsent(key, k -> new Object());
        try {
            synchronized (lock) {
                hit = get(key);
                if (hit != null) return (T) hit.get();
                T v;
                try {
                    v = loader.call();
                } catch (Exception e) {
                    throw new ValueRetrievalException(key, loader, e);
                }
                if (v != null) put(key, v);
                return v;
            }
        } finally {
            loading.remove(key, lock);
        }
    }

    @Override
    public void put(Object key, Object value) {
        guard("put " + key, () -> {
            delegate.put(key, value);
            return null;
        });
    }

    @Override
    public void evict(Object key) {
        guard("evict " + key, () -> {
            delegate.evict(key);
            return null;
        });
    }

    @Override
    public void clear() {
        guard("clear", () -> {
            delegate.clear();
            return null;
        });
    }

    private <T> T guard(String op, Supplier<T> fn) {
        try {
            return breaker.executeSupplier(fn);
        } catch (CallNotPermittedException e) {
            return null;
        } catch (RuntimeException e) {
            log.warn("cache {} {} failed, continuing without cache: {}", getName(), op, e.getMessage());
            return null;
        }
    }
}
