package com.example.leaderboard.config;

import com.example.leaderboard.core.TopCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import com.example.leaderboard.resilience.ResilienceConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.cache.annotation.CachingConfigurer;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.cache.interceptor.CacheErrorHandler;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.cache.RedisCacheConfiguration;
import org.springframework.data.redis.cache.RedisCacheManager;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.serializer.JacksonJsonRedisSerializer;
import org.springframework.data.redis.serializer.RedisSerializationContext.SerializationPair;

import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Spring Cache on Redis: the "top" cache with a TTL. Redis operations go through the {@code redis} circuit breaker;
 * a failure or an open breaker is a miss and the method runs uncached.
 * Spring Data Redis 4 stores entries asynchronously (the default writer has immediate writes off): the response
 * does not wait for the SET, and a request right after a miss may still miss.
 */
@Configuration
@EnableCaching
public class CacheConfig implements CachingConfigurer {
    private static final Logger log = LoggerFactory.getLogger(CacheConfig.class);

    /** Redis caches wrapped in the {@code redis} circuit breaker ({@link CircuitBreakerCache}). */
    @Bean
    public CacheManager cacheManager(RedisConnectionFactory cf, CircuitBreakerRegistry breakers,
                                     @Value("${leaderboard.cache.top-ttl:5s}") Duration topTtl) {
        var top = RedisCacheConfiguration.defaultCacheConfig()
                .entryTtl(topTtl)
                .disableCachingNullValues()
                .serializeValuesWith(SerializationPair.fromSerializer(new JacksonJsonRedisSerializer<>(TopCache.TopPage.class)));
        RedisCacheManager redis = RedisCacheManager.builder(cf).withCacheConfiguration(TopCache.NAME, top)
                .disableCreateOnMissingCache().build();
        redis.afterPropertiesSet();                          // not a bean of its own: initialize its caches here
        var breaker = breakers.circuitBreaker(ResilienceConfig.REDIS);
        var wrapped = new ConcurrentHashMap<String, Cache>();
        return new CacheManager() {
            @Override
            public Cache getCache(String name) {
                Cache c = redis.getCache(name);
                return c == null ? null : wrapped.computeIfAbsent(name, n -> new CircuitBreakerCache(c, breaker));
            }

            @Override
            public Collection<String> getCacheNames() {
                return redis.getCacheNames();
            }
        };
    }

    @Override
    public CacheErrorHandler errorHandler() {
        return new CacheErrorHandler() {
            public void handleCacheGetError(RuntimeException e, Cache c, Object key) {
                log.warn("cache {} get {} failed, computing without cache: {}", c.getName(), key, e.getMessage());
            }

            public void handleCachePutError(RuntimeException e, Cache c, Object key, Object value) {
                log.warn("cache {} put {} failed: {}", c.getName(), key, e.getMessage());
            }

            public void handleCacheEvictError(RuntimeException e, Cache c, Object key) {
                log.warn("cache {} evict {} failed: {}", c.getName(), key, e.getMessage());
            }

            public void handleCacheClearError(RuntimeException e, Cache c) {
                log.warn("cache {} clear failed: {}", c.getName(), e.getMessage());
            }
        };
    }
}
