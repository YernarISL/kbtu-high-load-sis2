package com.example.leaderboard.config;

import com.example.leaderboard.core.TopCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cache.Cache;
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

/** Spring Cache on Redis: the "top" cache with a TTL. A Redis failure is logged and the method runs uncached. */
@Configuration
@EnableCaching
public class CacheConfig implements CachingConfigurer {
    private static final Logger log = LoggerFactory.getLogger(CacheConfig.class);

    @Bean
    public RedisCacheManager cacheManager(RedisConnectionFactory cf,
                                          @Value("${leaderboard.cache.top-ttl:5s}") Duration topTtl) {
        var top = RedisCacheConfiguration.defaultCacheConfig()
                .entryTtl(topTtl)
                .disableCachingNullValues()
                .serializeValuesWith(SerializationPair.fromSerializer(new JacksonJsonRedisSerializer<>(TopCache.TopPage.class)));
        return RedisCacheManager.builder(cf).withCacheConfiguration(TopCache.NAME, top)
                .disableCreateOnMissingCache().build();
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
