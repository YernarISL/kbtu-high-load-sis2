package com.example.leaderboard.resilience;

import io.github.resilience4j.common.circuitbreaker.configuration.CircuitBreakerConfigCustomizer;
import io.github.resilience4j.common.retry.configuration.RetryConfigCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Failure predicates of the Resilience4j instances (the numbers are in application.properties). Predicates are code,
 * not class names in properties, so they can share {@link Failures}.
 */
@Configuration
public class ResilienceConfig {
    public static final String DB_READ = "db-read", DB_WRITE = "db-write", DB = "db", KAFKA = "kafka", REDIS = "redis";

    @Bean
    CircuitBreakerConfigCustomizer dbReadBreaker() {
        return CircuitBreakerConfigCustomizer.of(DB_READ, b -> b.recordException(ResilienceConfig::dbFailure));
    }

    @Bean
    CircuitBreakerConfigCustomizer dbWriteBreaker() {
        return CircuitBreakerConfigCustomizer.of(DB_WRITE, b -> b.recordException(ResilienceConfig::dbFailure));
    }

    @Bean
    CircuitBreakerConfigCustomizer kafkaBreaker() {
        return CircuitBreakerConfigCustomizer.of(KAFKA, b -> b.recordException(Failures::isKafkaFailure));
    }

    @Bean
    CircuitBreakerConfigCustomizer redisBreaker() {
        return CircuitBreakerConfigCustomizer.of(REDIS, b -> b.recordException(Failures::isRedisFailure));
    }

    // RetryConfigCustomizer hands over a raw RetryConfig.Builder, hence the casts
    @Bean
    RetryConfigCustomizer dbRetry() {
        return RetryConfigCustomizer.of(DB, b -> b.retryOnException(e -> Failures.isDbRetryable((Throwable) e)));
    }

    @Bean
    RetryConfigCustomizer kafkaRetry() {
        return RetryConfigCustomizer.of(KAFKA, b -> b.retryOnException(e -> Failures.isKafkaRetryable((Throwable) e)));
    }

    private static boolean dbFailure(Throwable e) {
        return Failures.isDbFailure(e) || e instanceof Resilience.DependencyTimeout;
    }
}
