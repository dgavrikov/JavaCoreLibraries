package io.github.dgavrikov.core.redis.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.dgavrikov.core.cache.CacheManager;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.slf4j.Logger;
import org.springframework.data.redis.core.RedisTemplate;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Base Redis-backed implementation of {@link CacheManager} with fail-open resilience
 * and per-category TTL configuration.
 *
 * <p>Any Redis connectivity or deserialization error is logged without propagating exceptions
 * to the caller, gracefully degrading to direct {@link Supplier} execution.</p>
 *
 * @param <E> the enum type defining logical cache categories.
 */
public abstract class AbstractRedisCacheManager<E extends Enum<E>> implements CacheManager<E> {
    private static final long DEFAULT_TTL_SECONDS = 60L;

    private final Logger log;
    private final RedisTemplate<String, Object> redisTemplate;
    private final Map<E, Long> timeToLiveProperties;
    private final ObjectMapper redisObjectMapper;
    private final ConcurrentHashMap<String, RefCountedLock> keyLocks = new ConcurrentHashMap<>();

    /**
     * Constructs a new Redis cache manager instance.
     *
     * @param log                  the SLF4J {@link Logger} instance of the concrete subclass.
     * @param redisTemplate        the configured Spring {@link RedisTemplate} for Redis key-value operations.
     * @param timeToLiveProperties mapping of cache categories to their TTL values in seconds.
     * @param redisObjectMapper    the Jackson {@link ObjectMapper} used to convert deserialized structures into target types.
     */
    protected AbstractRedisCacheManager(@NotNull Logger log,
                                        @NotNull RedisTemplate<String, Object> redisTemplate,
                                        @NotNull Map<E, Long> timeToLiveProperties,
                                        @NotNull ObjectMapper redisObjectMapper) {
        this.log = log;
        this.redisTemplate = redisTemplate;
        this.timeToLiveProperties = timeToLiveProperties;
        this.redisObjectMapper = redisObjectMapper;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Nullable
    public <T> T getOrCompute(@NotNull String key,
                              @NotNull E cacheType,
                              @NotNull Class<T> targetClass,
                              @NotNull Supplier<T> supplier,
                              @Nullable Predicate<T> validator) {
        return getOrComputeInternal(
                key,
                cacheType,
                raw -> convertFromRaw(raw, targetClass),
                supplier,
                validator
        );
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Nullable
    public <T> T getOrCompute(@NotNull String key,
                              @NotNull E cacheType,
                              @NotNull TypeReference<T> typeReference,
                              @NotNull Supplier<T> supplier,
                              @Nullable Predicate<T> validator) {
        return getOrComputeInternal(
                key,
                cacheType,
                raw -> convertFromRaw(raw, typeReference),
                supplier,
                validator
        );
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void evict(@NotNull String key, @NotNull E cacheType) {
        deleteKey(generateKey(cacheType, key));
    }

    @Nullable
    private <T> T getOrComputeInternal(
            @NotNull String key,
            @NotNull E cacheType,
            @NotNull Function<Object, T> converter,
            @NotNull Supplier<T> supplier,
            @Nullable Predicate<T> validator
    ) {
        String fullKey = generateKey(cacheType, key);

        T cached = tryReadFromRedis(fullKey, converter, validator);
        if (cached != null) {
            return cached;
        }

        return executeWithKeyLock(fullKey, () -> {
            T doubleChecked = tryReadFromRedis(fullKey, converter, validator);
            if (doubleChecked != null) {
                return doubleChecked;
            }

            T computedValue = supplier.get();
            if (isValid(computedValue, validator)) {
                try {
                    redisTemplate.opsForValue().set(fullKey, computedValue, resolveTtlSeconds(cacheType), TimeUnit.SECONDS);
                } catch (Exception e) {
                    log.error("Failed to write cache entry for key [{}]: {}", fullKey, e.getMessage(), e);
                }
            }
            return computedValue;
        });
    }

    @Nullable
    private <T> T tryReadFromRedis(@NotNull String fullKey,
                                   @NotNull Function<Object, T> converter,
                                   @Nullable Predicate<T> validator) {
        try {
            Object rawCachedValue = redisTemplate.opsForValue().get(fullKey);
            if (rawCachedValue != null) {
                T cachedObject = converter.apply(rawCachedValue);
                if (isValid(cachedObject, validator)) {
                    return cachedObject;
                }
            }
        } catch (Exception e) {
            log.warn("Failed to read or deserialize cache entry for key [{}]: {}", fullKey, e.getMessage(), e);
            deleteKey(fullKey);
        }
        return null;
    }

    private <T> T executeWithKeyLock(@NotNull String fullKey, @NotNull Supplier<T> action) {
        RefCountedLock entry = keyLocks.compute(fullKey, (k, existing) -> {
            RefCountedLock node = (existing != null) ? existing : new RefCountedLock();
            node.waiters++;
            return node;
        });

        entry.lock.lock();
        try {
            return action.get();
        } finally {
            entry.lock.unlock();
            keyLocks.computeIfPresent(fullKey, (k, existing) -> (--existing.waiters == 0) ? null : existing);
        }
    }

    /**
     * Builds the physical Redis storage key for the given cache category and business key.
     *
     * @param cacheType the cache category descriptor.
     * @param key       the business key.
     * @return the fully qualified Redis key (e.g., {@code "service:tariffs:123"}).
     */
    @NotNull
    protected abstract String generateKey(@NotNull E cacheType, @NotNull String key);

    @Nullable
    private <T> T convertFromRaw(@Nullable Object raw, @NotNull Class<T> targetClass) {
        if (raw == null) {
            return null;
        }
        if (targetClass.isInstance(raw)) {
            return targetClass.cast(raw);
        }
        return redisObjectMapper.convertValue(raw, targetClass);
    }

    @Nullable
    private <T> T convertFromRaw(@Nullable Object raw, @NotNull TypeReference<T> typeReference) {
        if (raw == null) {
            return null;
        }
        return redisObjectMapper.convertValue(raw, typeReference);
    }

    private void deleteKey(@NotNull String fullKey) {
        try {
            redisTemplate.delete(fullKey);
        } catch (Exception e) {
            log.error("Failed to evict corrupted cache entry for key [{}]: {}", fullKey, e.getMessage(), e);
        }
    }

    private <T> boolean isValid(@Nullable T value, @Nullable Predicate<T> validator) {
        if (value == null) {
            return false;
        }
        return validator == null || validator.test(value);
    }

    private long resolveTtlSeconds(@NotNull E cacheType) {
        Long ttl = timeToLiveProperties.get(cacheType);
        return (ttl != null && ttl > 0) ? ttl : DEFAULT_TTL_SECONDS;
    }

    private static final class RefCountedLock {
        final ReentrantLock lock = new ReentrantLock();
        int waiters = 0;
    }
}
