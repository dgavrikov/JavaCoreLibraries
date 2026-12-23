package io.github.dgavrikov.core.cache;

import com.fasterxml.jackson.core.type.TypeReference;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Type-safe, annotation-free cache manager contract supporting domain-specific cache strategies
 * via {@link Enum} descriptors and post-computation payload validation.
 *
 * <p>Designed as a lightweight, zero-AOP alternative to Spring's {@code @Cacheable} abstraction,
 * avoiding proxy overhead, SpEL evaluation, and self-invocation pitfalls.</p>
 *
 * @param <E> the enum type defining logical cache categories and their TTL/storage policies.
 */
public interface CacheManager <E extends Enum<E>> {

    /**
     * Retrieves a cached value by key, or computes, validates, and caches it using the provided {@code supplier}.
     *
     * <p>If the cached entry is missing, fails deserialization, or does not satisfy {@code validator},
     * a fresh value is computed via {@code supplier}. The computed value is stored in the cache only if
     * it is non-null and passes {@code validator}.</p>
     *
     * @param <T>         the type of the cached value.
     * @param key         the unique business key within the specified {@code cacheType}; must not be {@code null}.
     * @param cacheType   the cache category defining TTL and key namespace strategy; must not be {@code null}.
     * @param targetClass the target {@link Class} used for deserialization or type casting; must not be {@code null}.
     * @param supplier    the fallback function invoked on a cache miss to produce the value; must not be {@code null}.
     * @param validator   the predicate verifying whether the cached or computed value is valid for caching;
     *                    if {@code null}, any non-null value is considered valid.
     * @return a valid cached or freshly computed value, or {@code null} if {@code supplier} returns {@code null}.
     */
    <T> T getOrCompute(@NotNull String key,
                       @NotNull E cacheType,
                       @NotNull Class<T> targetClass,
                       @NotNull Supplier<T> supplier,
                       @NotNull Predicate<T> validator);

    /**
     * Retrieves a cached parameterized value by key, or computes, validates, and caches it using the provided {@code supplier}.
     *
     * <p>Intended for generic collection or map types where a raw {@link Class} token is insufficient
     * (e.g., {@code new TypeReference<List<String>>() {}} or {@code new TypeReference<Map<Integer, String>>() {}}).</p>
     *
     * @param <T>           the parameterized type of the cached value.
     * @param key           the unique business key within the specified {@code cacheType}; must not be {@code null}.
     * @param cacheType     the cache category defining TTL and key namespace strategy; must not be {@code null}.
     * @param typeReference the Jackson {@link TypeReference} describing the target generic type; must not be {@code null}.
     * @param supplier      the fallback function invoked on a cache miss to produce the value; must not be {@code null}.
     * @param validator     the predicate verifying whether the cached or computed value is valid for caching;
     *                      if {@code null}, any non-null value is considered valid.
     * @return a valid cached or freshly computed value, or {@code null} if {@code supplier} returns {@code null}.
     */
    <T> T getOrCompute(@NotNull String key,
                       @NotNull E cacheType,
                       @NotNull TypeReference<T> typeReference,
                       @NotNull Supplier<T> supplier,
                       @NotNull Predicate<T> validator);

    /**
     * Removes a cached entry for the given business key and cache category.
     *
     * @param key       the unique business key within the specified {@code cacheType}; must not be {@code null}.
     * @param cacheType the cache category defining the key namespace; must not be {@code null}.
     */
    void evict(@NotNull String key, @NotNull E cacheType);

}
