package io.github.dgavrikov.core.inbox.service;

import io.github.dgavrikov.core.inbox.model.InboxEvent;
import io.github.dgavrikov.core.inbox.properties.InboxProperties;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

/**
 * Encapsulates isolated in-memory blocking queues and execution properties
 * partitioned by pool name (Bulkhead pattern).
 */
@Slf4j
public class InboxPoolRegistry {
    public static final String DEFAULT_POOL = "DEFAULT";

    private final Map<String, PoolContext> pools;
    private final PoolContext defaultPoolContext;

    public InboxPoolRegistry(InboxProperties properties) {
        Map<String, PoolContext> tempMap = new HashMap<>();

        // 1. Always initialize the DEFAULT pool
        initPool(tempMap, DEFAULT_POOL, properties.defaultPool());

        // 2. Initialize all custom pools defined in configuration
        if (properties.pools() != null) {
            properties.pools().forEach((rawName, poolProps) -> {
                if (rawName != null && !rawName.isBlank() && poolProps != null) {
                    initPool(tempMap, normalize(rawName), poolProps);
                }
            });
        }

        this.pools = Collections.unmodifiableMap(tempMap);
        this.defaultPoolContext = this.pools.get(DEFAULT_POOL);
        log.info("Initialized InboxPoolRegistry with {} pools: {}", this.pools.size(), this.pools.keySet());
    }

    private void initPool(Map<String, PoolContext> targetMap, String name, InboxProperties.PoolProps props) {
        BlockingQueue<InboxEvent<?>> queue = new ArrayBlockingQueue<>(props.queueCapacity());
        int threshold = (int) (props.queueCapacity() * 0.5);
        targetMap.put(name, new PoolContext(name, queue, props, threshold));
    }

    /**
     * Retrieves the full context (resolved name, queue, props, threshold) for the given pool name,
     * falling back to DEFAULT_POOL if null, blank, or not configured.
     */
    @NotNull
    public PoolContext getPoolContext(@Nullable String poolName) {
        if (poolName == null || poolName.isBlank()) {
            return defaultPoolContext;
        }
        PoolContext ctx = pools.get(normalize(poolName));
        return ctx != null ? ctx : defaultPoolContext;
    }

    /**
     * Retrieves the queue for the given pool name, falling back to DEFAULT_POOL.
     */
    @NotNull
    public BlockingQueue<InboxEvent<?>> getQueue(@Nullable String poolName) {
        return getPoolContext(poolName).queue();
    }

    /**
     * Checks whether the specified pool has exceeded its 50% capacity backpressure threshold.
     */
    public boolean isQueueHeavilyLoaded(@Nullable String poolName) {
        PoolContext ctx = getPoolContext(poolName);
        return ctx.queue().size() > ctx.backpressureThreshold();
    }

    @NotNull
    public Set<String> getAllPoolNames() {
        return pools.keySet();
    }

    public int size() {
        return pools.size();
    }

    private static String normalize(String name) {
        return name.trim().toUpperCase();
    }

    public record PoolContext(
            String name,
            BlockingQueue<InboxEvent<?>> queue,
            InboxProperties.PoolProps props,
            int backpressureThreshold
    ) {}
}
