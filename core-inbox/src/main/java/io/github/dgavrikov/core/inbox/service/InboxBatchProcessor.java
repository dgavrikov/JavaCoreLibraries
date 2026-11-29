package io.github.dgavrikov.core.inbox.service;

import io.github.dgavrikov.core.inbox.metric.InboxMetricCounters;
import io.github.dgavrikov.core.inbox.metric.InboxMetricService;
import io.github.dgavrikov.core.inbox.metric.InboxMetricServices;
import io.github.dgavrikov.core.inbox.model.InboxEvent;
import io.github.dgavrikov.core.inbox.model.InboxPayloadPlugin;
import io.github.dgavrikov.core.inbox.model.InboxStatus;
import io.github.dgavrikov.core.inbox.repository.InboxRepository;
import io.github.dgavrikov.core.service.VirtualThreadRateLimiter;
import io.github.dgavrikov.core.service.tracing.TraceMicrometer;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.jetbrains.annotations.NotNull;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.scheduling.TaskScheduler;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

/**
 * Asynchronous, high-throughput batch processing coordinator for incoming transaction log event streams.
 * Coordinates memory buffer draining, schedules individual non-blocking task execution chunks over
 * Java 21 Virtual Threads, applies granular lock-free rate limiting, and minimizes network overhead via split-batching DB state flushes.
 */
@Slf4j
public class InboxBatchProcessor implements ApplicationListener<ApplicationReadyEvent> {
    private final static InboxMetricServices METRIC_SERVICE = InboxMetricServices.PROCESSOR;
    private static final String SPAN_INBOX_PROCESS = "inbox.event.process";


    private final InboxPoolRegistry poolRegistry;
    private final Map<String, InboxPayloadPlugin<?>> pluginRegistry;
    private final ConcurrentMap<String, VirtualThreadRateLimiter> limiters = new ConcurrentHashMap<>();
    private final InboxRepository repository;
    private final ExecutorService virtualThreadExecutor;
    private final TaskScheduler taskScheduler;
    private final InboxMetricService inboxMetricService;
    private final TraceMicrometer traceMicrometer;

    /**
     * Initializes the core batch execution pipeline, builds internal plugin routing tables,
     * and seeds non-blocking throttling groups based on provided extension constraints.
     */
    public InboxBatchProcessor(
            TaskScheduler taskScheduler,
            InboxPoolRegistry poolRegistry,
            Collection<InboxPayloadPlugin<?>> plugins,
            InboxRepository repository,
            InboxMetricService inboxMetricService,
            TraceMicrometer traceMicrometer
    ) {
        this.taskScheduler = taskScheduler;
        this.poolRegistry = poolRegistry;
        this.repository = repository;
        this.inboxMetricService = inboxMetricService;
        this.traceMicrometer = traceMicrometer;
        this.virtualThreadExecutor = Executors.newVirtualThreadPerTaskExecutor();

        this.pluginRegistry = CollectionUtils.isEmpty(plugins)
                ? Map.of()
                : plugins.stream()
                .collect(Collectors.toMap(
                        p -> p.getSupportedType().name(),
                        p -> p));

        if (plugins != null && !plugins.isEmpty())
            plugins.forEach(p -> {
                if (p.getTpsLimit() > 0) {
                    limiters.computeIfAbsent(
                            p.getRateLimitGroupId(),
                            groupId -> new VirtualThreadRateLimiter(p.getTpsLimit()));
                }
            });
    }

    /**
     * Integrates with the Spring lifecycle subsystem to kick off background scanning routines
     * immediately after the application container completes context preparation.
     */
    @Override
    public void onApplicationEvent(@NotNull ApplicationReadyEvent event) {
        for (String poolName : poolRegistry.getAllPoolNames()) {
            InboxPoolRegistry.PoolContext poolContext = poolRegistry.getPoolContext(poolName);
            var props = poolContext.props();

            Instant startTime = Instant.now().plusMillis(props.initialDelayMs());
            Duration delay = Duration.ofMillis(props.scanIntervalDelayMs());

            taskScheduler.scheduleWithFixedDelay(() -> processLoop(poolContext), startTime, delay);
            log.info("Started inbox worker loop for pool [{}] (batchSize={}, scanIntervalMs={}, capacity={})",
                    poolName, props.batchSize(), props.scanIntervalDelayMs(), props.queueCapacity());
        }
    }

    /**
     * Principal orchestrator loop draining memory segments and coordinating async fork-join sequences.
     * Collates distributed processing feedback profiles and passes them to the persistence layer
     * in a single batch query context, slashing network round-trips.
     */
    private void processLoop(InboxPoolRegistry.PoolContext poolContext) {
        int batchSize = poolContext.props().batchSize();
        List<InboxEvent<?>> batch = new ArrayList<>(batchSize);
        poolContext.queue().drainTo(batch, batchSize);

        if (batch.isEmpty()) return;

        log.debug("Pool [{}]: drained batch of {} events from memory queue for async processing.",
                poolContext.name(), batch.size());

        List<CompletableFuture<ExecutionResult>> futures = new ArrayList<>(batch.size());

        for (InboxEvent<?> event : batch) {
            futures.add(CompletableFuture.supplyAsync(() -> executeSingleEvent(poolContext.name(), event), virtualThreadExecutor));
        }

        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

        List<String> processedIds = new ArrayList<>();
        Map<String, List<String>> failedGroupWithReason = new HashMap<>();

        for (var future : futures) {
            ExecutionResult res = future.join();
            if (res.isSuccess()) {
                processedIds.add(res.messageId());
            } else {
                failedGroupWithReason.computeIfAbsent(res.reason(), k -> new ArrayList<>()).add(res.messageId());
            }
        }

        if (!processedIds.isEmpty()) {
            log.debug("Pool [{}]: flushing batch of {} processed events to DB.", poolContext.name(), processedIds.size());
            repository.changeStatusInBatch(processedIds, InboxStatus.PROCESSED, null);
        }
        failedGroupWithReason.forEach((reason, ids) -> {
            log.debug("Pool [{}]: flushing batch of {} failed events to DB. Reason snippet: [{}]",
                    poolContext.name(), ids.size(), reason != null && reason.length() > 60 ? reason.substring(0, 60) + "..." : reason);
            repository.changeStatusInBatch(ids, InboxStatus.FAILED, reason);
        });
    }

    /**
     * Isolated processing unit wrapping a singular execution task sequence inside a virtual worker context.
     * Evaluates throttling bounds and routes validated domain records directly into business layer code.
     *
     * @param event The multi-type wildcard data record entry popped out of the streaming block.
     * @return An internal execution diagnostic tuple structure reporting completion status or failure logs.
     */
    private ExecutionResult executeSingleEvent(String poolName, InboxEvent<?> event) {
        try (var traceScope = traceMicrometer.openScope(SPAN_INBOX_PROCESS, event.traceInfo())) {
            traceScope.observation()
                    .lowCardinalityKeyValue("inbox.pool", poolName)
                    .lowCardinalityKeyValue("inbox.event.type", event.eventType().name())
                    .highCardinalityKeyValue("inbox.message.id", event.messageId());

            InboxPayloadPlugin<?> plugin = pluginRegistry.get(event.eventType().name());
            if (plugin == null) {
                inboxMetricService.increment(METRIC_SERVICE, InboxMetricCounters.PLUGIN_NOT_REGISTERED);
                return new ExecutionResult(event.messageId(), false, "No plugin registered for type: " + event.eventType().asString());
            }

            VirtualThreadRateLimiter limiter = limiters.get(plugin.getRateLimitGroupId());
            if (limiter != null) {
                limiter.acquire();
            }

            try {
                executePlugin(plugin, event);
                return new ExecutionResult(event.messageId(), true, null);
            } catch (Exception e) {
                traceScope.observation().error(e);
                log.error("Error executing business logic for inbox event: {} in pool: {}",
                        event.messageId(), poolName, e);
                inboxMetricService.increment(METRIC_SERVICE, InboxMetricCounters.EVENT_PROCESSING_FAILED);
                return new ExecutionResult(event.messageId(), false, e.getMessage());
            }
        }
    }

    /**
     * Internal bridging hook bridging heterogeneous type erased instances safely into plugin boundaries.
     * Suppresses unchecked raw type warnings, forcing compile-time parameters into strict runtime logic channels.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private void executePlugin(InboxPayloadPlugin plugin, InboxEvent<?> event) throws Exception {
        plugin.process(event);
    }

    /**
     * Immutable diagnostic log structure tracking async completion frames across virtual thread limits.
     */
    private record ExecutionResult(String messageId, boolean isSuccess, String reason) {
    }

}
