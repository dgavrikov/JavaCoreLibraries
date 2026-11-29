package io.github.dgavrikov.core.inbox.service;

import io.github.dgavrikov.core.inbox.metric.InboxMetricCounters;
import io.github.dgavrikov.core.inbox.metric.InboxMetricService;
import io.github.dgavrikov.core.inbox.metric.InboxMetricServices;
import io.github.dgavrikov.core.inbox.model.InboxEvent;
import io.github.dgavrikov.core.inbox.model.InboxPayloadPlugin;
import io.github.dgavrikov.core.inbox.model.InboxStatus;
import io.github.dgavrikov.core.inbox.properties.InboxProperties;
import io.github.dgavrikov.core.inbox.repository.InboxRepository;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.jetbrains.annotations.NotNull;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.support.CronTrigger;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Distributed maintenance and system recovery supervisor for the Transactional Inbox infrastructure.
 * Manages background execution routines for two critical operational tracks:
 * 1) Non-blocking asynchronous event recovery using distributed database row-locks (FOR UPDATE SKIP LOCKED).
 * 2) Automated batched truncation and purging of historical log tables to prevent disk space degradation.
 * Designed explicitly to release database connection context frames before initiating in-memory task submissions.
 */
@Slf4j
public class InboxMaintenanceWorker implements ApplicationListener<ApplicationReadyEvent> {
    private final static InboxMetricServices METRIC_SERVICE = InboxMetricServices.MAINTENANCE;

    private final InboxPoolRegistry poolRegistry;
    private final Map<String, InboxPayloadPlugin<?>> pluginRegistry;
    private final Map<String, List<String>> eventTypesByPool;
    private final InboxProperties inboxProperties;
    private final InboxRepository inboxRepository;
    private final TaskScheduler taskScheduler;
    private final InboxMetricService inboxMetricService;

    /**
     * Initializes the background infrastructure maintenance supervisor worker instance and builds
     * localized metadata routing catalogs for safe emergency transaction log reconstruction.
     */
    public InboxMaintenanceWorker(
            InboxPoolRegistry poolRegistry,
            Collection<InboxPayloadPlugin<?>> plugins,
            TaskScheduler scheduler,
            InboxProperties inboxProperties,
            InboxRepository inboxRepository,
            InboxMetricService inboxMetricService
    ) {
        this.poolRegistry = poolRegistry;
        this.inboxProperties = inboxProperties;
        this.inboxRepository = inboxRepository;
        this.taskScheduler = scheduler;
        this.inboxMetricService = inboxMetricService;

        if (CollectionUtils.isEmpty(plugins)) {
            this.pluginRegistry = Map.of();
            this.eventTypesByPool = Map.of();
        } else {
            this.pluginRegistry = plugins.stream()
                    .collect(Collectors.toMap(
                            p -> p.getSupportedType().name(),
                            p -> p,
                            (existing, replacement) -> existing
                    ));

            Map<String, List<String>> grouped = new HashMap<>();
            for (InboxPayloadPlugin<?> plugin : plugins) {
                String resolvedPool = poolRegistry.getPoolContext(plugin.getPoolName()).name();
                grouped.computeIfAbsent(resolvedPool, k -> new ArrayList<>())
                        .add(plugin.getSupportedType().name());
            }
            this.eventTypesByPool = Collections.unmodifiableMap(grouped);
        }
    }

    /**
     * Registers recurring operational heartbeats into the dedicated maintenance scheduler subsystem
     * immediately upon receiving container boot signals.
     */
    @Override
    public void onApplicationEvent(@NotNull ApplicationReadyEvent event) {
        Instant recoveryStart = Instant.now().plusMillis(inboxProperties.recoveryProps().initialDelayMs());
        Duration recoveryDelay = Duration.ofMillis(inboxProperties.recoveryProps().recoveryIntervalDelayMs());

        taskScheduler.scheduleWithFixedDelay(this::runRecovery, recoveryStart, recoveryDelay);
        taskScheduler.schedule(this::runCleanup, new CronTrigger(inboxProperties.cleanupProps().cronExpression()));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void runRecovery() {
        Set<String> allPools = poolRegistry.getAllPoolNames();
        int heavilyLoadedCount = 0;
        List<String> excludedEventTypes = new ArrayList<>();

        for (String poolName : allPools) {
            if (poolRegistry.getPoolContext(poolName).isHeavilyLoaded()) {
                heavilyLoadedCount++;
                List<String> poolTypes = eventTypesByPool.get(poolName);
                if (poolTypes != null) {
                    excludedEventTypes.addAll(poolTypes);
                }
            }
        }

        if (heavilyLoadedCount == allPools.size()) {
            log.debug("Recovery skipped. All {} pool queues are heavily loaded (>50%).", allPools.size());
            inboxMetricService.increment(METRIC_SERVICE, InboxMetricCounters.MEMORY_QUEUE_HEAVILY_LOADED);
            return;
        }

        OffsetDateTime timeBoundary = OffsetDateTime.now()
                .minusSeconds(inboxProperties.recoveryProps().timeDepthSec());

        List<InboxEvent<?>> rawRecoveredEvents = inboxRepository.fetchBatchForRecovery(
                timeBoundary,
                inboxProperties.recoveryProps().batchSize(),
                excludedEventTypes
        );

        if (CollectionUtils.isEmpty(rawRecoveredEvents)) {
            return;
        }

        List<String> poisonPillIds = new ArrayList<>();

        for (InboxEvent rawEvent : rawRecoveredEvents) {
            InboxPayloadPlugin plugin = pluginRegistry.get(rawEvent.eventType().name());
            if (plugin == null) {
                log.error("No plugin registered for type: {}. Event {} marked as failed.",
                        rawEvent.eventType().asString(), rawEvent.messageId());
                poisonPillIds.add(rawEvent.messageId());
                inboxMetricService.increment(METRIC_SERVICE, InboxMetricCounters.PLUGIN_NOT_REGISTERED);
                continue;
            }

            Optional<?> domainContextOpt = plugin.validate(rawEvent.payload());
            if (domainContextOpt.isEmpty()) {
                log.error("Poison pill detected during recovery for messageId: {}. Marking as FAILED.", rawEvent.messageId());
                poisonPillIds.add(rawEvent.messageId());
                inboxMetricService.increment(METRIC_SERVICE, InboxMetricCounters.PAYLOAD_VALIDATION_ERROR);
                continue;
            }

            InboxEvent<?> enrichedEvent = InboxEvent.builder()
                    .messageId(rawEvent.messageId())
                    .eventType(rawEvent.eventType())
                    .payload(rawEvent.payload())
                    .domainContext(domainContextOpt.get())
                    .headers(rawEvent.headers())
                    .traceInfo(rawEvent.traceInfo())
                    .build();

            InboxPoolRegistry.PoolContext targetPool = poolRegistry.getPoolContext(plugin.getPoolName());
            boolean offered = targetPool.queue().offer(enrichedEvent);
            if (!offered) {
                // Не делаем break, чтобы остальные события батча для других свободных пулов спокойно разложились
                log.warn("Queue capacity limit reached during recovery for pool [{}]. Event {} left in DB.",
                        targetPool.name(), rawEvent.messageId());
                inboxMetricService.increment(METRIC_SERVICE, InboxMetricCounters.MEMORY_QUEUE_IS_FULL);
            }
        }

        if (!poisonPillIds.isEmpty()) {
            inboxRepository.changeStatusInBatch(poisonPillIds, InboxStatus.FAILED, "Poison pill: validation failed during recovery");
        }
    }

    /**
     * Executes non-blocking, partitioned database record pruning tasks to trim historical logs.
     * Operates continuously until the underlying storage tables no longer contain matching target lines.
     */
    public void runCleanup() {
        log.info("Starting historical inbox logs cleanup...");

        OffsetDateTime retentionBoundary = OffsetDateTime.now()
                .minusHours(inboxProperties.cleanupProps().depthInHour());

        long deletedRows = 0L;
        try {
            while (true) {
                var delete = inboxRepository.purgeProcessed(retentionBoundary,
                        inboxProperties.cleanupProps().batchSize());
                deletedRows += delete;

                if (delete == 0)
                    break;
            }
        } catch (Exception e) {
            log.error("Error on cleanup historical process inbox.", e);
            inboxMetricService.increment(METRIC_SERVICE, InboxMetricCounters.CLEANUP_ERROR);
        }
        log.info("Inbox table purged. Deleted {} historical processed events.", deletedRows);
    }

}
