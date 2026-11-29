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

        this.pluginRegistry = CollectionUtils.isEmpty(plugins)
                ? Map.of()
                : plugins.stream()
                .collect(Collectors.toMap(
                        p -> p.getSupportedType().name(),
                        p -> p));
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

    private void runRecovery() {
        OffsetDateTime timeBoundary = OffsetDateTime.now()
                .minusSeconds(inboxProperties.recoveryProps().timeDepthSec());
        int batchSize = inboxProperties.recoveryProps().batchSize();

        for (String poolName : poolRegistry.getAllPoolNames()) {
            recoverPool(poolName, timeBoundary, batchSize);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void recoverPool(String poolName, OffsetDateTime timeBoundary, int batchSize) {
        InboxPoolRegistry.PoolContext poolContext = poolRegistry.getPoolContext(poolName);

        if (poolContext.queue().size() > poolContext.backpressureThreshold()) {
            log.debug("Recovery skipped for pool [{}]. Memory queue usage over 50%. Current size: {}",
                    poolName, poolContext.queue().size());
            inboxMetricService.increment(METRIC_SERVICE, InboxMetricCounters.MEMORY_QUEUE_HEAVILY_LOADED);
            return;
        }

        List<InboxEvent<?>> rawRecoveredEvents = inboxRepository.fetchBatchForRecovery(
                poolName, timeBoundary, batchSize);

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
                inboxMetricService.increment(METRIC_SERVICE, InboxMetricCounters.PLUGIN_NOT_REGISTRY);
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
                    .poolName(poolContext.name())
                    .eventType(rawEvent.eventType())
                    .payload(rawEvent.payload())
                    .domainContext(domainContextOpt.get())
                    .headers(rawEvent.headers())
                    .traceInfo(rawEvent.traceInfo())
                    .build();

            boolean offered = poolContext.queue().offer(enrichedEvent);
            if (!offered) {
                log.warn("Queue capacity limit reached during recovery for pool [{}]. Event {} and subsequent left in DB.",
                        poolName, rawEvent.messageId());
                inboxMetricService.increment(METRIC_SERVICE, InboxMetricCounters.MEMORY_QUEUE_IS_FULL);
                break;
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
