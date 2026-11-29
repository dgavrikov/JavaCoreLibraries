package io.github.dgavrikov.core.inbox.service;

import io.github.dgavrikov.core.inbox.metric.InboxMetricCounters;
import io.github.dgavrikov.core.inbox.metric.InboxMetricService;
import io.github.dgavrikov.core.inbox.metric.InboxMetricServices;
import io.github.dgavrikov.core.inbox.model.InboxEvent;
import io.github.dgavrikov.core.inbox.model.InboxPayloadPlugin;
import io.github.dgavrikov.core.inbox.repository.InboxRepository;
import io.github.dgavrikov.core.service.tracing.TraceMicrometer;
import io.github.dgavrikov.core.utils.TraceInfoParser;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.stream.Collectors;

/**
 * The primary platform facade and transaction orchestrator for the incoming message ingestion pipeline.
 * Encapsulates the entire ingestion lifecycle, including early validation bounds checking,
 * atomic deduplication via native database primary keys, and post-commit synchronization with the
 * internal streaming memory queue. Shields the transport layer entirely from processing and registry management.
 */
@Slf4j
public class InboxPlatformCoordinator {
    private final static InboxMetricServices METRIC_SERVICE = InboxMetricServices.COORDINATOR;

    private final InboxPoolRegistry poolRegistry;
    private final Map<String, InboxPayloadPlugin<?>> pluginRegistry;
    private final InboxRepository inboxRepository;
    private final InboxMetricService inboxMetricService;
    private final TraceMicrometer traceMicrometer;

    /**
     * Initializes the entry point coordinator facade instance and automatically constructs the
     * isolated internal extension plugin taxonomy dictionary map.
     */
    public InboxPlatformCoordinator(
            InboxPoolRegistry poolRegistry,
            Collection<InboxPayloadPlugin<?>> inboxPayloadPlugins,
            InboxRepository inboxRepository,
            InboxMetricService inboxMetricService,
            TraceMicrometer traceMicrometer
    ) {
        this.poolRegistry = poolRegistry;
        this.inboxRepository = inboxRepository;
        this.inboxMetricService = inboxMetricService;
        this.traceMicrometer = traceMicrometer;

        this.pluginRegistry = CollectionUtils.isEmpty(inboxPayloadPlugins)
                ? Map.of()
                : inboxPayloadPlugins.stream()
                .collect(Collectors.toMap(
                        plugin -> plugin.getSupportedType().name(),
                        plugin -> plugin,
                        (existing, replacement) -> existing
                ));

        inboxPayloadPlugins.forEach(plugin -> {
            String requestedPool = plugin.getPoolName();
            InboxPoolRegistry.PoolContext resolvedCtx = poolRegistry.getPoolContext(requestedPool);
            if (requestedPool != null && !requestedPool.isBlank()
                    && !resolvedCtx.name().equalsIgnoreCase(requestedPool.trim())) {
                log.warn("Plugin [{}] requested unconfigured pool [{}]. Events will be routed to [{}].",
                        plugin.getSupportedType().asString(), requestedPool, resolvedCtx.name());
            }
        });
    }

    /**
     * Universal standalone facade method tailored specifically for transport-level consumption layers (e.g., Kafka Consumers, REST Callbacks).
     * Fully orchestrates poison pill validation isolation, native primary key table-level deduplication, and safe
     * post-commit asynchronous queuing to guarantee stable data streaming metrics under high concurrent stress.
     *
     * @param messageId     The natural unique identifier string extracted from the upstream transport layer (e.g., Kafka Record Key / UUID).
     * @param eventTypeName The exact string discriminator name matching the targeted plugin interface type entry.
     * @param rawPayload    The unparsed, incoming message string representation block (typically raw JSON wire data).
     * @param headers       Extensible flat map containing metadata headers for tracing and context extraction.
     * @return true if the event successfully satisfies all validation rules, records cleanly in the database, and queues for processing;
     * false if the message is caught as a duplicate key pattern or discarded as an un-parseable poison pill threat.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public boolean coordinate(@NotNull String messageId,
                              @NotNull String eventTypeName,
                              @NotNull String rawPayload,
                              @Nullable Map<String, String> headers,
                              @Nullable String traceInfo) {
        var realTraceInfo = TraceInfoParser.isValid(traceInfo)
                ? traceInfo
                : traceMicrometer.getCurrentTraceInfo();

        try (var traceScope = traceMicrometer.openScope("inbox.coordinate", realTraceInfo)) {
            traceScope.observation()
                    .lowCardinalityKeyValue("inbox.event.type", eventTypeName)
                    .highCardinalityKeyValue("inbox.message.id", messageId);

            // 1. Resolve matching plugin
            InboxPayloadPlugin<?> plugin = pluginRegistry.get(eventTypeName);
            if (plugin == null) {
                log.error("No registered core-inbox plugin found for event type: [{}]. Dropping message.", eventTypeName);
                inboxMetricService.increment(METRIC_SERVICE, InboxMetricCounters.PLUGIN_NOT_REGISTRY);
                return false;
            }

            // 2. Early boundary validation against poison pills
            Optional<?> domainContextOpt = plugin.validate(rawPayload);
            if (domainContextOpt.isEmpty()) {
                log.error("Poison pill detected for messageId: [{}], type: [{}]. Message dropped before DB persist.",
                        messageId, eventTypeName);
                inboxMetricService.increment(METRIC_SERVICE, InboxMetricCounters.PAYLOAD_VALIDATION_ERROR);
                return false;
            }

            // 3. Resolve target pool context (falls back to DEFAULT if unconfigured)
            InboxPoolRegistry.PoolContext poolContext = poolRegistry.getPoolContext(plugin.getPoolName());

            // 4. Assemble immutable container with resolved poolName
            InboxEvent<?> inboxEvent = InboxEvent.builder()
                    .messageId(messageId)
                    .poolName(poolContext.name())
                    .eventType(plugin.getSupportedType())
                    .payload(rawPayload)
                    .domainContext(domainContextOpt.get())
                    .headers(headers != null ? headers : Map.of())
                    .traceInfo(traceScope.traceInfo())
                    .build();

            // 5. Persist into DB for atomic deduplication
            boolean isInserted = inboxRepository.save(inboxEvent);
            if (!isInserted) {
                log.debug("Duplicate message detected and skipped at DB primary-key layer: {}", messageId);
                inboxMetricService.increment(METRIC_SERVICE, InboxMetricCounters.DUPLICATE_MESSAGE_DB_DATABASE);
                return false;
            }

            // 6. Push to the isolated pool queue after TX commit
            if (TransactionSynchronizationManager.isSynchronizationActive()) {
                TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                    @Override
                    public void afterCommit() {
                        offerToMemoryQueue(poolContext, inboxEvent);
                    }
                });
            } else {
                offerToMemoryQueue(poolContext, inboxEvent);
            }

            return true;
        }
    }

    /**
     * Places the verified message event record directly inside the streaming low-latency pipeline storage array.
     * Implements implicit reactive backpressure behavior by maintaining data inside PostgreSQL should memory allocations hit limits.
     */
    private void offerToMemoryQueue(InboxPoolRegistry.PoolContext poolContext, InboxEvent<?> event) {
        boolean queued = poolContext.queue().offer(event);
        if (!queued) {
            log.warn("Inbox In-Memory buffer for pool [{}] is FULL. Event {} left in DB for async Recovery Engine sweep.",
                    poolContext.name(), event.messageId());
            inboxMetricService.increment(METRIC_SERVICE, InboxMetricCounters.MEMORY_QUEUE_IS_FULL);
        }
    }

}
