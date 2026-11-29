package io.github.dgavrikov.core.inbox.repository;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.dgavrikov.core.inbox.model.InboxEvent;
import io.github.dgavrikov.core.inbox.model.InboxEventType;
import io.github.dgavrikov.core.inbox.model.InboxStatus;
import lombok.RequiredArgsConstructor;
import org.intellij.lang.annotations.Language;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.core.namedparam.SqlParameterSource;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Default production-ready implementation of {@link InboxRepository} built on top of {@link NamedParameterJdbcTemplate}.
 * Leverages native PostgreSQL performance features such as jsonb type casting, partial indexes alignment,
 * and concurrent row-locking strategies to support ultra-low-latency transaction execution loops.
 */

@RequiredArgsConstructor
public class InboxRepositoryDefault implements InboxRepository {
    /**
     * Reusable type reference mapping token used to parse flat JSON metadata headers.
     * Cached statically to eliminate short-lived inner class allocations inside JVM Eden Space under load.
     */
    private static final TypeReference<Map<String, String>> HEADERS_TYPE_REF = new TypeReference<>() {
    };

    /**
     * High-speed raw insertion statement enforcing immediate storage-level idempotent deduplication.
     * Bypasses the traditional 'NEW' phase by committing directly as 'PROCESSING' to maintain Zero-DB-Read limits.
     * Bypasses the traditional 'NEW' phase by committing directly as 'PROCESSING' to maintain Zero-DB-Read limits.
     */
    @Language("SQL")
    private static final String SQL_INSERT = """
            INSERT INTO inbox_events (message_id, pool_name, event_type, payload, headers, status, trace_info)
                VALUES (:messageId, :poolName, :eventType, :payload, :headers, 'PROCESSING', :trace_info)
                ON CONFLICT (message_id) DO NOTHING;
            """;

    /**
     * Distributed concurrency recovery block selecting stale rows stuck in a 'PROCESSING' state.
     * Maps natively onto the partial index 'idx_inbox_recovery_processing', executing a non-blocking
     * FOR UPDATE SKIP LOCKED subquery to safely lock expired message events across multi-pod cluster nodes.
     */
    @Language("SQL")
    private static final String SQL_FETCH_RECOVERY_PROCESSING = """
            UPDATE inbox_events
            SET updated_at = NOW()
            WHERE message_id IN (
                SELECT message_id FROM (
                    SELECT message_id, next_execution_at FROM inbox_events
                    WHERE pool_name = :poolName AND status = 'PROCESSING' AND updated_at <= :timeBoundary
                ) h
                ORDER BY next_execution_at ASC
                FOR UPDATE SKIP LOCKED
                LIMIT :batchSize
            )
            RETURNING message_id, pool_name, event_type, payload, headers, trace_info;
            """;

    /**
     * Distributed concurrency recovery block selecting failed events managed by exponential backoff scheduling.
     * Maps natively onto the partial index 'idx_inbox_recovery_failed', isolating target message records
     * via a non-blocking FOR UPDATE SKIP LOCKED query segment when their scheduling time horizon is reached.
     */
    @Language("SQL")
    private static final String SQL_FETCH_RECOVERY_FAILED = """
            UPDATE inbox_events
            SET updated_at = NOW()
            WHERE message_id IN (
                SELECT message_id FROM (
                    SELECT message_id, next_execution_at FROM inbox_events
                    WHERE pool_name = :poolName AND status = 'FAILED' AND next_execution_at <= NOW()
                ) h
                ORDER BY next_execution_at ASC
                FOR UPDATE SKIP LOCKED
                LIMIT :batchSize
            )
            RETURNING message_id, pool_name, event_type, payload, headers, trace_info;
            """;


    /**
     * Partitioned transaction log deletion segment targeting old historical data entries.
     * Wraps execution blocks inside a localized Common Table Expression (CTE) with low row limits
     * and FOR NO KEY UPDATE SKIP LOCKED boundaries to safely wipe indexes without risking lock escalations.
     */
    @Language("SQL")
    private static final String SQL_PURGE_PROCESSED = """
            WITH rows_to_delete as (
                SELECT ie.message_id
                FROM inbox_events ie
                WHERE ie.status = 'PROCESSED' AND ie.updated_at < :retentionBoundary
                LIMIT :batchSize
                FOR NO KEY UPDATE SKIP LOCKED
            ),
            deleted_rows AS (
                DELETE FROM inbox_events ie
                USING rows_to_delete rtd
                WHERE rtd.message_id = ie.message_id
                RETURNING ie.message_id
            )
            SELECT count(*) from deleted_rows;
            """;

    /**
     * Batch state transformation update tracking statement.
     * Consolidates large multi-row mutations into a single network round-trip, dynamically
     * incrementing failure thresholds and calculating a strict base-2 exponential delay timing window.
     */
    @Language("SQL")
    private static final String SQL_UPDATE_STATUS = """
            UPDATE inbox_events
            SET status = :status,
                reason = :reason,
                updated_at = NOW(),
                retry_count = CASE WHEN :status = 'FAILED' THEN retry_count + 1 ELSE retry_count END,
                next_execution_at = CASE WHEN :status = 'FAILED' THEN NOW() + CAST(POWER(2, retry_count) || ' minutes' AS INTERVAL) ELSE next_execution_at END
            WHERE message_id IN (:ids)
            """;

    /**
     * Internal Spring NamedParameterJdbcTemplate engine driver.
     */
    private final NamedParameterJdbcTemplate jdbcTemplate;

    /**
     * High-performance Jackson object mapper used for flat metadata map transformations.
     */
    private final ObjectMapper objectMapper;

    /**
     * {@inheritDoc}
     * Maps flat headers into serialized string formats before processing insertions. Catches key integrity
     * conflicts natively at СУБД level to return clean boolean feedback signals without breaking transactions.
     */
    @Override
    public boolean save(InboxEvent<?> event) {
        try {
            String jsonHeaders = (event.headers() == null || event.headers().isEmpty())
                    ? null
                    : objectMapper.writeValueAsString(event.headers());

            SqlParameterSource params = new MapSqlParameterSource()
                    .addValue("messageId", event.messageId())
                    .addValue("poolName", event.poolName())
                    .addValue("eventType", event.eventType().asString())
                    .addValue("payload", event.payload(), Types.OTHER)
                    .addValue("headers", jsonHeaders, Types.OTHER)
                    .addValue("trace_info", event.traceInfo());

            int affected = jdbcTemplate.update(SQL_INSERT, params);
            return affected > 0;
        } catch (DuplicateKeyException e) {
            return false;
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Error serializing headers for InboxEvent", e);
        }
    }

    /**
     * {@inheritDoc}
     * Executes recovery polling using a highly optimized, two-stage sequential database query approach.
     * First sweeps for stale 'PROCESSING' records; if the requested batch size constraint is not fully satisfied,
     * dynamically calculates the deficit and drains the remaining slots from scheduling-eligible 'FAILED' records.
     * This sequence bypasses row-locking union traps in PostgreSQL while ensuring total partial index utilization.
     */
    @Override
    public List<InboxEvent<?>> fetchBatchForRecovery(String poolName,
                                                     OffsetDateTime timeBoundary,
                                                     int batchSize) {
        SqlParameterSource processingParams = new MapSqlParameterSource()
                .addValue("poolName", poolName)
                .addValue("timeBoundary", timeBoundary)
                .addValue("batchSize", batchSize);

        List<InboxEvent<?>>  processedResult = jdbcTemplate.query(SQL_FETCH_RECOVERY_PROCESSING, processingParams, this::mapRowToEvent);

        int remainingSize = batchSize - processedResult.size();
        if(remainingSize <= 0)
            return processedResult;

        SqlParameterSource failedParams = new MapSqlParameterSource()
                .addValue("poolName", poolName)
                .addValue("batchSize", remainingSize);

        List<InboxEvent<?>>  failedResult = jdbcTemplate.query(SQL_FETCH_RECOVERY_FAILED, failedParams, this::mapRowToEvent);

        if(failedResult.isEmpty())
            return processedResult;

        if (processedResult.isEmpty())
            return failedResult;

        return Stream.concat(processedResult.stream(), failedResult.stream()).toList();
    }

    /**
     * {@inheritDoc}
     * Guards execution traps by verifying input size metrics before pushing status updates to the СУБД runtime.
     */
    @Override
    public void changeStatusInBatch(List<String> messageIds, InboxStatus status, String reason) {
        if (messageIds.isEmpty()) return;

        SqlParameterSource params = new MapSqlParameterSource()
                .addValue("status", status.name())
                .addValue("reason", reason)
                .addValue("ids", messageIds);

        jdbcTemplate.update(SQL_UPDATE_STATUS, params);
    }

    /**
     * {@inheritDoc}
     * Executes targeted cleanup operations within an isolated transaction layer (PROPAGATION_REQUIRES_NEW)
     * to guarantee index space is recovered even if parent business components experience transaction rollbacks.
     */
    @Override
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public long purgeProcessed(OffsetDateTime retentionBoundary, int batchSize) {
        SqlParameterSource params = new MapSqlParameterSource()
                .addValue("retentionBoundary", retentionBoundary)
                .addValue("batchSize", batchSize);
        Long deletedCount = jdbcTemplate.queryForObject(SQL_PURGE_PROCESSED, params, Long.class);
        return deletedCount != null ? deletedCount : 0L;
    }

    /**
     * High-speed database mapping extraction function translating raw relational ResultSet structures
     * back into type-safe immutable wildcard {@link InboxEvent} objects.
     * Note: domainContext is mapped explicitly as null here, as it requires background re-validation.
     */
    private InboxEvent<?> mapRowToEvent(ResultSet rs, int rowNum) throws SQLException {
        String typeStr = rs.getString("event_type");
        InboxEventType eventType = () -> typeStr;
        String rawHeaders = rs.getString("headers");

        try {
            return InboxEvent.builder()
                    .messageId(rs.getString("message_id"))
                    .poolName("pool_name")
                    .eventType(eventType)
                    .payload(rs.getString("payload"))
                    .domainContext(null)
                    .headers(rawHeaders != null && !"null".equals(rawHeaders)
                            ? objectMapper.readValue(rawHeaders, HEADERS_TYPE_REF)
                            : Map.of())
                    .traceInfo(rs.getString("trace_info"))
                    .build();
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Error de-serializing headers for InboxEvent", e);
        }
    }
}
