DROP INDEX IF EXISTS idx_inbox_recovery_processing;
CREATE INDEX idx_inbox_recovery_processing
    ON inbox_events (next_execution_at, updated_at)
    WHERE status = 'PROCESSING';

DROP INDEX IF EXISTS idx_inbox_recovery_failed;
CREATE INDEX idx_inbox_recovery_failed
    ON inbox_events (next_execution_at)
    WHERE status = 'FAILED';
