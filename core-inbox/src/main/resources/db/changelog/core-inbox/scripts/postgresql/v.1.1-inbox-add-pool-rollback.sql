DROP INDEX IF EXISTS idx_inbox_recovery_processing;
DROP INDEX IF EXISTS idx_inbox_recovery_failed;

ALTER TABLE IF EXISTS inbox_events
    DROP COLUMN IF EXISTS pool_name;

CREATE INDEX idx_inbox_recovery_processing
    ON inbox_events (next_execution_at, updated_at)
    WHERE status = 'PROCESSING';

CREATE INDEX idx_inbox_recovery_failed
    ON inbox_events (next_execution_at)
    WHERE status = 'FAILED';