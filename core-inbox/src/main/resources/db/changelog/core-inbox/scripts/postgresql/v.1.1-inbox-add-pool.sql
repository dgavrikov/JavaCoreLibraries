ALTER TABLE IF EXISTS inbox_events
    ADD COLUMN IF NOT EXISTS pool_name VARCHAR(64) DEFAULT 'DEFAULT' NOT NULL;

DROP INDEX IF EXISTS idx_inbox_recovery_processing;
CREATE INDEX idx_inbox_recovery_processing
    ON inbox_events (pool_name, next_execution_at, updated_at)
    WHERE status = 'PROCESSING';

DROP INDEX IF EXISTS idx_inbox_recovery_failed;
CREATE INDEX idx_inbox_recovery_failed
    ON inbox_events (pool_name, next_execution_at)
    WHERE status = 'FAILED';

CREATE INDEX IF NOT EXISTS idx_inbox_purge_historical
    ON inbox_events (updated_at)
    WHERE status = 'PROCESSED';