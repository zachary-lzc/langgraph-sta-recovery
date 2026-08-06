CREATE TABLE IF NOT EXISTS langgraph_sta_recovery_execution (
    idempotency_key VARCHAR(191) PRIMARY KEY,
    exception_id VARCHAR(64) NOT NULL,
    proposal_version INT NOT NULL,
    snapshot_hash CHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL,
    result_json JSON NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

