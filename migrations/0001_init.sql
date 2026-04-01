CREATE TABLE IF NOT EXISTS channels (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_kind TEXT NOT NULL,
    external_id TEXT NOT NULL,
    label TEXT NOT NULL,
    feed_url TEXT,
    active INTEGER NOT NULL DEFAULT 1,
    poll_interval_seconds INTEGER NOT NULL,
    last_polled_at TEXT,
    last_successful_poll_at TEXT,
    last_seen_published_at TEXT,
    last_error_at TEXT,
    last_error_message TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(source_kind, external_id)
);

CREATE TABLE IF NOT EXISTS videos (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id INTEGER NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    external_id TEXT NOT NULL,
    url TEXT NOT NULL,
    title TEXT NOT NULL,
    description TEXT,
    published_at TEXT NOT NULL,
    duration_seconds INTEGER,
    thumbnail_url TEXT,
    ingested_at TEXT NOT NULL,
    first_seen_at TEXT NOT NULL,
    last_processed_at TEXT,
    last_error_message TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(channel_id, external_id)
);

CREATE TABLE IF NOT EXISTS video_processing_state (
    video_id INTEGER PRIMARY KEY REFERENCES videos(id) ON DELETE CASCADE,
    state TEXT NOT NULL,
    stage TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    locked_by TEXT,
    locked_at TEXT,
    next_retry_at TEXT,
    last_error_at TEXT,
    last_error_message TEXT,
    started_at TEXT,
    completed_at TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_type TEXT NOT NULL,
    entity_type TEXT NOT NULL,
    entity_id INTEGER NOT NULL,
    status TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 100,
    scheduled_at TEXT NOT NULL,
    available_at TEXT NOT NULL,
    leased_at TEXT,
    lease_expires_at TEXT,
    worker_id TEXT,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 5,
    idempotency_key TEXT NOT NULL,
    payload_json TEXT,
    last_error_message TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(job_type, idempotency_key)
);

CREATE TABLE IF NOT EXISTS frame_candidates (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    video_id INTEGER NOT NULL REFERENCES videos(id) ON DELETE CASCADE,
    pass_kind TEXT NOT NULL,
    timestamp_ms INTEGER NOT NULL,
    frame_path TEXT NOT NULL,
    frame_hash TEXT,
    selection_reason TEXT NOT NULL,
    ocr_requested INTEGER NOT NULL DEFAULT 1,
    ocr_completed_at TEXT,
    created_at TEXT NOT NULL,
    UNIQUE(video_id, pass_kind, timestamp_ms)
);

CREATE TABLE IF NOT EXISTS ocr_observations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    candidate_id INTEGER NOT NULL REFERENCES frame_candidates(id) ON DELETE CASCADE,
    engine TEXT NOT NULL,
    variant TEXT NOT NULL,
    raw_text TEXT NOT NULL,
    normalized_text TEXT,
    mean_confidence REAL,
    token_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS detected_codes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    video_id INTEGER NOT NULL REFERENCES videos(id) ON DELETE CASCADE,
    candidate_id INTEGER REFERENCES frame_candidates(id) ON DELETE SET NULL,
    raw_code TEXT NOT NULL,
    normalized_code TEXT NOT NULL,
    dedupe_code TEXT NOT NULL,
    code_family TEXT NOT NULL,
    matched_pattern TEXT NOT NULL,
    confidence_score REAL NOT NULL,
    occurrence_count INTEGER NOT NULL DEFAULT 1,
    first_seen_ms INTEGER NOT NULL,
    last_seen_ms INTEGER NOT NULL,
    time_bucket INTEGER NOT NULL,
    status TEXT NOT NULL,
    evidence_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(video_id, normalized_code, time_bucket)
);

CREATE TABLE IF NOT EXISTS notifications (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    detected_code_id INTEGER NOT NULL REFERENCES detected_codes(id) ON DELETE CASCADE,
    channel TEXT NOT NULL,
    dedupe_key TEXT NOT NULL,
    status TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    last_attempt_at TEXT,
    next_retry_at TEXT,
    response_code INTEGER,
    response_body TEXT,
    payload_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    sent_at TEXT,
    UNIQUE(channel, dedupe_key)
);

CREATE INDEX IF NOT EXISTS idx_channels_active_poll ON channels(active, last_polled_at);
CREATE INDEX IF NOT EXISTS idx_videos_channel_published ON videos(channel_id, published_at DESC);
CREATE INDEX IF NOT EXISTS idx_jobs_ready ON jobs(status, available_at, priority);
CREATE INDEX IF NOT EXISTS idx_jobs_lease_expires_at ON jobs(lease_expires_at);
CREATE INDEX IF NOT EXISTS idx_frame_candidates_video_ocr ON frame_candidates(video_id, ocr_requested, ocr_completed_at);
CREATE INDEX IF NOT EXISTS idx_ocr_observations_candidate ON ocr_observations(candidate_id);
CREATE INDEX IF NOT EXISTS idx_detected_codes_lookup ON detected_codes(video_id, normalized_code, time_bucket);
CREATE INDEX IF NOT EXISTS idx_notifications_status_retry ON notifications(status, next_retry_at);
