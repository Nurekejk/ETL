CREATE TABLE IF NOT EXISTS stg.events
(
    event_id    UInt64,
    event_ts    DateTime,
    user_id     UInt64,
    merchant_id UInt64,
    event_type  LowCardinality(String),
    amount      Float64,
    updated_at  DateTime
)
ENGINE = MergeTree
PARTITION BY toDate(event_ts)
ORDER BY (event_id);

CREATE TABLE IF NOT EXISTS stg.users
(
    user_id    UInt64,
    city       String,
    created_at DateTime
)
ENGINE = MergeTree
PARTITION BY toDate(created_at)
ORDER BY (user_id);