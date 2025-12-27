CREATE DATABASE IF NOT EXISTS raw;
CREATE DATABASE IF NOT EXISTS stg;
CREATE DATABASE IF NOT EXISTS dm;

-- RAW events: данные "как есть" из CSV
CREATE TABLE IF NOT EXISTS raw.events_raw
(
    event_id    UInt64,
    event_ts    Nullable(DateTime),
    user_id     UInt64,
    merchant_id UInt64,
    event_type  LowCardinality(String),
    amount      String,
    updated_at  DateTime
)
ENGINE = MergeTree
PARTITION BY toDate(updated_at)
ORDER BY (event_id, updated_at);

-- RAW users
CREATE TABLE IF NOT EXISTS raw.users_raw
(
    user_id    UInt64,
    city       String,
    created_at DateTime
)
ENGINE = MergeTree
PARTITION BY toDate(created_at)
ORDER BY (user_id);