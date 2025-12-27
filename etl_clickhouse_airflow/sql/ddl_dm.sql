-- DM витрина по merchant_id и дате
CREATE TABLE IF NOT EXISTS dm.merchant_daily
(
    event_date          Date,
    merchant_id         UInt64,
    city                String,
    events_open         UInt64,
    events_add_to_cart  UInt64,
    events_purchase     UInt64,
    purchase_amount_sum Float64,
    conversion_rate     Float64
)
ENGINE = MergeTree
PARTITION BY event_date
ORDER BY (event_date, merchant_id, city);