-- Tags: no-fasttest
-- The fast-test build has no Kafka engine.

CREATE TABLE paused_shared (k UInt64) ENGINE = Kafka('127.0.0.1:9092', 't', 'g', 'CSV')
    SETTINGS kafka_num_consumers = 0;
CREATE TABLE paused_per_consumer (k UInt64) ENGINE = Kafka('127.0.0.1:9092', 't', 'g', 'CSV')
    SETTINGS kafka_num_consumers = 0, kafka_thread_per_consumer = 1;

CREATE MATERIALIZED VIEW mv_shared ENGINE = Memory AS SELECT k FROM paused_shared;
CREATE MATERIALIZED VIEW mv_per_consumer ENGINE = Memory AS SELECT k FROM paused_per_consumer;

-- Inspect the tasks themselves, including delayed retries, rather than waiting for a background exception.
SELECT count() FROM system.background_schedule_pool
WHERE pool = 'message_broker' AND database = currentDatabase() AND table IN ('paused_shared', 'paused_per_consumer');

DROP VIEW mv_shared;
DROP VIEW mv_per_consumer;

-- With no view attached, the absence of consumers must itself prevent a direct read.
SELECT * FROM paused_shared SETTINGS stream_like_engine_allow_direct_select = 1; -- { serverError QUERY_NOT_ALLOWED }
SELECT * FROM paused_per_consumer SETTINGS stream_like_engine_allow_direct_select = 1; -- { serverError QUERY_NOT_ALLOWED }

DROP TABLE paused_shared;
DROP TABLE paused_per_consumer;

-- Positive control: without views the tasks are scheduled but never need to poll a broker.
CREATE TABLE active_shared (k UInt64) ENGINE = Kafka('127.0.0.1:9092', 't', 'g', 'CSV')
    SETTINGS kafka_num_consumers = 2;
CREATE TABLE active_per_consumer (k UInt64) ENGINE = Kafka('127.0.0.1:9092', 't', 'g', 'CSV')
    SETTINGS kafka_num_consumers = 2, kafka_thread_per_consumer = 1;

SELECT table, count() FROM system.background_schedule_pool
WHERE pool = 'message_broker' AND database = currentDatabase() AND table IN ('active_shared', 'active_per_consumer')
GROUP BY table ORDER BY table;

DROP TABLE active_shared;
DROP TABLE active_per_consumer;
