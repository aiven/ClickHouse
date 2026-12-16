-- Tags: no-fasttest
-- no-fasttest: `encrypt` needs OpenSSL.

-- Secret arguments (e.g. encryption keys) must be masked in `system.mutations.command`
-- and in the server log lines that print mutation commands, matching `system.query_log.query`.

SET mutations_sync = 0;

DROP TABLE IF EXISTS t_mut_mask SYNC;
DROP TABLE IF EXISTS t_mut_mask_rep SYNC;
DROP TABLE IF EXISTS t_mut_mask_lwu SYNC;

CREATE TABLE t_mut_mask (id UInt64, payload String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_mut_mask SELECT number, '' FROM numbers(5);

ALTER TABLE t_mut_mask
    UPDATE payload = hex(encrypt('aes-128-ecb', toString(id), 'TOPSECRET-key-16'))
    WHERE id < 5;

-- A command without secrets is rendered exactly as before.
ALTER TABLE t_mut_mask UPDATE payload = concat('x', toString(id)) WHERE `id` = 3;

SELECT 'MergeTree', countIf(command LIKE '%TOPSECRET%'), countIf(command LIKE '%[HIDDEN]%')
FROM system.mutations
WHERE database = currentDatabase() AND table = 't_mut_mask';

SELECT command
FROM system.mutations
WHERE database = currentDatabase() AND table = 't_mut_mask' AND command NOT LIKE '%[HIDDEN]%';

-- `KILL MUTATION` parses `system.mutations.command` back; the masked text must stay parseable.
KILL MUTATION WHERE database = currentDatabase() AND table = 't_mut_mask' FORMAT Null;

CREATE TABLE t_mut_mask_rep (id UInt64, payload String)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_mut_mask_rep', '1') ORDER BY id;
INSERT INTO t_mut_mask_rep SELECT number, '' FROM numbers(5);

ALTER TABLE t_mut_mask_rep
    UPDATE payload = hex(encrypt('aes-128-ecb', toString(id), 'TOPSECRET-key-16'))
    WHERE id < 5
    SETTINGS mutations_sync = 2;

SELECT 'ReplicatedMergeTree', countIf(command LIKE '%TOPSECRET%'), countIf(command LIKE '%[HIDDEN]%')
FROM system.mutations
WHERE database = currentDatabase() AND table = 't_mut_mask_rep';

CREATE TABLE t_mut_mask_lwu (id UInt64, payload String) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO t_mut_mask_lwu SELECT number, '' FROM numbers(5);

UPDATE t_mut_mask_lwu SET payload = hex(encrypt('aes-128-ecb', toString(id), 'TOPSECRET-key-16')) WHERE id < 5
SETTINGS enable_lightweight_update = 1;

SET max_rows_to_read = 0; -- system.text_log can be really big
SYSTEM FLUSH LOGS text_log;

SELECT 'mutate log', countIf(message LIKE '%TOPSECRET%'), countIf(message LIKE '%[HIDDEN]%')
FROM system.text_log
WHERE event_date >= yesterday() AND event_time >= now() - 600
    AND message LIKE 'Mutating part % with mutation commands from %'
    AND logger_name LIKE concat(
        (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 't_mut_mask_rep'), '::%');

SELECT 'lightweight update log', countIf(message LIKE '%TOPSECRET%'), countIf(message LIKE '%[HIDDEN]%')
FROM system.text_log
WHERE event_date >= yesterday() AND event_time >= now() - 600
    AND message LIKE 'Executing lightweight update with commands: %'
    AND logger_name LIKE concat(currentDatabase(), '.t_mut_mask_lwu %');

DROP TABLE t_mut_mask SYNC;
DROP TABLE t_mut_mask_rep SYNC;
DROP TABLE t_mut_mask_lwu SYNC;
