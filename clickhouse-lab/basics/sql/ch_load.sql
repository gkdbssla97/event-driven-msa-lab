-- ClickHouse: 같은 데이터 500만 건. 컬럼 단위 저장(MergeTree), 정렬 키 (device_id, ts), 기본 키는 유일성 없음.
DROP TABLE IF EXISTS device_events;
CREATE TABLE device_events (
    event_id      UInt64,
    tenant_id     UInt32,
    device_id     UInt64,
    ts            DateTime,
    state         LowCardinality(String),
    cpu_pct       UInt8,
    mem_pct       UInt8,
    disk_pct      UInt8,
    os            LowCardinality(String),
    agent_version LowCardinality(String),
    message       String
)
ENGINE = MergeTree
ORDER BY (device_id, ts);
INSERT INTO device_events
SELECT
    n,
    if(n % 10 < 4, 1, 2 + n % 29),
    n % 60000 + 1,
    toDateTime('2026-12-01 00:00:00') + intDiv(n, 60000) * 60,
    ['online','offline','degraded'][1 + (n * 2654435761) % 3],
    (n * 7919) % 100,
    (n * 104729) % 100,
    (n * 1299709) % 100,
    ['windows','linux','macos'][1 + n % 3],
    ['1.0.0','1.1.0','2.0.0'][1 + n % 3],
    concat('heartbeat ok seq=', toString(n % 1000))
FROM (SELECT number + 1 AS n FROM numbers(5000000));
OPTIMIZE TABLE device_events FINAL;
