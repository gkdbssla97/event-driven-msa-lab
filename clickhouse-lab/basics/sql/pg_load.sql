-- PostgreSQL: 장치 이벤트 500만 건. 행 단위 저장, 기본 키는 유일성 보장, (device_id, ts) B-tree 인덱스.
DROP TABLE IF EXISTS device_events;
CREATE TABLE device_events (
    event_id      bigint PRIMARY KEY,
    tenant_id     int,
    device_id     bigint,
    ts            timestamp,
    state         text,
    cpu_pct       smallint,
    mem_pct       smallint,
    disk_pct      smallint,
    os            text,
    agent_version text,
    message       text
);
INSERT INTO device_events
SELECT
    n,
    CASE WHEN n % 10 < 4 THEN 1 ELSE 2 + n % 29 END,
    n % 60000 + 1,
    timestamp '2026-12-01 00:00:00' + (n / 60000) * interval '1 minute',
    (ARRAY['online','offline','degraded'])[1 + (n * 2654435761) % 3],
    (n * 7919) % 100,
    (n * 104729) % 100,
    (n * 1299709) % 100,
    (ARRAY['windows','linux','macos'])[1 + n % 3],
    (ARRAY['1.0.0','1.1.0','2.0.0'])[1 + n % 3],
    'heartbeat ok seq=' || (n % 1000)
FROM generate_series(1::bigint, 5000000::bigint) AS n;
CREATE INDEX device_events_device_ts ON device_events (device_id, ts);
VACUUM ANALYZE device_events;
