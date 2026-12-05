-- 가짜 데이터. 테넌트 30개, 장치 60,000대, 상태 이벤트 300만 건.
-- 테넌트 1은 장치의 40%를 가진 큰 테넌트(쏠림 확인용).
-- Distributed에 INSERT하고, 샤드로 보내는 작업이 끝날 때까지 기다린다(distributed_foreground_insert).

SET distributed_foreground_insert = 1;

-- 장치 정보 1차 버전
INSERT INTO lab.devices
SELECT
    if(number % 10 < 4, 1, 2 + number % 29)                     AS tenant_id,
    number + 1                                                  AS device_id,
    ['windows', 'linux', 'macos'][1 + number % 3]               AS os,
    [2, 4, 8, 16][1 + number % 4]                               AS cpu_cores,
    [4096, 8192, 16384, 32768][1 + number % 4]                  AS memory_mb,
    '1.0.0'                                                     AS agent_version,
    toDateTime('2026-11-01 00:00:00')                           AS updated_at
FROM numbers(60000);

-- 장치 20%가 업그레이드된 2차 버전(별도 INSERT라 다른 파트가 된다 → 머지 전까지 두 버전이 공존)
INSERT INTO lab.devices
SELECT
    if(number % 10 < 4, 1, 2 + number % 29), number + 1,
    ['windows', 'linux', 'macos'][1 + number % 3],
    32, 65536, '2.0.0',
    toDateTime('2026-12-01 00:00:00')
FROM numbers(60000) WHERE number % 5 = 0;

-- 같은 두 INSERT를 rand() 샤딩 테이블에도
INSERT INTO lab.devices_rand
SELECT
    if(number % 10 < 4, 1, 2 + number % 29), number + 1,
    ['windows', 'linux', 'macos'][1 + number % 3],
    [2, 4, 8, 16][1 + number % 4], [4096, 8192, 16384, 32768][1 + number % 4],
    '1.0.0', toDateTime('2026-11-01 00:00:00')
FROM numbers(60000);

INSERT INTO lab.devices_rand
SELECT
    if(number % 10 < 4, 1, 2 + number % 29), number + 1,
    ['windows', 'linux', 'macos'][1 + number % 3],
    32, 65536, '2.0.0', toDateTime('2026-12-01 00:00:00')
FROM numbers(60000) WHERE number % 5 = 0;

-- 상태 이벤트: 장치당 50건, 10번에 나눠 INSERT(MV는 INSERT 블록마다 돈다)
INSERT INTO lab.device_status
SELECT
    if(d % 10 < 4, 1, 2 + d % 29)                                   AS tenant_id,
    d + 1                                                           AS device_id,
    toDateTime('2026-12-01 00:00:00') + intDiv(number, 60000) * 60 AS ts,
    ['online', 'offline', 'degraded'][1 + cityHash64(number) % 3]   AS state,
    cityHash64(number, 1) % 100                                     AS cpu_pct
FROM (SELECT number, number % 60000 AS d FROM numbers(0, 300000));

INSERT INTO lab.device_status
SELECT if(d % 10 < 4, 1, 2 + d % 29), d + 1,
       toDateTime('2026-12-01 00:00:00') + intDiv(number, 60000) * 60,
       ['online', 'offline', 'degraded'][1 + cityHash64(number) % 3], cityHash64(number, 1) % 100
FROM (SELECT number, number % 60000 AS d FROM numbers(300000, 2700000));
