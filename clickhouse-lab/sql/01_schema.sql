-- 멀티테넌트 장치 인벤토리 실험 스키마
-- 모든 테이블은 "각 샤드의 _local(실제 데이터) + 그 위의 Distributed(라우팅)" 쌍이다.

CREATE DATABASE IF NOT EXISTS lab ON CLUSTER lab;

-- 1) 장치 정보(하드웨어 사양 등). 드물게 바뀌고, 같은 장치의 새 버전이 들어오면 updated_at이 큰 쪽만 남기고 싶다.
CREATE TABLE IF NOT EXISTS lab.devices_local ON CLUSTER lab
(
    tenant_id     UInt32,
    device_id     UInt64,
    os            LowCardinality(String),
    cpu_cores     UInt8,
    memory_mb     UInt32,
    agent_version LowCardinality(String),
    updated_at    DateTime
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (tenant_id, device_id);

-- 테넌트 기준으로 샤딩: 같은 테넌트(=같은 장치의 모든 버전)는 항상 같은 샤드에 간다
CREATE TABLE IF NOT EXISTS lab.devices ON CLUSTER lab AS lab.devices_local
ENGINE = Distributed(lab, lab, devices_local, cityHash64(tenant_id));

-- 같은 데이터를 rand()로 샤딩한 비교용 테이블: 같은 장치의 버전들이 서로 다른 샤드로 흩어질 수 있다
CREATE TABLE IF NOT EXISTS lab.devices_rand_local ON CLUSTER lab AS lab.devices_local
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (tenant_id, device_id);

CREATE TABLE IF NOT EXISTS lab.devices_rand ON CLUSTER lab AS lab.devices_rand_local
ENGINE = Distributed(lab, lab, devices_rand_local, rand());

-- 2) 장치 상태 이벤트. 자주 들어오고, 조회할 때는 장치별 최신값이 필요하다.
CREATE TABLE IF NOT EXISTS lab.device_status_local ON CLUSTER lab
(
    tenant_id UInt32,
    device_id UInt64,
    ts        DateTime,
    state     LowCardinality(String),
    cpu_pct   UInt8
)
ENGINE = MergeTree
ORDER BY (tenant_id, device_id, ts);

CREATE TABLE IF NOT EXISTS lab.device_status ON CLUSTER lab AS lab.device_status_local
ENGINE = Distributed(lab, lab, device_status_local, cityHash64(tenant_id));

-- 3) 장치별 최신 상태를 미리 집계하는 MV. 원본(_local)에 INSERT된 블록마다 각 샤드에서 실행된다.
CREATE TABLE IF NOT EXISTS lab.device_latest_local ON CLUSTER lab
(
    tenant_id UInt32,
    device_id UInt64,
    last_ts   SimpleAggregateFunction(max, DateTime),
    state     AggregateFunction(argMax, String, DateTime),
    cpu_pct   AggregateFunction(argMax, UInt8, DateTime)
)
ENGINE = AggregatingMergeTree
ORDER BY (tenant_id, device_id);

CREATE MATERIALIZED VIEW IF NOT EXISTS lab.device_latest_mv ON CLUSTER lab
TO lab.device_latest_local
AS SELECT
    tenant_id,
    device_id,
    max(ts)                           AS last_ts,
    argMaxState(toString(state), ts)  AS state,
    argMaxState(cpu_pct, ts)          AS cpu_pct
FROM lab.device_status_local
GROUP BY tenant_id, device_id;

CREATE TABLE IF NOT EXISTS lab.device_latest ON CLUSTER lab AS lab.device_latest_local
ENGINE = Distributed(lab, lab, device_latest_local, cityHash64(tenant_id));
