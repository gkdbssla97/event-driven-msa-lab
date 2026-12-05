#!/usr/bin/env bash
# 3샤드 ClickHouse 실험 러너.
# 각 쿼리를 3번 돌려 가장 빠른 실행의 지표(시간, 읽은 행, 메모리, 쿼리를 받은 샤드 수)를 system.query_log에서 뽑는다.
# 사용: docker compose up -d && ./run-experiments.sh   (스키마·데이터는 sql/01, 02를 먼저 넣어 둔다)
set -uo pipefail

NODE=clickhouse-lab-ch1-1
OUT="results/experiments-$(date +%Y%m%d-%H%M).md"
RUN="r$(date +%s)"   # query_log에 남은 이전 실행과 쿼리 ID가 겹치지 않게
mkdir -p results

ch() { docker exec -i "$NODE" clickhouse-client "$@"; }

# q <id> <설명> <sql>: 결과 한 줄과 지표를 표의 한 행으로 남긴다
q() {
  local id="${RUN}_$1" label="$2" sql="$3" result best="" rc=0
  for i in 1 2 3; do
    result=$(ch --query_id "${id}_$i" --format TSV -q "$sql" 2>&1); rc=$?
  done
  if [[ $rc -ne 0 ]]; then
    local code
    code=$(echo "$result" | grep -o -E '\(([A-Z_]+)\)' | tail -1)
    echo "| $label | 오류 $code | - | - | - | - | - |" >> "$OUT"
    return
  fi
  result=$(echo "$result" | head -1 | tr '\t' ' ')
  ch -q "SYSTEM FLUSH LOGS ON CLUSTER lab" >/dev/null 2>&1
  best=$(ch --format TSV -q "
    SELECT query_id FROM system.query_log
    WHERE query_id IN ('${id}_1','${id}_2','${id}_3') AND type = 'QueryFinish'
    ORDER BY query_duration_ms ASC LIMIT 1")
  ch --format TSV -q "
    SELECT
      query_duration_ms,
      read_rows,
      formatReadableSize(memory_usage),
      formatReadableSize(ProfileEvents['NetworkSendBytes']),
      (SELECT uniqExact(hostName()) FROM clusterAllReplicas('lab', system.query_log)
        WHERE initial_query_id = '$best' AND is_initial_query = 0 AND type = 'QueryFinish')
    FROM system.query_log WHERE query_id = '$best' AND type = 'QueryFinish'" |
  while IFS=$'\t' read -r ms rows mem sent shards; do
    echo "| $label | \`$result\` | ${ms}ms | $rows | $mem | $sent | $shards |" >> "$OUT"
  done
}

section() { printf '\n## %s\n\n%s\n\n| 쿼리 | 결과 | 시간 | 읽은 행 | 메모리 | 보낸 바이트 | 원격 샤드 |\n|---|---|---|---|---|---|---|\n' "$1" "$2" >> "$OUT"; }

{
  echo "# ClickHouse 3샤드 실험 결과 ($(date '+%Y-%m-%d %H:%M'))"
  echo
  echo "ClickHouse $(ch -q 'SELECT version()'), 샤드 3개(레플리카 1개씩). 각 쿼리는 3번 실행해 가장 빠른 실행의 지표."
  echo "'원격 샤드'는 initiator(ch1)가 서브쿼리를 보낸 다른 노드 수다. ch1 자신의 샤드는 같은 프로세스에서 실행되어 세지 않는다."
  echo "'보낸 바이트'는 initiator가 네트워크로 보낸 양(GLOBAL JOIN의 오른쪽 테이블 전송 포함)."
  echo
  echo "### 데이터"
  echo
  echo '```'
  ch -q "SELECT 'devices(tenant 샤딩)', count() FROM lab.devices UNION ALL SELECT 'devices_rand(rand 샤딩)', count() FROM lab.devices_rand UNION ALL SELECT 'device_status', count() FROM lab.device_status UNION ALL SELECT 'device_latest(MV 행)', count() FROM lab.device_latest UNION ALL SELECT 'distinct devices', uniqExact(device_id) FROM lab.devices"
  echo
  echo "샤드별 상태 이벤트 수(테넌트 1이 장치의 40%):"
  ch -q "SELECT _shard_num AS shard, count() AS rows, countIf(tenant_id = 1) AS tenant1_rows FROM lab.device_status GROUP BY shard ORDER BY shard"
  echo '```'
} > "$OUT"

T=7   # 작은 테넌트 하나

# E1. 샤드 가지치기
section "E1. 테넌트 하나를 조회할 때 샤드 몇 개가 일하나" \
  "Distributed는 샤딩 키를 알아도 기본값(optimize_skip_unused_shards=0)에서는 모든 샤드에 쿼리를 보낸다."
q e1a "tenant=$T, skip_unused_shards=0" "SELECT count() FROM lab.device_status WHERE tenant_id = $T SETTINGS optimize_skip_unused_shards = 0"
q e1b "tenant=$T, skip_unused_shards=1" "SELECT count() FROM lab.device_status WHERE tenant_id = $T SETTINGS optimize_skip_unused_shards = 1"

# E2. 장치별 최신 상태
section "E2. 장치별 최신 상태를 가져오는 방법 비교 (tenant=$T)" \
  "결과는 count와 (장치, 상태) 체크섬. 세 방법의 결과가 같아야 한다."
q e2a "argMax (원본 이벤트)" "SELECT count(), sum(cityHash64(device_id, s)) FROM (SELECT device_id, argMax(state, ts) AS s FROM lab.device_status WHERE tenant_id = $T GROUP BY device_id)"
q e2b "ORDER BY ... LIMIT 1 BY" "SELECT count(), sum(cityHash64(device_id, s)) FROM (SELECT device_id, state AS s FROM lab.device_status WHERE tenant_id = $T ORDER BY device_id, ts DESC LIMIT 1 BY device_id)"
q e2c "MV + argMaxMerge" "SELECT count(), sum(cityHash64(device_id, s)) FROM (SELECT device_id, argMaxMerge(state) AS s FROM lab.device_latest WHERE tenant_id = $T GROUP BY device_id)"
q e2d "MV를 GROUP BY 없이 읽음(함정)" "SELECT count() FROM lab.device_latest WHERE tenant_id = $T"
q e2e "argMax (원본, 전체 테넌트)" "SELECT count() FROM (SELECT device_id, argMax(state, ts) FROM lab.device_status GROUP BY device_id)"
q e2f "MV + argMaxMerge (전체 테넌트)" "SELECT count() FROM (SELECT device_id, argMaxMerge(state) FROM lab.device_latest GROUP BY device_id)"

# E3. ReplacingMergeTree + FINAL은 샤드 안에서만 중복을 지운다
ch -q "OPTIMIZE TABLE lab.devices_rand_local ON CLUSTER lab FINAL" >/dev/null 2>&1
ch -q "OPTIMIZE TABLE lab.devices_local ON CLUSTER lab FINAL" >/dev/null 2>&1
section "E3. ReplacingMergeTree와 FINAL은 샤드를 넘어 중복을 지우지 못한다" \
  "장치는 6만 대, 그중 1만 2천 대가 2.0.0으로 업그레이드됐다. 두 테이블 모두 OPTIMIZE FINAL로 머지를 끝낸 뒤."
q e3a "tenant 샤딩, FINAL 행 수" "SELECT count() FROM lab.devices FINAL"
q e3b "rand 샤딩, FINAL 행 수" "SELECT count() FROM lab.devices_rand FINAL"
q e3c "rand 샤딩, FINAL, 1.0.0으로 보이는 장치" "SELECT countIf(agent_version = '1.0.0') FROM lab.devices_rand FINAL"
q e3d "rand 샤딩, argMax(최신 버전)" "SELECT count(), countIf(v = '2.0.0') FROM (SELECT device_id, argMax(agent_version, updated_at) AS v FROM lab.devices_rand GROUP BY device_id)"

# E4. 분산 JOIN
EXPECTED=$(ch -q "SELECT uniqExact(device_id) FROM lab.device_status WHERE tenant_id = $T")
section "E4. 샤딩 기준이 다른 테이블과 JOIN할 때 (tenant=$T, 정답 장치 수 $EXPECTED)" \
  "왼쪽은 tenant로 샤딩된 상태 이벤트(Distributed). 오른쪽 장치 정보를 어떻게 붙이느냐에 따라 결과와 비용이 달라진다. 결과는 JOIN된 장치 수."
q e4a "오른쪽 rand 샤딩 _local (GLOBAL 없음)" "SELECT uniqExact(s.device_id) FROM lab.device_status AS s INNER JOIN lab.devices_rand_local AS d ON s.device_id = d.device_id WHERE s.tenant_id = $T"
q e4b "오른쪽 rand 샤딩 Distributed (GLOBAL 없음)" "SELECT uniqExact(s.device_id) FROM lab.device_status AS s INNER JOIN lab.devices_rand AS d ON s.device_id = d.device_id WHERE s.tenant_id = $T"
q e4c "GLOBAL JOIN, 오른쪽 테이블 전체" "SELECT uniqExact(s.device_id) FROM lab.device_status AS s GLOBAL INNER JOIN lab.devices_rand AS d ON s.device_id = d.device_id WHERE s.tenant_id = $T"
q e4d "GLOBAL JOIN, 오른쪽을 테넌트로 먼저 거름" "SELECT uniqExact(s.device_id) FROM lab.device_status AS s GLOBAL INNER JOIN (SELECT device_id FROM lab.devices_rand WHERE tenant_id = $T) AS d ON s.device_id = d.device_id WHERE s.tenant_id = $T"
q e4e "같은 키로 샤딩한 _local (co-location, GLOBAL 없음)" "SELECT uniqExact(s.device_id) FROM lab.device_status AS s INNER JOIN lab.devices_local AS d ON s.device_id = d.device_id WHERE s.tenant_id = $T"

# E5. MV는 만든 뒤에 들어온 INSERT만 본다
# 본 테이블의 MV를 건드리지 않도록 E5 전용 원본 테이블을 따로 만든다.
# MV는 장치별 이벤트 수를 집계한다: 놓친 과거 데이터가 숫자로 바로 드러난다.
BOUNDARY="2026-12-02 00:00:00"
ch --multiquery -q "
  DROP VIEW IF EXISTS lab.e5_count_mv ON CLUSTER lab SYNC;
  DROP TABLE IF EXISTS lab.e5_count_local ON CLUSTER lab SYNC;
  DROP TABLE IF EXISTS lab.e5_status ON CLUSTER lab SYNC;
  DROP TABLE IF EXISTS lab.e5_status_local ON CLUSTER lab SYNC;
  CREATE TABLE lab.e5_status_local ON CLUSTER lab AS lab.device_status_local ENGINE = MergeTree ORDER BY (tenant_id, device_id, ts);
  CREATE TABLE lab.e5_status ON CLUSTER lab AS lab.e5_status_local ENGINE = Distributed(lab, lab, e5_status_local, cityHash64(tenant_id));
  SET distributed_foreground_insert = 1;
  INSERT INTO lab.e5_status SELECT * FROM lab.device_status;
  CREATE TABLE lab.e5_count_local ON CLUSTER lab (tenant_id UInt32, device_id UInt64, events AggregateFunction(count))
    ENGINE = AggregatingMergeTree ORDER BY (tenant_id, device_id);
  CREATE MATERIALIZED VIEW lab.e5_count_mv ON CLUSTER lab TO lab.e5_count_local AS
    SELECT tenant_id, device_id, countState() AS events FROM lab.e5_status_local GROUP BY tenant_id, device_id;" >/dev/null 2>&1
MVQ="SELECT uniqExact(device_id), countMerge(events) FROM clusterAllReplicas('lab', lab.e5_count_local)"
RAWQ="SELECT uniqExact(device_id), count() FROM lab.e5_status"
section "E5. 데이터가 있는 테이블에 MV를 나중에 붙이면" \
  "MV는 INSERT 트리거라 만들기 전의 데이터를 보지 못한다. 이벤트 300만 건이 있는 테이블에 '장치별 이벤트 수' MV를 만들고, 새 이벤트 6만 건을 넣은 뒤, 기존 데이터를 샤드마다 백필한다. 결과는 (장치 수, 이벤트 수)."
q e5a "MV 생성 직후 (MV)" "$MVQ"
ch --multiquery -q "SET distributed_foreground_insert = 1; INSERT INTO lab.e5_status SELECT if(number % 10 < 4, 1, 2 + number % 29), number + 1, toDateTime('$BOUNDARY'), 'online', 1 FROM numbers(60000);" >/dev/null 2>&1
q e5b "새 INSERT 뒤 (원본, 정답)" "$RAWQ"
q e5c "새 INSERT 뒤 (MV)" "$MVQ"
for node in clickhouse-lab-ch1-1 clickhouse-lab-ch2-1 clickhouse-lab-ch3-1; do
  docker exec -i "$node" clickhouse-client -q "
    INSERT INTO lab.e5_count_local
    SELECT tenant_id, device_id, countState() FROM lab.e5_status_local
    WHERE ts < toDateTime('$BOUNDARY') GROUP BY tenant_id, device_id" >/dev/null 2>&1
done
q e5d "샤드마다 MV 생성 전 데이터를 백필한 뒤 (MV)" "$MVQ"
ch --multiquery -q "
  DROP VIEW IF EXISTS lab.e5_count_mv ON CLUSTER lab SYNC;
  DROP TABLE IF EXISTS lab.e5_count_local ON CLUSTER lab SYNC;
  DROP TABLE IF EXISTS lab.e5_status ON CLUSTER lab SYNC;
  DROP TABLE IF EXISTS lab.e5_status_local ON CLUSTER lab SYNC;" >/dev/null 2>&1

echo "결과: $OUT"
