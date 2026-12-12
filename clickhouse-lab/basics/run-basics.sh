#!/usr/bin/env bash
# PostgreSQL과 ClickHouse에 같은 장치 이벤트 500만 건을 넣고 차이를 잰다.
# 사용: docker compose up -d → sql/pg_load.sql, sql/ch_load.sql 적재 → ./run-basics.sh
# 각 조회는 3번 실행해 가장 빠른 값을 쓴다. PostgreSQL은 EXPLAIN (ANALYZE, BUFFERS),
# ClickHouse는 system.query_log에서 시간과 읽은 양을 가져온다.
set -uo pipefail
cd "$(dirname "$0")"

OUT="results/basics-$(date +%Y%m%d-%H%M).md"
RUN="b$(date +%s)"
mkdir -p results

pg() { docker compose exec -T postgres psql -U postgres -d lab -tA -v ON_ERROR_STOP=1 "$@"; }
ch() { docker compose exec -T clickhouse clickhouse-client "$@"; }

# pg_explain <sql>: "실행시간ms 읽은바이트 최상위노드종류"
pg_explain() {
  local best=""
  for i in 1 2 3; do
    pg -c "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) $1" | python3 -c '
import sys, json
p = json.load(sys.stdin)[0]
def scan(n):
    while n.get("Plans") and n["Node Type"] not in ("Seq Scan", "Index Scan", "Index Only Scan", "Bitmap Heap Scan"):
        n = n["Plans"][0]
    return n["Node Type"]
top = p["Plan"]
blocks = top.get("Shared Hit Blocks", 0) + top.get("Shared Read Blocks", 0)
print(round(p["Execution Time"], 1), blocks * 8192, scan(top))'
  done | sort -n | head -1
}

# ch_metric <id> <sql>: "시간ms 읽은행 읽은바이트"
ch_metric() {
  for i in 1 2 3; do ch --query_id "${RUN}_$1_$i" --format Null -q "$2"; done
  ch -q "SYSTEM FLUSH LOGS" >/dev/null
  ch --format TSV -q "
    SELECT query_duration_ms, read_rows, read_bytes FROM system.query_log
    WHERE query_id LIKE '${RUN}_$1_%' AND type = 'QueryFinish'
    ORDER BY query_duration_ms LIMIT 1"
}

size() { python3 -c "import sys; n=float(sys.argv[1]); u=['B','KiB','MiB','GiB']; i=0
while n>=1024 and i<3: n/=1024; i+=1
print(f'{n:.1f} {u[i]}')" "$1"; }

{
  echo "# PostgreSQL vs ClickHouse 기초 비교 ($(date '+%Y-%m-%d %H:%M'))"
  echo
  echo "- PostgreSQL $(pg -c 'SHOW server_version'), shared_buffers 256MB, 병렬 워커 2"
  echo "- ClickHouse $(ch -q 'SELECT version()')"
  echo "- 같은 장치 이벤트 500만 건, 컬럼 11개. 두 컨테이너 모두 메모리 상한 1.5GB"
  echo "- 조회는 3번 실행해 가장 빠른 값. PostgreSQL의 읽은 양은 버퍼 블록 수 × 8KB"
} > "$OUT"

# 1. 집계
Q1="SELECT state, avg(cpu_pct), count(*) FROM device_events GROUP BY state"
read -r pg_ms pg_bytes pg_node <<< "$(pg_explain "$Q1")"
read -r ch_ms ch_rows ch_bytes <<< "$(ch_metric q1 "$Q1")"
cat >> "$OUT" <<EOF

## 1. 집계: 상태별 평균 CPU (500만 건 전체)

\`$Q1\`

| | 시간 | 읽은 양 | 방식 |
|---|---|---|---|
| PostgreSQL | ${pg_ms}ms | $(size "$pg_bytes") | $pg_node (행 전체) |
| ClickHouse | ${ch_ms}ms | $(size "$ch_bytes") | state, cpu_pct 두 컬럼만 |
EOF

# 2. 저장 크기
pg_table=$(pg -c "SELECT pg_relation_size('device_events')")
pg_index=$(pg -c "SELECT pg_indexes_size('device_events')")
ch_comp=$(ch -q "SELECT sum(data_compressed_bytes) FROM system.columns WHERE database = currentDatabase() AND table = 'device_events'")
ch_raw=$(ch -q "SELECT sum(data_uncompressed_bytes) FROM system.columns WHERE database = currentDatabase() AND table = 'device_events'")
{
  echo
  echo "## 2. 같은 데이터의 저장 크기"
  echo
  echo "| | 크기 |"
  echo "|---|---|"
  echo "| PostgreSQL 테이블 | $(size "$pg_table") |"
  echo "| PostgreSQL 인덱스 (기본 키 + (device_id, ts)) | $(size "$pg_index") |"
  echo "| ClickHouse 압축 전 | $(size "$ch_raw") |"
  echo "| ClickHouse 압축 후 | $(size "$ch_comp") |"
  echo
  echo "ClickHouse 컬럼별 (압축 후 / 압축 전):"
  echo
  echo '```'
  ch -q "SELECT name, formatReadableSize(data_compressed_bytes) AS compressed, formatReadableSize(data_uncompressed_bytes) AS raw, round(data_uncompressed_bytes / data_compressed_bytes, 1) AS ratio FROM system.columns WHERE database = currentDatabase() AND table = 'device_events' ORDER BY data_compressed_bytes DESC"
  echo '```'
} >> "$OUT"

# 3. INSERT: 한 행씩 1,000번 vs 1,000행 한 번
pg -q -c "DROP TABLE IF EXISTS ins_test; CREATE TABLE ins_test (LIKE device_events INCLUDING ALL);" >/dev/null
ch --multiquery -q "DROP TABLE IF EXISTS ins_test; CREATE TABLE ins_test AS device_events ENGINE = MergeTree ORDER BY (device_id, ts); SYSTEM STOP MERGES ins_test;" >/dev/null
ROWS_SQL=$(python3 -c '
for n in range(1, 1001):
    print(f"INSERT INTO ins_test VALUES ({n}, 1, {n}, {chr(39)}2026-12-01 00:00:00{chr(39)}, {chr(39)}online{chr(39)}, 1, 1, 1, {chr(39)}linux{chr(39)}, {chr(39)}1.0.0{chr(39)}, {chr(39)}hb{chr(39)});")')
s=$(python3 -c 'import time; print(time.time())')
echo "$ROWS_SQL" | pg -q >/dev/null
pg_single=$(python3 -c "import time; print(round((time.time()-$s)*1000))")
s=$(python3 -c 'import time; print(time.time())')
echo "$ROWS_SQL" | ch --multiquery >/dev/null
ch_single=$(python3 -c "import time; print(round((time.time()-$s)*1000))")
ch_parts_single=$(ch -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'ins_test' AND active")
ch -q "SYSTEM START MERGES ins_test" >/dev/null
ch -q "OPTIMIZE TABLE ins_test FINAL" >/dev/null
ch_parts_merged=$(ch -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'ins_test' AND active")

BATCH_PG="INSERT INTO ins_test SELECT n, 1, n, timestamp '2026-12-01 00:00:00', 'online', 1, 1, 1, 'linux', '1.0.0', 'hb' FROM generate_series(1001, 2000) n;"
BATCH_CH="INSERT INTO ins_test SELECT number, 1, number, toDateTime('2026-12-01 00:00:00'), 'online', 1, 1, 1, 'linux', '1.0.0', 'hb' FROM numbers(1001, 1000);"
ch -q "SYSTEM STOP MERGES ins_test" >/dev/null
before=$(ch -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'ins_test' AND active")
s=$(python3 -c 'import time; print(time.time())'); pg -q -c "$BATCH_PG" >/dev/null; pg_batch=$(python3 -c "import time; print(round((time.time()-$s)*1000))")
s=$(python3 -c 'import time; print(time.time())'); ch -q "$BATCH_CH" >/dev/null; ch_batch=$(python3 -c "import time; print(round((time.time()-$s)*1000))")
after=$(ch -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'ins_test' AND active")
ch -q "SYSTEM START MERGES ins_test" >/dev/null
cat >> "$OUT" <<EOF

## 3. INSERT: 한 행씩 1,000번 vs 1,000행을 한 번에

ClickHouse는 백그라운드 머지를 잠시 멈추고 part 수를 셌다(머지가 돌면 금방 합쳐져 보이지 않는다). 시간은 클라이언트 왕복을 포함한 전체 시간.

| | 한 행씩 1,000번 | 1,000행 한 번 |
|---|---|---|
| PostgreSQL 시간 | ${pg_single}ms | ${pg_batch}ms |
| ClickHouse 시간 | ${ch_single}ms | ${ch_batch}ms |
| ClickHouse에 생긴 part | ${ch_parts_single}개 (OPTIMIZE FINAL 뒤 ${ch_parts_merged}개) | $((after - before))개 |
EOF

# 4. 같은 기본 키를 두 번 넣으면
pg_dup=$(pg -c "INSERT INTO device_events (event_id, tenant_id, device_id, ts, state) VALUES (1, 1, 2, '2026-12-01', 'online')" 2>&1 | grep -o 'duplicate key value violates unique constraint' | head -1)
ch -q "INSERT INTO device_events (event_id, tenant_id, device_id, ts, state) SELECT event_id, tenant_id, device_id, ts, state FROM device_events WHERE device_id = 2 AND ts = toDateTime('2026-12-01 00:00:00')" >/dev/null
ch_dup=$(ch -q "SELECT count() FROM device_events WHERE device_id = 2 AND ts = toDateTime('2026-12-01 00:00:00')")
cat >> "$OUT" <<EOF

## 4. 같은 기본 키(정렬 키)를 한 번 더 INSERT하면

| | 결과 |
|---|---|
| PostgreSQL (PRIMARY KEY event_id) | 거부: \`$pg_dup\` |
| ClickHouse (ORDER BY (device_id, ts)) | 받아 줌. 같은 (device_id, ts) 행이 ${ch_dup}개 |
EOF
ch -q "DELETE FROM device_events WHERE device_id = 2 AND ts = toDateTime('2026-12-01 00:00:00') AND mem_pct = 0 AND message = ''" >/dev/null

# 5. 키로 한 건 찾기
Q5="SELECT * FROM device_events WHERE device_id = 12345 AND ts = '2026-12-01 00:10:00'"
read -r pg5_ms pg5_bytes pg5_node <<< "$(pg_explain "$Q5")"
read -r ch5_ms ch5_rows ch5_bytes <<< "$(ch_metric q5 "SELECT * FROM device_events WHERE device_id = 12345 AND ts = toDateTime('2026-12-01 00:10:00')")"
cat >> "$OUT" <<EOF

## 5. 키로 한 건 찾기 (장치 하나의 한 시점)

| | 시간 | 읽은 양 | 방식 |
|---|---|---|---|
| PostgreSQL | ${pg5_ms}ms | $(size "$pg5_bytes") | $pg5_node (B-tree) |
| ClickHouse | ${ch5_ms}ms | ${ch5_rows}행, $(size "$ch5_bytes") | 희소 인덱스: 8,192행 묶음(granule) 단위로 읽음 |
EOF

# 6. UPDATE
s=$(python3 -c 'import time; print(time.time())')
pg_upd_rows=$(pg -c "WITH u AS (UPDATE device_events SET state = 'maintenance' WHERE device_id = 12345 RETURNING 1) SELECT count(*) FROM u")
pg_upd=$(python3 -c "import time; print(round((time.time()-$s)*1000))")
parts_before=$(ch -q "SELECT groupArray(name) FROM system.parts WHERE database = currentDatabase() AND table = 'device_events' AND active")
s=$(python3 -c 'import time; print(time.time())')
ch -q "ALTER TABLE device_events UPDATE state = 'maintenance' WHERE device_id = 12345" >/dev/null
ch_return=$(python3 -c "import time; print(round((time.time()-$s)*1000))")
ch_seen_now=$(ch -q "SELECT count() FROM device_events WHERE state = 'maintenance'")
until [[ "$(ch -q "SELECT min(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'device_events'")" == "1" ]]; do sleep 0.2; done
ch_done=$(python3 -c "import time; print(round((time.time()-$s)*1000))")
ch_seen_after=$(ch -q "SELECT count() FROM device_events WHERE state = 'maintenance'")
parts_after=$(ch -q "SELECT groupArray(name) FROM system.parts WHERE database = currentDatabase() AND table = 'device_events' AND active")
ch -q "SYSTEM FLUSH LOGS" >/dev/null
# 이 UPDATE가 만든 part만 본다. part 이름의 마지막 번호가 mutation 버전이다(4번의 정리용 DELETE도 mutation이라 섞이면 안 된다).
# size_in_bytes는 part 전체 크기라, 옛 part와 공유하는 파일까지 포함한다. 실제로 쓴 양은 ProfileEvents로 잰다.
mut_ver=$(ch -q "SELECT max(toUInt64(extract(mutation_id, '[0-9]+'))) FROM system.mutations WHERE database = currentDatabase() AND table = 'device_events' AND command LIKE '%UPDATE state%'")
mut_written=$(ch -q "SELECT formatReadableSize(sum(ProfileEvents['WriteBufferFromFileDescriptorWriteBytes'])) FROM system.part_log WHERE database = currentDatabase() AND table = 'device_events' AND event_type = 'MutatePart' AND part_name LIKE '%\\_${mut_ver}'")
# 가장 큰 part의 컬럼 파일 중 링크 수가 1이면 새로 쓴 파일, 2 이상이면 옛 part와 공유(하드 링크)하는 파일
big_path=$(ch -q "SELECT path FROM system.parts WHERE database = currentDatabase() AND table = 'device_events' AND active ORDER BY rows DESC LIMIT 1")
big_rows=$(ch -q "SELECT max(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'device_events' AND active")
links=$(docker compose exec -T clickhouse sh -c "cd $big_path && stat -c '%h %n' *.bin" | grep -v '\.dict\.')
cols_new=$(echo "$links" | awk '$1 == 1 {sub(/\.bin$/, "", $2); print $2}' | paste -sd, -)
cols_shared=$(echo "$links" | awk '$1 > 1' | wc -l | tr -d ' ')
cat >> "$OUT" <<EOF

## 6. 장치 하나의 상태를 UPDATE

| | 결과 |
|---|---|
| PostgreSQL \`UPDATE ... WHERE device_id = 12345\` | ${pg_upd_rows}행 변경, ${pg_upd}ms 뒤 바로 반영 |
| ClickHouse \`ALTER TABLE ... UPDATE\` 반환 | ${ch_return}ms 만에 반환. 그 순간 조회하면 변경된 행 ${ch_seen_now}개 |
| ClickHouse mutation 완료 | ${ch_done}ms 뒤. 변경된 행 ${ch_seen_after}개 |
| ClickHouse part 이름 | 전: \`$parts_before\` → 후: \`$parts_after\` |
| ClickHouse가 새로 쓴 컬럼 | \`$cols_new\` 하나의 값 ${big_rows}개 전부. 실제로 쓴 양 $mut_written |
| ClickHouse가 다시 쓰지 않은 컬럼 | 나머지 ${cols_shared}개. 옛 part의 파일을 하드 링크로 공유 |
EOF

echo "결과: $OUT"
