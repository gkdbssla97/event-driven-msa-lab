#!/usr/bin/env bash
# Kafka 메시지를 ClickHouse가 직접 읽어 적재할 때(Kafka 엔진 + MV) 생기는 일을 재현한다.
# 사용: docker compose up -d → ./run-kafka.sh → docker compose down -v
# 토픽과 테이블을 새로 만들므로 다시 돌리려면 docker compose down -v 로 비우고 시작한다.
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p results
OUT="results/kafka-$(date +%Y%m%d-%H%M).md"

k() { docker compose exec -T kafka "/opt/kafka/bin/$1" --bootstrap-server kafka:9092 "${@:2}"; }
ch() { docker compose exec -T clickhouse clickhouse-client --multiquery -q "$1"; }
backend() { uv run --quiet --python 3.12 --with confluent-kafka python backend_consumer.py "$@"; }
say() { printf '%s\n' "$*" | tee -a "$OUT"; }
topic() { k kafka-topics.sh --create --topic "$1" --partitions 1 >/dev/null; }
send() { k kafka-console-producer.sh --topic "$1"; }
gen() { python3 -c "
import json
for i in range($1, $2 + 1): print(json.dumps(dict(event_id=i, device_id=i % 100, state='online')))"; }
# 커밋된 오프셋. 한 번도 커밋하지 않았으면 '-'
committed() { k kafka-consumer-groups.sh --describe --group "$1" 2>/dev/null | awk -v t="$1" '$1==t {print $4}' || true; }
# until_eq <초> <기대값> <명령...>
until_eq() { local n="$1" want="$2"; shift 2; for _ in $(seq 1 "$n"); do [[ "$("$@" 2>/dev/null)" == "$want" ]] && return 0; sleep 1; done; echo "시간 초과: $* = $want" >&2; return 1; }

COLS="event_id UInt64, device_id UInt32, state String"
# kafka_table <이름(=토픽=그룹)> [추가 설정]
kafka_table() { ch "CREATE TABLE q_$1 ($COLS) ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = '$1', kafka_group_name = '$1', kafka_format = 'JSONEachRow' ${2:-}"; }

NET="$(docker inspect "$(docker compose ps -q clickhouse)" --format '{{range $n, $_ := .NetworkSettings.Networks}}{{$n}}{{end}}')"
CID="$(docker compose ps -q clickhouse)"

say "# Kafka에서 ClickHouse로 적재하기 ($(date '+%Y-%m-%d %H:%M'))"; say ""
say "- ClickHouse $(ch 'SELECT version()'), Kafka $(k kafka-topics.sh --version | cut -d' ' -f1), 각 1대. 토픽은 파티션 1개"; say ""

# --- 1. 기본 ---------------------------------------------------------------------
topic basic; kafka_table basic
ch "CREATE TABLE e_basic ($COLS) ENGINE = MergeTree ORDER BY event_id;
    CREATE MATERIALIZED VIEW mv_basic TO e_basic AS SELECT * FROM q_basic"
sleep 8
gen 1 1000 | send basic
until_eq 30 1000 ch "SELECT count() FROM e_basic"
start=$(python3 -c 'import time; print(time.time())')
gen 1001 1001 | send basic
until [[ "$(ch 'SELECT count() FROM e_basic')" == 1001 ]]; do sleep 0.1; done
delay=$(python3 -c "import time; print(round(time.time() - $start, 1))")
ch "SYSTEM FLUSH LOGS"
say "## 1. Kafka 엔진 → MV → MergeTree"; say ""
say "| | 결과 |"; say "|---|---|"
say "| 1,000건을 보낸 뒤 저장된 행 | 1000 |"
say "| 1,000건이 만든 part | $(ch "SELECT countIf(rows = 1000) FROM system.part_log WHERE table = 'e_basic' AND event_type = 'NewPart'")개 |"
say "| 메시지 1건을 보내고 조회될 때까지(전송 명령 시간 포함) | ${delay}초 |"; say ""

# --- 2. 저장은 됐는데 커밋을 못 한 경우 -------------------------------------------
say "## 2. 저장한 뒤 커밋하지 못하면"; say ""
say "메시지 1,000건을 읽은 직후 ClickHouse의 네트워크를 끊어 커밋을 막았다."; say ""
say "| | MergeTree 행 | 고유 이벤트 | ReplacingMergeTree에 FINAL |"; say "|---|---|---|---|"
for v in crash blip; do
  topic $v; kafka_table $v
  ch "CREATE TABLE e_$v ($COLS, p UInt64, o UInt64) ENGINE = MergeTree ORDER BY event_id;
      CREATE TABLE r_$v AS e_$v ENGINE = ReplacingMergeTree ORDER BY (p, o);
      CREATE MATERIALIZED VIEW mv1_$v TO e_$v AS SELECT *, _partition AS p, _offset AS o FROM q_$v;
      CREATE MATERIALIZED VIEW mv2_$v TO r_$v AS SELECT *, _partition AS p, _offset AS o FROM q_$v"
  sleep 8
  gen 1 1000 | send $v
  until [[ "$(ch "SELECT sum(num_messages_read) FROM system.kafka_consumers WHERE table = 'q_$v'")" -ge 1000 ]]; do :; done
  docker network disconnect "$NET" "$CID"
  until_eq 30 1000 ch "SELECT count() FROM r_$v"
  [[ "$(committed $v)" =~ ^-?$ ]] || { echo "$v: 커밋이 먼저 끝나 재현 실패" >&2; exit 1; }
  if [[ $v == crash ]]; then
    docker compose kill -s KILL clickhouse 2>/dev/null
    docker network connect "$NET" "$CID"; docker compose up -d clickhouse 2>/dev/null
  else
    sleep 60; docker network connect "$NET" "$CID"
  fi
  until_eq 120 1000 committed $v
  name="네트워크만 60초 끊김"; [[ $v == crash ]] && name="서버가 죽었다 살아남(kill -9)"
  say "| $name | $(ch "SELECT count() FROM e_$v") | $(ch "SELECT uniqExact(event_id) FROM e_$v") | $(ch "SELECT count() FROM r_$v FINAL") |"
done
say ""

# --- 3. MV 하나가 실패 -------------------------------------------------------------
say "## 3. MV 두 개 중 하나가 실패하면"; say ""
say "정상 100건과, 두 번째 MV가 변환하지 못하는 1건(state가 Enum에 없음)을 보냈다."; say ""
topic partial; kafka_table partial
ch "CREATE TABLE e_partial ($COLS) ENGINE = MergeTree ORDER BY event_id;
    CREATE TABLE s_partial (event_id UInt64, state Enum8('online' = 1, 'offline' = 2)) ENGINE = MergeTree ORDER BY event_id;
    CREATE MATERIALIZED VIEW mv1_partial TO e_partial AS SELECT * FROM q_partial;
    CREATE MATERIALIZED VIEW mv2_partial TO s_partial AS SELECT event_id, CAST(state, 'Enum8(\'online\' = 1, \'offline\' = 2)') AS state FROM q_partial"
sleep 8
{ gen 1 100; echo '{"event_id":101,"device_id":1,"state":"sleeping"}'; } | send partial
until [[ "$(ch 'SELECT count() FROM e_partial')" -gt 0 ]]; do sleep 0.2; done
say "| 첫 저장 뒤 | 정상 MV의 테이블 | 고유 이벤트 | 실패한 MV의 테이블 | 커밋된 오프셋 |"; say "|---|---|---|---|---|"
for t in 0 30 60; do
  [[ $t == 0 ]] || sleep 30
  say "| ${t}초 | $(ch 'SELECT count() FROM e_partial') | $(ch 'SELECT uniqExact(event_id) FROM e_partial') | $(ch 'SELECT count() FROM s_partial') | $(committed partial) |"
done
ch "DROP TABLE mv1_partial; DROP TABLE mv2_partial; DROP TABLE q_partial"
say ""
# 같은 토픽을 테이블마다 다른 컨슈머 그룹으로 읽으면 한쪽 실패가 다른 쪽에 번지지 않는다.
for t in split_ok split_bad; do ch "CREATE TABLE q_$t ($COLS) ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'partial', kafka_group_name = '$t', kafka_format = 'JSONEachRow'"; done
ch "CREATE TABLE e_split ($COLS) ENGINE = MergeTree ORDER BY event_id;
    CREATE TABLE s_split AS s_partial;
    CREATE MATERIALIZED VIEW mv_split_ok TO e_split AS SELECT * FROM q_split_ok;
    CREATE MATERIALIZED VIEW mv_split_bad TO s_split AS SELECT event_id, CAST(state, 'Enum8(\'online\' = 1, \'offline\' = 2)') AS state FROM q_split_bad"
sleep 60
part_committed() { k kafka-consumer-groups.sh --describe --group "$1" 2>/dev/null | awk '$2=="partial" {print $4}' || true; }
say "Kafka 엔진 테이블을 MV마다 따로 두고 컨슈머 그룹을 나눴을 때, 60초 뒤:"; say ""
say "| | 행 | 커밋된 오프셋 |"; say "|---|---|---|"
say "| 정상 MV | $(ch 'SELECT count() FROM e_split') | $(part_committed split_ok) |"
say "| 실패한 MV | $(ch 'SELECT count() FROM s_split') | $(part_committed split_bad) |"
ch "DROP TABLE mv_split_ok; DROP TABLE mv_split_bad; DROP TABLE q_split_ok; DROP TABLE q_split_bad"
say ""

# --- 4. 깨진 메시지 ----------------------------------------------------------------
say "## 4. 깨진 메시지 1건이 섞이면"; say ""
say "51번째 메시지의 device_id에 문자를 넣고 앞뒤로 정상 99건을 보냈다. 30초 뒤의 상태다."; say ""
say "| 설정 | 저장된 행 | 커밋된 오프셋 | 깨진 메시지 |"; say "|---|---|---|---|"
for m in default skip stream; do
  topic bad_$m
  case $m in default) x="";; skip) x=", kafka_skip_broken_messages = 10";; stream) x=", kafka_handle_error_mode = 'stream'";; esac
  kafka_table bad_$m "$x"
  ch "CREATE TABLE e_bad_$m ($COLS) ENGINE = MergeTree ORDER BY event_id"
  if [[ $m == stream ]]; then
    ch "CREATE TABLE bad_messages (p UInt64, o UInt64, raw String, error String) ENGINE = MergeTree ORDER BY (p, o);
        CREATE MATERIALIZED VIEW mv_bad_$m TO e_bad_$m AS SELECT event_id, device_id, state FROM q_bad_$m WHERE _error = '';
        CREATE MATERIALIZED VIEW mv_bad_err TO bad_messages AS SELECT _partition AS p, _offset AS o, _raw_message AS raw, _error AS error FROM q_bad_$m WHERE _error != ''"
  else
    ch "CREATE MATERIALIZED VIEW mv_bad_$m TO e_bad_$m AS SELECT * FROM q_bad_$m"
  fi
  sleep 8
  { gen 1 50; echo '{"event_id":51,"device_id":"깨진값","state":"online"}'; gen 52 100; } | send bad_$m
done
sleep 30
say "| 기본값 | $(ch 'SELECT count() FROM e_bad_default') | $(committed bad_default) | 여기서 멈춤 |"
say "| \`kafka_skip_broken_messages = 10\` | $(ch 'SELECT count() FROM e_bad_skip') | $(committed bad_skip) | 건너뜀. 저장하지 않음 |"
say "| \`kafka_handle_error_mode = 'stream'\` | $(ch 'SELECT count() FROM e_bad_stream') | $(committed bad_stream) | 오류 테이블에 $(ch 'SELECT count() FROM bad_messages')건: \`$(ch 'SELECT raw FROM bad_messages FORMAT TSVRaw')\` |"
ch "DROP TABLE mv_bad_default; DROP TABLE q_bad_default"
say ""

# --- 5. 필드 이름이 바뀐 메시지 ------------------------------------------------------
say "## 5. 필드 이름이 바뀌면"; say ""
topic renamed; kafka_table renamed
ch "CREATE TABLE e_renamed ($COLS) ENGINE = MergeTree ORDER BY event_id;
    CREATE MATERIALIZED VIEW mv_renamed TO e_renamed AS SELECT * FROM q_renamed"
sleep 8
printf '%s\n' '{"event_id":1,"device_id":7,"state":"online"}' '{"event_id":2,"deviceId":7,"state":"online"}' | send renamed
until_eq 30 2 ch "SELECT count() FROM e_renamed"
say "| 보낸 메시지 | 저장된 device_id |"; say "|---|---|"
say "| \`\"device_id\": 7\` | $(ch 'SELECT device_id FROM e_renamed WHERE event_id = 1') |"
say "| \`\"deviceId\": 7\` | $(ch 'SELECT device_id FROM e_renamed WHERE event_id = 2') (에러 없음) |"; say ""
topic strict; kafka_table strict ", kafka_handle_error_mode = 'stream', input_format_skip_unknown_fields = 0"
ch "CREATE TABLE e_strict ($COLS) ENGINE = MergeTree ORDER BY event_id;
    CREATE TABLE bad_strict (raw String, error String) ENGINE = MergeTree ORDER BY raw;
    CREATE MATERIALIZED VIEW mv_strict TO e_strict AS SELECT event_id, device_id, state FROM q_strict WHERE _error = '';
    CREATE MATERIALIZED VIEW mv_strict_err TO bad_strict AS SELECT _raw_message AS raw, _error AS error FROM q_strict WHERE _error != ''"
sleep 8
printf '%s\n' '{"event_id":1,"device_id":7,"state":"online"}' '{"event_id":2,"deviceId":7,"state":"online"}' '{"event_id":3,"state":"online"}' | send strict
until_eq 30 3 committed strict
say "\`input_format_skip_unknown_fields = 0\`과 \`stream\` 모드를 함께 켰을 때:"; say ""
say "| 보낸 메시지 | 결과 |"; say "|---|---|"
where() { [[ "$(ch "SELECT count() FROM e_strict WHERE event_id = $1")" == 1 ]] && echo "저장됨, device_id = $(ch "SELECT device_id FROM e_strict WHERE event_id = $1")" || echo "오류 테이블: $(ch "SELECT substring(error, 1, 60) FROM bad_strict WHERE raw LIKE '%\"event_id\":$1,%' FORMAT TSVRaw")"; }
say "| \`\"device_id\": 7\` | $(where 1) |"
say "| \`\"deviceId\": 7\` (이름이 바뀜) | $(where 2) |"
say "| device_id 없음 | $(where 3) |"; say ""

# --- 6. 백엔드가 직접 넣는 방식 ------------------------------------------------------
say "## 6. 백엔드가 Kafka를 읽어 직접 INSERT하면"; say ""
topic backend
gen 1 1000 | send backend
DEDUP="SETTINGS non_replicated_deduplication_window = 100"
for t in b_one b_batch b_crash; do ch "CREATE TABLE $t ($COLS, p UInt64, o UInt64) ENGINE = MergeTree ORDER BY event_id"; done
for t in b_token b_token2; do ch "CREATE TABLE $t ($COLS, p UInt64, o UInt64) ENGINE = MergeTree ORDER BY event_id $DEDUP"; done
new_parts() { ch "SYSTEM FLUSH LOGS"; ch "SELECT count() FROM system.part_log WHERE table = '$1' AND event_type = 'NewPart'"; }
backend backend g_one b_one --batch 1 --total 1000
backend backend g_batch b_batch --batch 1000 --total 1000
backend backend g_crash b_crash --batch 1000 --total 1000 --crash-after-insert || [[ $? == 137 ]]
backend backend g_crash b_crash --batch 1000 --total 1000
backend backend g_token b_token --batch 1000 --total 1000 --token --crash-after-insert || [[ $? == 137 ]]
backend backend g_token b_token --batch 1000 --total 1000 --token
backend backend g_token2 b_token2 --batch 1000 --total 1000 --token --crash-after-insert || [[ $? == 137 ]]
backend backend g_token2 b_token2 --batch 500 --total 1000 --token
say "| | 저장된 행 | 고유 이벤트 | 만들어진 part |"; say "|---|---|---|---|"
row() { say "| $1 | $(ch "SELECT count() FROM $2") | $(ch "SELECT uniqExact(event_id) FROM $2") | $(new_parts "$2") |"; }
row "1건씩 INSERT" b_one
row "1,000건씩 INSERT" b_batch
row "INSERT 뒤 커밋 전에 죽고 재시작" b_crash
row "위와 같고, 오프셋 범위를 중복 제거 토큰으로 보냄" b_token
row "토큰을 보내지만 재시작 뒤 500건씩 읽음" b_token2
echo "결과: $OUT"
