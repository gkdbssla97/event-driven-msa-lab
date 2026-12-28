#!/usr/bin/env bash
# 셸 방식과 MCP 방식을 같은 장애에 대해 반복 비교한다.
#
#   scripts/incidents/repeat.sh <라운드 수> [결과 디렉터리]
#
# - 시나리오마다 COMPOSE_PROJECT_NAME 과 실행 디렉터리를 바꿔 빈 DB·Kafka·로그로 시작한다(앞 시나리오의 흔적이 남지 않게).
# - 장애 하나를 두 방식이 각각 진단한다.
# - 먼저 진단하는 방식을 번갈아 바꾼다.
# - 주입 검사가 하나라도 실패하면 그 시나리오는 진단하지 않는다. 진단이 2번 연속 실패하면 전체를 멈춘다(사용량 한도 등).
# 환경변수: DIAG_MODEL(기본 claude-sonnet-4-6. 별칭 sonnet 은 시점에 따라 다른 모델을 가리켜 쓰지 않는다)

set -uo pipefail
ROUNDS="${1:?usage: repeat.sh <라운드 수> [결과 디렉터리]}"
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$DIR/../.." && pwd)"
OUT="${2:-$ROOT/build/incidents-repeat/$(date -u +%Y%m%dT%H%M%SZ)}"
MODEL="${DIAG_MODEL:-claude-sonnet-4-6}"
mkdir -p "$OUT"
EVENTS="$OUT/events.log"
say() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" | tee -a "$EVENTS"; }

fails=0
diagnose() { # diagnose <shell|mcp> <실행 기록>
  local flag=""; [[ "$1" == mcp ]] && flag="--mcp"
  # 상위 Claude Code 세션의 인증 변수를 물려받지 않게 환경을 비운다.
  if env -i HOME="$HOME" USER="$USER" PATH="$PATH" LANG=ko_KR.UTF-8 \
      INCIDENT_RUN_DIR="$INCIDENT_RUN_DIR" DIAG_MODEL="$MODEL" \
      "$DIR/diagnose.sh" $flag "$2" > "$INCIDENT_RUN_DIR/diag-$(basename "$2" .json)-$1.out" 2>&1; then
    fails=0
    say "  $1: $(grep -E '^판정' "$INCIDENT_RUN_DIR/diag-$(basename "$2" .json)-$1.out")"
  else
    fails=$((fails + 1)); say "  $1: 진단 실행 실패(연속 $fails회)"
    [[ $fails -lt 2 ]] || { say "2번 연속 실패해 멈춘다"; cleanup; exit 1; }
  fi
}

cleanup() {
  "$DIR/local-stack.sh" down >> "$OUT/stack.log" 2>&1
  # 이 스크립트가 만든 시나리오 전용 볼륨만 지운다.
  (cd "$ROOT" && docker compose -p "$COMPOSE_PROJECT_NAME" down -v >> "$OUT/stack.log" 2>&1)
}

for r in $(seq 1 "$ROUNDS"); do
  turn=$r  # 라운드마다 첫 순서를 바꾼다. 이어서 세면 시나리오가 4개(짝수)라 시나리오별 순서가 늘 같아진다.
  say "라운드 $r 시작"
  for s in s1-payment-down s2-poison-message s4-insufficient-stock s3-topic-misconfig; do
    arg=""; case "$s" in s1-*|s3-*) arg="--no-restore" ;; esac
    id="$(printf '%s' "${s%%-*}" | tr s S)"
    export COMPOSE_PROJECT_NAME="incident-repeat-r$r-${s%%-*}" INCIDENT_RUN_DIR="$OUT/r$r/$id"
    mkdir -p "$INCIDENT_RUN_DIR"
    "$DIR/local-stack.sh" up >> "$OUT/stack.log" 2>&1 || { say "스택 기동 실패. $OUT/stack.log 확인"; cleanup; exit 1; }
    if "$DIR/$s.sh" $arg > "$INCIDENT_RUN_DIR/inject-$id.out" 2>&1; then
      run="$(ls -t "$INCIDENT_RUN_DIR"/runs/"$id"-*.json | head -1)"
      say "$id 주입 성공"
      if (( turn % 2 == 0 )); then diagnose shell "$run"; diagnose mcp "$run"
      else diagnose mcp "$run"; diagnose shell "$run"; fi
      turn=$((turn + 1))
    else
      say "$id 주입 검사 실패. 진단하지 않음"
    fi
    cleanup
  done
  say "라운드 $r 끝"
done
say "전체 끝"
