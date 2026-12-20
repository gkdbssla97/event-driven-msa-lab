# clickhouse-lab/kafka

ClickHouse가 Kafka 토픽을 직접 읽어 적재하는 구성(Kafka 엔진 테이블 → MV → MergeTree)에서 장애가 나면 어떻게 되는지 재현하는 실험입니다.

| # | 상황 | 요약 (결과는 `docs/clickhouse/kafka-ingest-result.md`) |
|---|---|---|
| 1 | 정상 적재 | 1,000건이 part 1개로 저장. 1건을 보내면 약 6초 뒤에 조회됨 |
| 2 | 저장한 뒤 커밋하지 못함 | 1,000건이 2,000건. 서버가 죽지 않고 네트워크만 끊겨도 같음. ReplacingMergeTree + FINAL은 1,000건 |
| 3 | MV 두 개 중 하나가 실패 | 정상 MV 쪽에 같은 데이터가 계속 쌓임(101 → 60초 뒤 1,010건). 컨슈머 그룹을 나누면 번지지 않음 |
| 4 | 깨진 메시지 1건 | 기본값은 정상 메시지까지 멈춤. `stream` 모드는 깨진 메시지만 따로 저장 |
| 5 | 필드 이름이 바뀜 | 에러 없이 0으로 저장. `input_format_skip_unknown_fields = 0`이면 오류로 잡힘. 필드가 아예 없으면 이 설정으로도 0 |
| 6 | 백엔드가 직접 INSERT | 같은 시점에 죽으면 똑같이 중복. 중복 제거 토큰은 다시 읽은 범위가 같을 때만 막음 |

```bash
cd clickhouse-lab/kafka
docker compose up -d
./run-kafka.sh               # 약 8분. results/kafka-<시각>.md 생성
docker compose down -v
```

6번은 호스트에 `uv`가 필요합니다. 2번은 네트워크를 끊어 "저장됐지만 커밋하지 못한 상태"를 만듭니다. 저장과 커밋 사이가 짧아 프로세스를 죽이는 것만으로는 재현되지 않았습니다.
