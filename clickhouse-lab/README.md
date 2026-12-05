# clickhouse-lab

ClickHouse 3샤드 클러스터에서 멀티테넌트 장치 인벤토리를 조회할 때 헷갈리는 동작을 재현하는 실험입니다.
`_local` 테이블과 Distributed 테이블, 샤딩 키, ReplacingMergeTree + FINAL, argMax, MV, GLOBAL JOIN을 다룹니다.

## 구성

- ClickHouse 25.8.33, 샤드 3개(레플리카 1개씩), ch1의 내장 Keeper는 `ON CLUSTER` DDL에만 사용
- 노트북(8GB)에서 돌릴 수 있게 노드마다 메모리 상한 1.2GB
- 데이터: 테넌트 30개, 장치 6만 대(테넌트 1이 40%), 장치 정보 7만 2천 행(1만 2천 대는 2차 버전), 상태 이벤트 300만 건

| 테이블 | 엔진 | 샤딩 키 |
|---|---|---|
| `devices` | ReplacingMergeTree(updated_at) | `cityHash64(tenant_id)` |
| `devices_rand` | 같음 | `rand()` (비교용) |
| `device_status` | MergeTree | `cityHash64(tenant_id)` |
| `device_latest` | AggregatingMergeTree, `device_status_local`의 MV | `cityHash64(tenant_id)` |

## 실행

```bash
docker compose up -d
docker exec -i clickhouse-lab-ch1-1 clickhouse-client --multiquery < sql/01_schema.sql
docker exec -i clickhouse-lab-ch1-1 clickhouse-client --multiquery < sql/02_data.sql
./run-experiments.sh          # results/experiments-<시각>.md 생성
docker compose down -v        # 정리
```

## 실험

| # | 질문 | 결과 요약 |
|---|---|---|
| E1 | 테넌트 하나를 조회할 때 샤드 몇 개가 일하나 | 기본값에서는 원격 샤드 2개 모두에 쿼리가 간다. `optimize_skip_unused_shards=1`이면 1개. 다른 샤드는 기본 키로 바로 걸러져 읽은 행은 같다 |
| E2 | 장치별 최신 상태: argMax, LIMIT 1 BY, MV | 세 방법의 결과가 같다. MV는 읽는 행이 전체 기준 300만 → 12만. MV 테이블을 GROUP BY 없이 읽으면 장치 수의 2배(부분 집계)가 나온다 |
| E3 | ReplacingMergeTree + FINAL이 샤드를 넘어 중복을 지우나 | `rand()` 샤딩이면 머지를 끝낸 뒤에도 FINAL이 6만 대를 6만 8천 행으로 보여 준다. 옛 버전 8천 행이 남는다. argMax는 6만 대, 업그레이드 1만 2천 대를 정확히 낸다 |
| E4 | 샤딩 기준이 다른 테이블과 JOIN | 오른쪽에 `_local`을 쓰면 오류 없이 1,241대 중 456대만 붙는다. Distributed를 GLOBAL 없이 쓰면 오류. GLOBAL은 정확하지만 오른쪽 전체를 보내 557KB, 먼저 거르면 27KB. 같은 키로 샤딩하면 GLOBAL 없이 정확 |
| E5 | 데이터가 있는 테이블에 MV를 나중에 붙이면 | MV는 만든 뒤의 INSERT만 본다. 이벤트 306만 건 중 6만 건만 집계. 샤드마다 백필하면 맞춰진다 |

자세한 숫자는 `results/`의 실행 결과를 보세요.
