# PostgreSQL vs ClickHouse 기초 비교 (2026-12-05 19:15)

- PostgreSQL 16.16, shared_buffers 256MB, 병렬 워커 2
- ClickHouse 25.8.33.6
- 같은 장치 이벤트 500만 건, 컬럼 11개. 두 컨테이너 모두 메모리 상한 1.5GB
- 조회는 3번 실행해 가장 빠른 값. PostgreSQL의 읽은 양은 버퍼 블록 수 × 8KB

## 1. 집계: 상태별 평균 CPU (500만 건 전체)

`SELECT state, avg(cpu_pct), count(*) FROM device_events GROUP BY state`

| | 시간 | 읽은 양 | 방식 |
|---|---|---|---|
| PostgreSQL | 402.5ms | 540.6 MiB | Seq Scan (행 전체) |
| ClickHouse | 12ms | 9.5 MiB | state, cpu_pct 두 컬럼만 |

## 2. 같은 데이터의 저장 크기

| | 크기 |
|---|---|
| PostgreSQL 테이블 | 540.5 MiB |
| PostgreSQL 인덱스 (기본 키 + (device_id, ts)) | 257.6 MiB |
| ClickHouse 압축 전 | 242.7 MiB |
| ClickHouse 압축 후 | 21.8 MiB |

ClickHouse 컬럼별 (압축 후 / 압축 전):

```
event_id	19.29 MiB	38.15 MiB	2
message	867.35 KiB	99.61 MiB	117.6
device_id	610.19 KiB	38.15 MiB	64
tenant_id	265.90 KiB	19.07 MiB	73.5
ts	186.67 KiB	19.07 MiB	104.6
state	111.47 KiB	4.78 MiB	43.9
os	111.47 KiB	4.78 MiB	43.9
agent_version	111.46 KiB	4.78 MiB	43.9
mem_pct	91.69 KiB	4.77 MiB	53.3
cpu_pct	91.68 KiB	4.77 MiB	53.3
disk_pct	91.68 KiB	4.77 MiB	53.3
```

## 3. INSERT: 한 행씩 1,000번 vs 1,000행을 한 번에

ClickHouse는 백그라운드 머지를 잠시 멈추고 part 수를 셌다(머지가 돌면 금방 합쳐져 보이지 않는다). 시간은 클라이언트 왕복을 포함한 전체 시간.

| | 한 행씩 1,000번 | 1,000행 한 번 |
|---|---|---|
| PostgreSQL 시간 | 880ms | 163ms |
| ClickHouse 시간 | 1503ms | 170ms |
| ClickHouse에 생긴 part | 1000개 (OPTIMIZE FINAL 뒤 1개) | 1개 |

## 4. 같은 기본 키(정렬 키)를 한 번 더 INSERT하면

| | 결과 |
|---|---|
| PostgreSQL (PRIMARY KEY event_id) | 거부: `duplicate key value violates unique constraint` |
| ClickHouse (ORDER BY (device_id, ts)) | 받아 줌. 같은 (device_id, ts) 행이 2개 |

## 5. 키로 한 건 찾기 (장치 하나의 한 시점)

| | 시간 | 읽은 양 | 방식 |
|---|---|---|---|
| PostgreSQL | 0.1ms | 56.0 KiB | Index Scan (B-tree) |
| ClickHouse | 2ms | 8192행, 464.0 KiB | 희소 인덱스: 8,192행 묶음(granule) 단위로 읽음 |

## 6. 장치 하나의 상태를 UPDATE

| | 결과 |
|---|---|
| PostgreSQL `UPDATE ... WHERE device_id = 12345` | 84행 변경, 175ms 뒤 바로 반영 |
| ClickHouse `ALTER TABLE ... UPDATE` 반환 | 153ms 만에 반환. 그 순간 조회하면 변경된 행 84개 |
| ClickHouse mutation 완료 | 412ms 뒤. 변경된 행 84개 |
| ClickHouse part 이름 | 전: `['all_1_5_1_7','all_6_6_0_7']` → 후: `['all_1_5_1_8','all_6_6_0_8']` |
| ClickHouse가 새로 쓴 컬럼 | `state` 하나의 값 5000000개 전부. 실제로 쓴 양 114.83 KiB |
| ClickHouse가 다시 쓰지 않은 컬럼 | 나머지 10개. 옛 part의 파일을 하드 링크로 공유 |

> 2026-12-12 정정: 마지막 두 줄은 다시 측정한 값이다. 처음에는 "part 전체 43.57 MiB를 다시 썼다"고 적었는데 틀렸다. `system.part_log`의 `size_in_bytes`는 쓴 양이 아니라 part 전체 크기이고, 4번의 정리용 DELETE가 만든 part까지 더해져 있었다.
