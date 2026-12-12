# clickhouse-lab/basics

ClickHouse를 처음 쓰는 사람을 위한 비교 실험입니다. 같은 장치 이벤트 500만 건을 PostgreSQL 16과 ClickHouse 25.8에 넣고 차이를 잽니다.

| # | 비교 | 요약 (결과는 `docs/clickhouse/basics-result.md`) |
|---|---|---|
| 1 | 500만 건 집계 | PostgreSQL 402ms, 540MiB(테이블 전체) / ClickHouse 12ms, 9.5MiB(컬럼 2개) |
| 2 | 저장 크기 | PostgreSQL 테이블 540MiB + 인덱스 258MiB / ClickHouse 압축 후 22MiB |
| 3 | INSERT | 한 행씩 1,000번이면 ClickHouse에 part 1,000개. 1,000행 한 번이면 1개 |
| 4 | 같은 기본 키 두 번 | PostgreSQL 거부 / ClickHouse 둘 다 저장 |
| 5 | 키로 한 건 찾기 | PostgreSQL 0.1ms, 56KiB / ClickHouse 2ms, 8,192행 |
| 6 | 장치 하나 UPDATE | ClickHouse는 84행을 바꾸려고 `state` 컬럼의 값 500만 개(압축 후 115KiB)를 다시 씀. 나머지 컬럼 파일은 공유 |

```bash
cd clickhouse-lab/basics
docker compose up -d
docker compose exec -T postgres psql -U postgres -d lab < sql/pg_load.sql
docker compose exec -T clickhouse clickhouse-client --multiquery < sql/ch_load.sql
./run-basics.sh
docker compose down -v
```

가짜 데이터라 문자열 컬럼이 반복이 많아 압축률이 실제보다 높게 나옵니다. PostgreSQL은 튜닝하지 않은 기본에 가까운 설정입니다.
