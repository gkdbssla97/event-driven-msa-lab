package com.example.kafkatoy.incident

import com.zaxxer.hikari.HikariDataSource
import org.springaicommunity.mcp.annotation.McpTool
import org.springaicommunity.mcp.annotation.McpToolParam
import org.springframework.beans.factory.DisposableBean
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.core.ResultSetExtractor
import org.springframework.stereotype.Component
import java.sql.ResultSet

/**
 * 사가·결제·Outbox 조회. 접속 계정은 SELECT 권한만 있고(local-stack.sh 가 만든 incident_ro),
 * 연결도 readOnly 로 연다. 시각 컬럼은 모두 UTC.
 */
@Component
class DbTools(props: IncidentProperties) : DisposableBean {

    private val dataSources: Map<String, HikariDataSource> = props.db.mapValues { (name, db) ->
        HikariDataSource().apply {
            poolName = "incident-$name"
            jdbcUrl = db.url
            username = db.username
            password = db.password
            isReadOnly = true
            maximumPoolSize = 2
            connectionTimeout = 3_000
            // DB가 내려가 있어도 서버는 떠야 한다. 연결은 첫 조회 때 맺는다.
            initializationFailTimeout = -1
        }
    }
    private val jdbc: Map<String, JdbcTemplate> = dataSources.mapValues { (_, ds) ->
        JdbcTemplate(ds).apply { queryTimeout = 5; maxRows = MAX_ROWS }
    }

    @McpTool(
        name = "saga_lookup",
        description = "order DB에서 주문 하나의 saga_state, orders, outbox_events(이 주문 aggregate) 행을 본다. 시각은 UTC. 근거 출처: db",
        annotations = McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false),
    )
    fun sagaLookup(@McpToolParam(description = "주문 ID(= sagaId)") orderId: String): String = Text.safe {
        checkId(orderId)
        listOf(
            section("saga_state", "order", "SELECT saga_id, status, created_at, updated_at FROM saga_state WHERE saga_id = ?", orderId),
            section("orders", "order", "SELECT id, user_id, status, created_at FROM orders WHERE id = ?", orderId),
            section("order outbox_events", "order", OUTBOX_COLUMNS + " WHERE aggregate_id = ? ORDER BY created_at", orderId),
        ).joinToString("\n\n")
    }

    @McpTool(
        name = "payment_lookup",
        description = "payment DB에서 주문 하나의 payment_records, ledger_entries, outbox_events 행을 본다. 행이 없으면 payment-service가 이 주문을 처리한 흔적이 없다는 뜻. 시각은 UTC. 근거 출처: db",
        annotations = McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false),
    )
    fun paymentLookup(@McpToolParam(description = "주문 ID") orderId: String): String = Text.safe {
        checkId(orderId)
        listOf(
            section("payment_records", "payment", "SELECT order_id, user_id, status, processed_at FROM payment_records WHERE order_id = ?", orderId),
            section("ledger_entries", "payment", "SELECT id, order_id, type, amount, created_at FROM ledger_entries WHERE order_id = ? ORDER BY created_at", orderId),
            section("payment outbox_events", "payment", OUTBOX_COLUMNS + " WHERE aggregate_id = ? ORDER BY created_at", orderId),
        ).joinToString("\n\n")
    }

    @McpTool(
        name = "outbox_overview",
        description = "order 또는 payment DB의 outbox_events를 (topic, event_type, status)별로 세고, PENDING 행 중 오래된 순으로 최대 20개를 보여 준다. 발행이 막혀 쌓인 이벤트와 그 토픽 이름을 찾을 때 쓴다. 시각은 UTC. 근거 출처: db",
        annotations = McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false),
    )
    fun outboxOverview(@McpToolParam(description = "order | payment") db: String): String = Text.safe {
        listOf(
            section("outbox_events count by topic/event_type/status", db,
                "SELECT topic, event_type, status, COUNT(*) AS cnt, MIN(created_at) AS oldest, MAX(created_at) AS newest FROM outbox_events GROUP BY topic, event_type, status ORDER BY topic, event_type, status"),
            section("oldest PENDING (max 20)", db, OUTBOX_COLUMNS + " WHERE status = 'PENDING' ORDER BY created_at LIMIT 20"),
        ).joinToString("\n\n")
    }

    @McpTool(
        name = "saga_overview",
        description = "order DB의 사가를 상태별로 세고, 최근 갱신된 사가 20개를 보여 준다. 시각은 UTC. 근거 출처: db",
        annotations = McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false),
    )
    fun sagaOverview(): String = Text.safe {
        listOf(
            section("saga_state count by status", "order", "SELECT status, COUNT(*) AS cnt FROM saga_state GROUP BY status ORDER BY status"),
            section("recently updated sagas (max 20)", "order", "SELECT saga_id, status, created_at, updated_at FROM saga_state ORDER BY updated_at DESC LIMIT 20"),
        ).joinToString("\n\n")
    }

    @McpTool(
        name = "db_select",
        description = "목적형 도구로 부족할 때만 쓰는 제한된 조회. SELECT/SHOW/DESCRIBE/EXPLAIN 한 문장(주석·세미콜론 불가), 결과 최대 $MAX_ROWS 행. order DB: orders, saga_state, outbox_events, shedlock. payment DB: payment_records, ledger_entries, outbox_events. 시각은 UTC. 근거 출처: db",
        annotations = McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false),
    )
    fun dbSelect(
        @McpToolParam(description = "order | payment") db: String,
        @McpToolParam(description = "SQL 한 문장") sql: String,
    ): String = Text.safe { query(db, SqlGuard.check(sql)) }

    private fun section(title: String, db: String, sql: String, vararg args: Any): String = "## $title\n" + query(db, sql, *args)

    private fun query(db: String, sql: String, vararg args: Any): String {
        val t = jdbc[db] ?: throw IllegalArgumentException("db must be one of ${jdbc.keys}")
        return t.query(sql, ResultSetExtractor { rs -> format(rs) }, *args)!!
    }

    override fun destroy() = dataSources.values.forEach { it.close() }

    companion object {
        const val MAX_ROWS = 200
        private const val OUTBOX_COLUMNS =
            "SELECT id, aggregate_id, event_type, topic, status, created_at, published_at, LEFT(payload, 300) AS payload_head FROM outbox_events"
        private val ID = Regex("^[A-Za-z0-9-]{1,64}$")

        fun checkId(id: String) = require(ID.matches(id)) { "id must be alphanumeric/dash" }

        /** 탭 구분 표. 행이 없으면 (0 rows) */
        fun format(rs: ResultSet): String {
            val md = rs.metaData
            val cols = (1..md.columnCount).map { md.getColumnLabel(it) }
            val rows = mutableListOf<String>()
            while (rs.next()) rows += (1..cols.size).joinToString("\t") { Text.oneLine(rs.getString(it), 300) }
            return if (rows.isEmpty()) "(0 rows)" else (listOf(cols.joinToString("\t")) + rows).joinToString("\n")
        }
    }
}
