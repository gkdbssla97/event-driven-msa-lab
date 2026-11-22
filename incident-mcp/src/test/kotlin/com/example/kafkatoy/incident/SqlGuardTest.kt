package com.example.kafkatoy.incident

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class SqlGuardTest {

    @Test
    fun `조회 한 문장은 정규화해서 통과시킨다`() {
        assertEquals("SELECT * FROM saga_state WHERE status = 'RESERVED'",
            SqlGuard.check("  SELECT *\n FROM saga_state\tWHERE status = 'RESERVED';  "))
        assertEquals("show tables", SqlGuard.check("show tables"))
        assertEquals("DESCRIBE outbox_events", SqlGuard.check("DESCRIBE outbox_events"))
    }

    @Test
    fun `쓰기 문장과 여러 문장은 거부한다`() {
        listOf(
            "UPDATE saga_state SET status = 'COMPLETED'",
            "DELETE FROM outbox_events",
            "SELECT 1; DROP TABLE orders",
            "SELECT 1 -- comment",
            "SELECT /* x */ 1",
            "SELECT 1 # x",
            "WITH x AS (SELECT 1) SELECT * FROM x",
        ).forEach { assertFailsWith<IllegalArgumentException>(it) { SqlGuard.check(it) } }
    }

    @Test
    fun `부작용 구문은 대소문자와 공백에 상관없이 거부한다`() {
        listOf(
            "SELECT * FROM orders INTO OUTFILE '/tmp/x'",
            "select * from orders for   update",
            "SELECT * FROM orders LOCK IN SHARE MODE",
            "SELECT sleep (10)",
            "SELECT BENCHMARK(1000000, MD5('a'))",
            "SELECT GET_LOCK('a', 10)",
            "SELECT LOAD_FILE('/etc/passwd')",
        ).forEach { assertFailsWith<IllegalArgumentException>(it) { SqlGuard.check(it) } }
    }
}
