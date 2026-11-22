package com.example.kafkatoy.incident

import com.example.kafkatoy.incident.ServiceLifecycle.State
import kotlin.test.Test
import kotlin.test.assertEquals

class ServiceLifecycleTest {

    private val svc = "payment-service"
    private val start = "===== payment-service start 2026-11-15T10:00:00Z ====="
    private val started = "2026-11-15T19:00:05.000+09:00  INFO 1 --- [payment-service] [main] c.e.k.p.PaymentServiceApplication : Started PaymentServiceApplication in 4.1 seconds (process running for 4.5)"
    private val graceful = "2026-11-15T19:05:00.000+09:00  INFO 1 --- [payment-service] [ionShutdownHook] o.s.b.w.e.tomcat.GracefulShutdown : Commencing graceful shutdown. Waiting for active requests to complete"
    private val hikari = "2026-11-15T19:05:01.000+09:00  INFO 1 --- [payment-service] [ionShutdownHook] com.zaxxer.hikari.HikariDataSource : HikariPool-1 - Shutdown completed."
    private val work = "2026-11-15T19:04:00.000+09:00  INFO 1 --- [payment-service] [ntainer#0-0-C-1] c.e.k.payment.PaymentService : Received inventory-reserved: orderId=o-1"

    @Test
    fun `종료 절차 로그가 있고 프로세스가 없으면 정상 종료`() {
        val v = ServiceLifecycle.analyze(svc, listOf(start, started, work, graceful, hikari), processAlive = null)
        assertEquals(State.STOPPED_GRACEFULLY, v.state)
        assertEquals(listOf(graceful, hikari), v.evidence)
        assertEquals(hikari, v.lastLogLine)
    }

    @Test
    fun `종료 절차 로그 없이 pid만 남고 프로세스가 죽었으면 비정상 종료 추정`() {
        val v = ServiceLifecycle.analyze(svc, listOf(start, started, work), processAlive = false)
        assertEquals(State.TERMINATED_WITHOUT_SHUTDOWN_LOG, v.state)
        assertEquals(work, v.lastLogLine)
    }

    @Test
    fun `OOM 흔적이 있으면 크래시`() {
        val oom = "Exception in thread \"main\" java.lang.OutOfMemoryError: Java heap space"
        assertEquals(State.CRASHED, ServiceLifecycle.analyze(svc, listOf(start, started, oom), processAlive = false).state)
    }

    @Test
    fun `기동 완료 전 오류면 기동 실패`() {
        val failed = "2026-11-15T19:00:03.000+09:00 ERROR 1 --- [main] o.s.boot.SpringApplication : Application run failed"
        assertEquals(State.FAILED_TO_START, ServiceLifecycle.analyze(svc, listOf(start, failed), processAlive = null).state)
    }

    @Test
    fun `마지막 기동 이후 구간만 본다`() {
        val restart = "===== payment-service start 2026-11-15T11:00:00Z ====="
        val v = ServiceLifecycle.analyze(svc, listOf(start, started, graceful, hikari, restart, started), processAlive = true)
        assertEquals(State.RUNNING, v.state)
        assertEquals(restart, v.lastStartMarker)
        assertEquals(emptyList(), v.evidence)
    }

    @Test
    fun `이전 기동의 종료 로그로 현재 상태를 판정하지 않는다`() {
        val restart = "===== payment-service start 2026-11-15T11:00:00Z ====="
        val v = ServiceLifecycle.analyze(svc, listOf(start, started, graceful, hikari, restart, started, work), processAlive = false)
        assertEquals(State.TERMINATED_WITHOUT_SHUTDOWN_LOG, v.state)
    }

    @Test
    fun `로그도 pid도 없으면 판정 불가`() {
        assertEquals(State.UNKNOWN, ServiceLifecycle.analyze(svc, emptyList(), processAlive = null).state)
    }
}
