package com.example.kafkatoy.incident

import org.springaicommunity.mcp.annotation.McpTool
import org.springaicommunity.mcp.annotation.McpToolParam
import org.springframework.stereotype.Component
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.time.Duration

@Component
class HealthTools(private val props: IncidentProperties) {

    private val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()

    @McpTool(
        name = "health",
        description = "세 서비스(order/payment/inventory)의 /actuator/health 응답과 프로세스 상태(실행 중, 정상 종료, 비정상 종료)를 한 번에 본다. 근거 출처: health",
        annotations = McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false),
    )
    fun health(): String = Text.safe {
        props.services.entries.joinToString("\n") { (svc, url) ->
            val health = httpHealth(url)
            val v = verdict(svc, health.reachable)
            "$svc: ${health.text} | process: ${v.state} (${v.state.meaning})"
        }
    }

    @McpTool(
        name = "service_lifecycle",
        description = "서비스 하나의 마지막 기동 시각, 기동 완료 로그, 종료 절차 로그(graceful shutdown 등) 또는 치명적 오류 로그, 마지막 로그 줄, pid 생존 여부를 보여 준다. 정상 종료와 비정상 종료를 구분할 때 쓴다. 로그 시각은 +09:00. 근거 출처: health",
        annotations = McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false),
    )
    fun serviceLifecycle(
        @McpToolParam(description = "order-service | payment-service | inventory-service") service: String,
    ): String = Text.safe {
        val health = httpHealth(props.requireService(service))
        val (alive, pidInfo) = processAlive(service)
        val v = verdict(service, health.reachable)
        buildString {
            appendLine("service: $service")
            appendLine("state: ${v.state} (${v.state.meaning})")
            appendLine("pid: $pidInfo")
            appendLine("http: ${health.text}")
            appendLine("last start marker: ${v.lastStartMarker?.let { Text.oneLine(it) } ?: "(없음)"}")
            appendLine("startup complete line: ${v.startedLine?.let { Text.oneLine(it) } ?: "(없음)"}")
            appendLine("shutdown/crash lines after last start:")
            if (v.evidence.isEmpty()) appendLine("  (없음)") else v.evidence.forEach { appendLine("  ${Text.oneLine(it)}") }
            append("last log line: ${v.lastLogLine?.let { Text.oneLine(it) } ?: "(없음)"}")
            if (alive == null) append("\nnote: pid 파일 없음. local-stack.sh stop 은 종료를 기다린 뒤 pid 파일을 지운다.")
        }
    }

    /** pid 파일이 없어도 HTTP가 응답하면 떠 있는 것으로 본다(local-stack 밖에서 띄운 경우). */
    private fun verdict(service: String, httpReachable: Boolean): ServiceLifecycle.Verdict {
        val log = props.logDir.resolve("$service.log")
        val lines = if (Files.exists(log)) Text.reader(log).useLines { it.toList() } else emptyList()
        val alive = processAlive(service).first ?: if (httpReachable) true else null
        return ServiceLifecycle.analyze(service, lines, alive)
    }

    /** pid 파일 기준 생존 여부. 파일이 없으면 null */
    private fun processAlive(service: String): Pair<Boolean?, String> {
        val pidFile = props.runDir.resolve("$service.pid")
        if (!Files.exists(pidFile)) return null to "pid 파일 없음"
        val pid = Files.readString(pidFile).trim().toLongOrNull() ?: return null to "pid 파일 내용이 숫자가 아님"
        val alive = ProcessHandle.of(pid).map { it.isAlive }.orElse(false)
        return alive to "$pid (${if (alive) "alive" else "not running"})"
    }

    private data class Health(val reachable: Boolean, val text: String)

    private fun httpHealth(baseUrl: String): Health =
        try {
            val req = HttpRequest.newBuilder(URI.create("$baseUrl/actuator/health")).timeout(Duration.ofSeconds(3)).GET().build()
            val res = http.send(req, HttpResponse.BodyHandlers.ofString())
            Health(true, "HTTP ${res.statusCode()} ${Text.oneLine(res.body(), 200)}")
        } catch (e: Exception) {
            Health(false, "UNREACHABLE (${e.javaClass.simpleName}${e.message?.let { ": " + Text.oneLine(it, 120) } ?: ""})")
        }
}
