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
class LogTools(private val props: IncidentProperties) {

    @McpTool(
        name = "logs_search",
        description = "서비스 로그에서 고정 문자열(대소문자 구분)을 포함한 줄 중 마지막 N개를 본다. 로그 시각은 +09:00(DB는 UTC). '===== <svc> start <UTC> =====' 줄은 프로세스 기동 표시다. 근거 출처: logs",
        annotations = McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false),
    )
    fun logsSearch(
        @McpToolParam(description = "order-service | payment-service | inventory-service") service: String,
        @McpToolParam(description = "찾을 고정 문자열(정규식 아님), 예: orderId 또는 'Exception'") pattern: String,
        @McpToolParam(description = "최대 줄 수(기본 20, 최대 50)", required = false) lines: Int?,
    ): String = Text.safe {
        require(pattern.isNotBlank() && pattern.none { it.isISOControl() }) { "pattern must be a single non-empty line" }
        val found = Text.lastLines(logFile(service), Text.clampLines(lines)) { it.contains(pattern) }
        if (found.isEmpty()) "(no line contains \"$pattern\" in $service.log)" else found.joinToString("\n") { Text.oneLine(it) }
    }

    @McpTool(
        name = "logs_tail",
        description = "서비스 로그의 마지막 N줄을 본다. 로그 시각은 +09:00. 근거 출처: logs",
        annotations = McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false),
    )
    fun logsTail(
        @McpToolParam(description = "order-service | payment-service | inventory-service") service: String,
        @McpToolParam(description = "줄 수(기본 20, 최대 50)", required = false) lines: Int?,
    ): String = Text.safe {
        Text.lastLines(logFile(service), Text.clampLines(lines)).joinToString("\n") { Text.oneLine(it) }.ifEmpty { "(empty log)" }
    }

    private fun logFile(service: String) = props.logDir.resolve("${service.also { props.requireService(it) }}.log").also {
        require(Files.exists(it)) { "log file not found for $service" }
    }
}

@Component
class MetricTools(private val props: IncidentProperties) {

    private val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()

    @McpTool(
        name = "metrics",
        description = "서비스의 /actuator/prometheus 에서 도메인 지표(saga_, outbox_, inventory_, payment_, 컨슈머 lag)만 골라 본다. Counter는 프로세스 재시작 시 0부터 다시 센다. 근거 출처: metrics",
        annotations = McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false),
    )
    fun metrics(
        @McpToolParam(description = "order-service | payment-service | inventory-service") service: String,
    ): String = Text.safe {
        val url = props.requireService(service)
        val body = try {
            val req = HttpRequest.newBuilder(URI.create("$url/actuator/prometheus")).timeout(Duration.ofSeconds(3)).GET().build()
            http.send(req, HttpResponse.BodyHandlers.ofString()).body()
        } catch (e: Exception) {
            return@safe "UNREACHABLE: $url (${e.javaClass.simpleName})"
        }
        filterDomainMetrics(body).ifEmpty { "(no domain metrics)" }
    }

    companion object {
        private val DOMAIN = Regex("^(saga_|outbox_|inventory_|payment_|kafka_consumer_fetch_manager_records_lag_max)")

        fun filterDomainMetrics(prometheusText: String): String =
            prometheusText.lineSequence().filter { DOMAIN.containsMatchIn(it) }.take(200).joinToString("\n")
    }
}
