package com.example.kafkatoy.incident

import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.springaicommunity.mcp.annotation.McpTool
import org.springaicommunity.mcp.annotation.McpToolParam
import org.springframework.stereotype.Component
import java.nio.ByteBuffer
import java.time.Duration
import java.time.Instant
import java.util.Properties
import java.util.concurrent.TimeUnit

@Component
class KafkaTools(private val props: IncidentProperties) {

    @McpTool(
        name = "topics",
        description = "Kafka 토픽 목록(파티션 수, 누적 메시지 수)과 컨슈머 그룹별 미처리(lag) 메시지 수를 본다. 브로커는 토픽 자동 생성이 꺼져 있다. 근거 출처: topics",
        annotations = McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false),
    )
    fun topics(): String = Text.safe {
        admin().use { admin ->
            val names = admin.listTopics().names().get(TIMEOUT_S, TimeUnit.SECONDS).sorted()
            val partitions = admin.describeTopics(names).allTopicNames().get(TIMEOUT_S, TimeUnit.SECONDS)
                .flatMap { (t, d) -> d.partitions().map { TopicPartition(t, it.partition()) } }
            val ends = consumer().use { it.endOffsets(partitions, Duration.ofSeconds(TIMEOUT_S)) }
            val out = StringBuilder("## topics (name, partitions, messages = sum of end offsets)\n")
            names.forEach { t ->
                val tps = partitions.filter { it.topic() == t }
                out.append("$t\t${tps.size}\t${tps.sumOf { ends[it] ?: 0L }}\n")
            }
            // state: Stable = 소비자가 붙어 있음, Empty = 활성 멤버 없음(그룹 소비자가 모두 내려감)
            out.append("\n## consumer group lag (group, state, topic, committed, end, lag)\n")
            val groups = admin.listConsumerGroups().all().get(TIMEOUT_S, TimeUnit.SECONDS)
                .associate { it.groupId() to it.state().map { s -> s.toString() }.orElse("?") }.toSortedMap()
            groups.forEach { (g, state) ->
                val committed = admin.listConsumerGroupOffsets(g).partitionsToOffsetAndMetadata().get(TIMEOUT_S, TimeUnit.SECONDS)
                if (committed.isEmpty()) out.append("$g\t$state\t(no committed offsets)\n")
                committed.entries.groupBy { it.key.topic() }.toSortedMap().forEach { (topic, entries) ->
                    val c = entries.sumOf { it.value?.offset() ?: 0L }
                    val e = entries.sumOf { ends[it.key] ?: 0L }
                    out.append("$g\t$state\t$topic\t$c\t$e\t${e - c}\n")
                }
            }
            if (groups.isEmpty()) out.append("(no consumer groups)\n")
            out.toString().trimEnd()
        }
    }

    @McpTool(
        name = "dlq_lookup",
        description = "DLQ 토픽(<원본토픽>.DLQ)을 처음부터 읽어 key(= orderId)가 같은 레코드의 원본 토픽·파티션·오프셋, 예외 클래스·메시지·원인(Caused by), 값 앞부분을 보여 준다. key를 비우면 최근 레코드 10개를 요약한다. 근거 출처: dlq",
        annotations = McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false),
    )
    fun dlqLookup(
        @McpToolParam(description = "DLQ 토픽 이름, 예: order-created.DLQ") topic: String,
        @McpToolParam(description = "레코드 key(주문 ID). 비우면 최근 10개", required = false) key: String?,
    ): String = Text.safe {
        require(DLQ_TOPIC.matches(topic)) { "topic must look like <name>.DLQ" }
        if (!key.isNullOrBlank()) DbTools.checkId(key)
        val records = readAll(topic)
        val picked = if (key.isNullOrBlank()) records.takeLast(10) else records.filter { it.key()?.let(::String) == key }
        when {
            records.isEmpty() -> "(no records in $topic)"
            picked.isEmpty() -> "(no record with key $key in $topic; ${records.size} records scanned)"
            else -> picked.joinToString("\n\n") { DlqRecords.describe(it) }
        }
    }

    /** 그룹 없이 assign 해서 읽으므로 커밋 오프셋을 남기지 않는다. */
    private fun readAll(topic: String): List<ConsumerRecord<ByteArray, ByteArray>> = consumer().use { c ->
        val tps = c.partitionsFor(topic, Duration.ofSeconds(TIMEOUT_S)).map { TopicPartition(topic, it.partition()) }
        require(tps.isNotEmpty()) { "topic $topic does not exist" }
        c.assign(tps)
        c.seekToBeginning(tps)
        val end = c.endOffsets(tps)
        val out = mutableListOf<ConsumerRecord<ByteArray, ByteArray>>()
        val deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos()
        while (tps.any { c.position(it) < (end[it] ?: 0L) } && System.nanoTime() < deadline && out.size < MAX_SCAN) {
            c.poll(Duration.ofMillis(500)).forEach { out += it }
        }
        out.sortedBy { it.timestamp() }
    }

    private fun admin(): Admin = Admin.create(Properties().apply {
        put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, props.kafkaBootstrap)
        put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000)
        put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 8_000)
    })

    private fun consumer() = KafkaConsumer<ByteArray, ByteArray>(Properties().apply {
        put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, props.kafkaBootstrap)
        put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false)
        put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer::class.java)
        put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer::class.java)
        put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 8_000)
    })

    companion object {
        private const val TIMEOUT_S = 8L
        private const val MAX_SCAN = 5_000
        private val DLQ_TOPIC = Regex("^[a-z-]+\\.DLQ$")
    }
}

/**
 * Spring Kafka DeadLetterPublishingRecoverer 가 붙이는 kafka_dlt-* 헤더 해석.
 * original-partition(int 4바이트), original-offset·original-timestamp(long 8바이트)는 숫자를 빅엔디언 바이너리로
 * 담고 있어 문자열로 찍으면 NUL 바이트가 섞인다. 이름으로 구분해 숫자로 읽고, 나머지는 텍스트로 읽되 제어 문자를 버린다.
 */
object DlqRecords {
    private val INT_HEADERS = setOf("kafka_dlt-original-partition")
    private val LONG_HEADERS = setOf("kafka_dlt-original-offset", "kafka_dlt-original-timestamp")

    fun headerValue(name: String, value: ByteArray?): String {
        if (value == null) return "null"
        if (name in INT_HEADERS && value.size == Int.SIZE_BYTES) return ByteBuffer.wrap(value).int.toString()
        if (name in LONG_HEADERS && value.size == Long.SIZE_BYTES) {
            val n = ByteBuffer.wrap(value).long
            return if (name.endsWith("timestamp")) "$n (${Instant.ofEpochMilli(n)})" else n.toString()
        }
        val text = String(value, Charsets.UTF_8)
        // 직렬화된 자바 객체(예: springDeserializerExceptionValue) 같은 바이너리는 내용을 보여 주지 않는다.
        val printable = text.count { !it.isISOControl() || it == '\n' || it == '\t' }
        if (text.isNotEmpty() && printable < text.length * 0.9) return "<binary ${value.size} bytes>"
        return text
    }

    /** 스택트레이스에서 첫 줄과 Caused by 줄만 남긴다. */
    fun summarizeStacktrace(trace: String): String {
        val lines = trace.lines().map { it.trim() }.filter { it.isNotEmpty() }
        val keep = (listOfNotNull(lines.firstOrNull()) + lines.filter { it.startsWith("Caused by:") }).distinct()
        return keep.joinToString(" | ") { Text.oneLine(it, 300) }
    }

    fun describe(r: ConsumerRecord<ByteArray, ByteArray>): String = buildString {
        appendLine("record: partition=${r.partition()} offset=${r.offset()} timestamp=${Instant.ofEpochMilli(r.timestamp())}")
        appendLine("key: ${r.key()?.let { Text.oneLine(String(it)) } ?: "null"}")
        r.headers().forEach { h ->
            val v = headerValue(h.key(), h.value())
            val shown = if (h.key().endsWith("-stacktrace")) summarizeStacktrace(v) else Text.oneLine(v, 500)
            appendLine("header ${h.key()}: $shown")
        }
        append("value(head): ${r.value()?.let { Text.oneLine(String(it, Charsets.UTF_8), 300) } ?: "null"}")
    }
}
