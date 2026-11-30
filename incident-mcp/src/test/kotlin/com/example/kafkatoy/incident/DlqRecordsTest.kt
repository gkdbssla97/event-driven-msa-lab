package com.example.kafkatoy.incident

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.record.TimestampType
import java.nio.ByteBuffer
import java.util.Optional
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse

class DlqRecordsTest {

    @Test
    fun `original-partition 과 offset 은 바이너리 숫자로 읽는다`() {
        // 문자열로 찍으면 NUL 바이트가 섞이는 값들
        val partition = ByteBuffer.allocate(4).putInt(2).array()
        val offset = ByteBuffer.allocate(8).putLong(17).array()
        assertEquals("2", DlqRecords.headerValue("kafka_dlt-original-partition", partition))
        assertEquals("17", DlqRecords.headerValue("kafka_dlt-original-offset", offset))
        assertContains(DlqRecords.headerValue("kafka_dlt-original-timestamp", ByteBuffer.allocate(8).putLong(0).array()), "1970-01-01T00:00:00Z")
    }

    @Test
    fun `직렬화된 객체 같은 바이너리 헤더는 내용을 숨긴다`() {
        val binary = byteArrayOf(-84, -19, 0, 5, 115, 114, 0, 1, 2, 3)
        assertEquals("<binary 10 bytes>", DlqRecords.headerValue("springDeserializerExceptionValue", binary))
    }

    @Test
    fun `스택트레이스는 첫 줄과 Caused by 만 남긴다`() {
        val trace = """
            org.springframework.kafka.listener.ListenerExecutionFailedException: Listener failed
            	at org.springframework.kafka.listener.KafkaMessageListenerContainer.decorate(KafkaMessageListenerContainer.java:2996)
            Caused by: com.fasterxml.jackson.core.JsonParseException: Unexpected character ('#' (code 35))
            	at com.fasterxml.jackson.core.JsonParser._constructError(JsonParser.java:2584)
        """.trimIndent()
        assertEquals(
            "org.springframework.kafka.listener.ListenerExecutionFailedException: Listener failed | " +
                "Caused by: com.fasterxml.jackson.core.JsonParseException: Unexpected character ('#' (code 35))",
            DlqRecords.summarizeStacktrace(trace),
        )
    }

    @Test
    fun `레코드 요약에 NUL 바이트가 남지 않는다`() {
        val headers = RecordHeaders()
            .add("kafka_dlt-original-topic", "order-created".toByteArray())
            .add("kafka_dlt-original-partition", ByteBuffer.allocate(4).putInt(1).array())
            .add("kafka_dlt-original-offset", ByteBuffer.allocate(8).putLong(42).array())
            .add("kafka_dlt-exception-message", "bad\u0000payload".toByteArray())
        val record = ConsumerRecord(
            "order-created.DLQ", 1, 3L, 1_700_000_000_000L, TimestampType.CREATE_TIME, 0, 0,
            "order-1".toByteArray(), "{broken".toByteArray(), headers, Optional.empty(),
        )
        val text = DlqRecords.describe(record)
        assertFalse(text.contains('\u0000'))
        assertContains(text, "header kafka_dlt-original-partition: 1")
        assertContains(text, "header kafka_dlt-original-offset: 42")
        assertContains(text, "header kafka_dlt-exception-message: badpayload")
        assertContains(text, "key: order-1")
    }
}
