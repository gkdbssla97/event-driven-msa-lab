package com.example.kafkatoy.incident

import kotlin.test.Test
import kotlin.test.assertEquals

class MetricToolsTest {

    @Test
    fun `도메인 지표만 남기고 JVM 지표와 주석은 버린다`() {
        val body = """
            # HELP saga_swept_total
            # TYPE saga_swept_total counter
            saga_swept_total{application="order-service"} 1.0
            jvm_memory_used_bytes{area="heap"} 1.0E7
            outbox_pending{application="order-service"} 0.0
            kafka_consumer_fetch_manager_records_lag_max{client_id="c"} 3.0
        """.trimIndent()
        assertEquals(
            listOf(
                "saga_swept_total{application=\"order-service\"} 1.0",
                "outbox_pending{application=\"order-service\"} 0.0",
                "kafka_consumer_fetch_manager_records_lag_max{client_id=\"c\"} 3.0",
            ).joinToString("\n"),
            MetricTools.filterDomainMetrics(body),
        )
    }
}
