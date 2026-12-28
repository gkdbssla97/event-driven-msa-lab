package com.example.kafkatoy.incident

import com.fasterxml.jackson.databind.ObjectMapper
import io.modelcontextprotocol.json.jackson.JacksonMcpJsonMapper
import io.modelcontextprotocol.server.McpServer
import io.modelcontextprotocol.server.McpServerFeatures
import io.modelcontextprotocol.server.transport.StdioServerTransportProvider
import io.modelcontextprotocol.spec.McpSchema
import java.io.PipedInputStream
import java.io.PipedOutputStream
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread
import kotlin.test.Test
import kotlin.test.assertEquals

class SerializedStdioTransportTest {

    @Test
    fun `동시에 끝난 도구 호출의 응답이 모두 돌아온다`() {
        val mapper = ObjectMapper()
        val json = JacksonMcpJsonMapper(mapper)
        val toServer = PipedOutputStream()
        val fromServer = PipedInputStream(1 shl 16)
        val transport = SerializedStdioTransport(
            StdioServerTransportProvider(json, PipedInputStream(toServer, 1 shl 16), PipedOutputStream(fromServer)),
        )

        // 한 묶음의 호출이 모두 도착해야 함께 끝난다. 응답을 보내는 시점을 겹치게 만든다.
        val barrier = CyclicBarrier(CALLS)
        val tool = McpServerFeatures.SyncToolSpecification.builder()
            .tool(McpSchema.Tool.builder().name("wait").inputSchema(json, """{"type":"object"}""").build())
            .callHandler { _, _ ->
                barrier.await(5, TimeUnit.SECONDS)
                McpSchema.CallToolResult.builder().addTextContent("ok").build()
            }
            .build()
        val server = McpServer.sync(transport).serverInfo("test", "0").tools(tool).build()

        val received = LinkedBlockingQueue<Int>()
        thread(isDaemon = true) {
            runCatching {
                fromServer.bufferedReader().forEachLine { line -> mapper.readTree(line)["id"]?.let { received.add(it.asInt()) } }
            }
        }
        fun send(message: String) = toServer.run { write((message + "\n").toByteArray()); flush() }

        try {
            send("""{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"t","version":"0"}}}""")
            assertEquals(0, received.poll(5, TimeUnit.SECONDS))
            send("""{"jsonrpc":"2.0","method":"notifications/initialized"}""")

            repeat(ROUNDS) { round ->
                val ids = (1..CALLS).map { round * CALLS + it }.toSet()
                ids.forEach { send("""{"jsonrpc":"2.0","id":$it,"method":"tools/call","params":{"name":"wait","arguments":{}}}""") }
                val answered = ids.mapNotNull { received.poll(5, TimeUnit.SECONDS) }.toSet()
                assertEquals(ids, answered, "round $round")
            }
        } finally {
            toServer.close()
            server.close()
        }
    }

    private companion object {
        const val CALLS = 4
        const val ROUNDS = 50
    }
}
