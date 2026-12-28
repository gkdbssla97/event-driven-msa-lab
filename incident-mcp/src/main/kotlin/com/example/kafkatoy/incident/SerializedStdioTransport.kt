package com.example.kafkatoy.incident

import com.fasterxml.jackson.databind.ObjectMapper
import io.modelcontextprotocol.json.jackson.JacksonMcpJsonMapper
import io.modelcontextprotocol.server.transport.StdioServerTransportProvider
import io.modelcontextprotocol.spec.McpSchema
import io.modelcontextprotocol.spec.McpServerSession
import io.modelcontextprotocol.spec.McpServerTransport
import io.modelcontextprotocol.spec.McpServerTransportProvider
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import reactor.core.publisher.Mono
import reactor.core.scheduler.Schedulers

/**
 * 응답을 한 스레드에서 차례로 보내는 stdio 전송.
 *
 * MCP Java SDK 0.18.x 의 stdio 전송은 두 스레드가 동시에 응답을 보내면 한쪽을 버린다(Failed to enqueue message).
 * 클라이언트는 오지 않는 응답을 계속 기다린다. SDK 2.1.0 에서 고쳐졌으므로 그 버전으로 올리면 이 파일을 지운다.
 * https://github.com/modelcontextprotocol/java-sdk/pull/935
 */
class SerializedStdioTransport(
    private val delegate: McpServerTransportProvider,
) : McpServerTransportProvider by delegate {

    override fun setSessionFactory(factory: McpServerSession.Factory) =
        delegate.setSessionFactory { transport -> factory.create(SerializedTransport(transport)) }

    // Kotlin 의 by 위임은 Java 인터페이스의 default 메서드를 넘기지 않아 직접 넘긴다.
    override fun protocolVersions(): List<String> = delegate.protocolVersions()

    override fun close() = delegate.close()

    private class SerializedTransport(
        private val delegate: McpServerTransport,
    ) : McpServerTransport by delegate {

        private val sender = Schedulers.newSingle("stdio-send", true)

        override fun sendMessage(message: McpSchema.JSONRPCMessage): Mono<Void> =
            delegate.sendMessage(message).subscribeOn(sender)

        override fun protocolVersions(): List<String> = delegate.protocolVersions()

        override fun closeGracefully(): Mono<Void> = delegate.closeGracefully().doFinally { sender.dispose() }

        override fun close() {
            delegate.close()
            sender.dispose()
        }
    }
}

@Configuration
class StdioTransportConfig {

    /** Spring AI 자동 구성의 stdio 전송을 대신한다. */
    @Bean
    fun stdioServerTransport(@Qualifier("mcpServerObjectMapper") objectMapper: ObjectMapper): McpServerTransportProvider =
        SerializedStdioTransport(StdioServerTransportProvider(JacksonMcpJsonMapper(objectMapper)))
}
