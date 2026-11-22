package com.example.kafkatoy.incident

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.ConfigurationPropertiesScan
import org.springframework.boot.runApplication
import java.nio.file.Path

// DB가 두 개(order, payment)라 기본 DataSource 자동 구성은 끈다. 연결은 DbTools 가 직접 만든다.
@SpringBootApplication(exclude = [DataSourceAutoConfiguration::class])
@ConfigurationPropertiesScan
class IncidentMcpApplication

fun main(args: Array<String>) {
    runApplication<IncidentMcpApplication>(*args)
}

@ConfigurationProperties("incident")
data class IncidentProperties(
    /** local-stack.sh 의 RUN_DIR. <svc>.pid 와 logs/<svc>.log 가 여기에 있다. */
    val runDir: Path,
    /** 서비스 이름 → base URL (order-service, payment-service, inventory-service) */
    val services: Map<String, String>,
    /** order, payment */
    val db: Map<String, Db>,
    val kafkaBootstrap: String,
) {
    data class Db(val url: String, val username: String, val password: String)

    val logDir: Path get() = runDir.resolve("logs")

    fun requireService(name: String): String =
        services[name] ?: throw IllegalArgumentException("service must be one of ${services.keys}")
}
