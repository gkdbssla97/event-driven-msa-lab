import org.jetbrains.kotlin.gradle.dsl.JvmTarget

// 장애 원인 추적 도우미 2단계: claude -p 가 진단할 때 쓰는 읽기 전용 MCP 서버(stdio).
// 레포에서 유일한 Kotlin 모듈이다.
plugins {
    id("org.springframework.boot")
    id("io.spring.dependency-management")
    kotlin("jvm")
    kotlin("plugin.spring")
}

// Spring AI 1.1.x 는 Spring Boot 3.5 기준으로 빌드돼 있다(spring-ai-starter-mcp-server 1.1.8 POM의
// spring-boot-starter 3.5.15). 다른 서비스는 Boot 3.4.5 그대로 두고, 이 모듈만 3.5 BOM으로 맞춘다.
dependencyManagement {
    imports {
        mavenBom("org.springframework.boot:spring-boot-dependencies:3.5.16")
        mavenBom("org.springframework.ai:spring-ai-bom:1.1.8")
    }
}

dependencies {
    implementation("org.springframework.ai:spring-ai-starter-mcp-server")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.apache.kafka:kafka-clients")
    implementation("com.fasterxml.jackson.module:jackson-module-kotlin")
    implementation("org.jetbrains.kotlin:kotlin-reflect")
    runtimeOnly("com.mysql:mysql-connector-j")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.jetbrains.kotlin:kotlin-test-junit5")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    compilerOptions {
        jvmTarget = JvmTarget.JVM_21
        freeCompilerArgs.add("-Xjsr305=strict")
        // 도구 메서드의 파라미터 이름이 MCP 입력 스키마의 필드 이름이 된다.
        javaParameters = true
    }
}
