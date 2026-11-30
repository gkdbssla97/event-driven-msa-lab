package com.example.kafkatoy.incident

/**
 * 서비스 로그의 마지막 기동 구간과 프로세스 생존 여부로 "어떻게 멈췄는가"를 판정한다.
 *
 * S1 진단에서 모델이 정상 종료(SIGTERM → 스프링 종료 절차)와 비정상 종료(SIGKILL, OOM, 크래시)를
 * 구분하지 못했다. 둘은 로그에 남는 흔적이 다르다.
 *  - 정상 종료: Tomcat graceful shutdown, Hikari 풀 종료 같은 종료 절차 로그가 기동 이후에 찍힌다.
 *  - 비정상 종료: 종료 절차 로그 없이 끊기거나, OutOfMemoryError·JVM fatal error 같은 흔적이 남는다.
 */
object ServiceLifecycle {

    enum class State(val meaning: String) {
        RUNNING("프로세스 실행 중"),
        STOPPED_GRACEFULLY("정상 종료: 스프링 종료 절차 로그가 남아 있음(SIGTERM·운영자 중지·스케일 다운에 해당, 크래시 아님)"),
        CRASHED("비정상 종료: 기동 이후 치명적 오류 로그가 있고 프로세스가 없음"),
        FAILED_TO_START("기동 실패: 기동 완료 로그 없이 오류로 끝남"),
        TERMINATED_WITHOUT_SHUTDOWN_LOG("비정상 종료 추정: 프로세스가 없는데 종료 절차 로그가 없음(SIGKILL, OOM killer, 호스트 중단 등)"),
        UNKNOWN("판정 불가: 로그와 프로세스 정보가 없음"),
    }

    /** 앱 로그(스프링 부트 기본 형식)에서 확인한 실제 종료 절차 문구 */
    val SHUTDOWN_SIGNS = listOf(
        "Commencing graceful shutdown",
        "Graceful shutdown complete",
        "Shutdown initiated...",
        "Shutdown completed.",
        "Closing JPA EntityManagerFactory",
    )

    val CRASH_SIGNS = listOf(
        "java.lang.OutOfMemoryError",
        "A fatal error has been detected by the Java Runtime Environment",
        "APPLICATION FAILED TO START",
        "Application run failed",
    )

    const val START_MARKER_PREFIX = "===== "
    private const val STARTED_SIGN = "Started "

    data class Verdict(
        val state: State,
        val lastStartMarker: String?,
        val startedLine: String?,
        val evidence: List<String>,
        val lastLogLine: String?,
    )

    /**
     * @param lines 서비스 로그 전체 줄
     * @param processAlive pid 파일의 프로세스가 살아 있으면 true, 죽었으면 false, pid 파일이 없으면 null
     */
    fun analyze(service: String, lines: List<String>, processAlive: Boolean?): Verdict {
        val marker = "$START_MARKER_PREFIX$service start "
        val startIdx = lines.indexOfLast { it.startsWith(marker) }
        val segment = if (startIdx >= 0) lines.subList(startIdx + 1, lines.size) else lines
        val started = segment.firstOrNull { it.contains(STARTED_SIGN) && it.contains("Application in ") }
        val shutdown = segment.filter { line -> SHUTDOWN_SIGNS.any { line.contains(it) } }
        val crash = segment.filter { line -> CRASH_SIGNS.any { line.contains(it) } }
        val last = segment.lastOrNull { it.isNotBlank() }

        val state = when {
            processAlive == true -> State.RUNNING
            segment.isEmpty() && processAlive == null -> State.UNKNOWN
            crash.isNotEmpty() && started == null -> State.FAILED_TO_START
            crash.isNotEmpty() -> State.CRASHED
            shutdown.isNotEmpty() -> State.STOPPED_GRACEFULLY
            started == null && processAlive == null -> State.UNKNOWN
            else -> State.TERMINATED_WITHOUT_SHUTDOWN_LOG
        }
        val evidence = (crash + shutdown).distinct().takeLast(6)
        return Verdict(state, lines.getOrNull(startIdx), started, evidence, last)
    }
}
