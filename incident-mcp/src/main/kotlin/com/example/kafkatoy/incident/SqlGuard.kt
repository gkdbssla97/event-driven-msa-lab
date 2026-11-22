package com.example.kafkatoy.incident

/**
 * db_select 도구의 입력 검사. 진짜 방어선은 SELECT 권한만 있는 DB 계정과 읽기 전용 연결이고,
 * 여기서는 한 문장짜리 조회만 받도록 모양을 거른다.
 */
object SqlGuard {
    private val VERB = Regex("^(SELECT|SHOW|DESCRIBE|DESC|EXPLAIN)\\s", RegexOption.IGNORE_CASE)
    private val FORBIDDEN_TOKENS = listOf(";", "--", "/*", "#", "\\", "`")
    private val FORBIDDEN_CLAUSES = listOf(
        "INTO OUTFILE", "INTO DUMPFILE", "FOR UPDATE", "FOR SHARE", "LOCK IN",
        "SLEEP(", "BENCHMARK(", "GET_LOCK(", "LOAD_FILE(",
    )

    /** 통과하면 정규화한 SQL(끝의 ; 하나 제거, 공백 정리)을 돌려준다. */
    fun check(sql: String): String {
        val normalized = sql.trim().removeSuffix(";").replace(Regex("\\s+"), " ").trim()
        require(normalized.isNotEmpty()) { "empty SQL" }
        require(normalized.none { it.isISOControl() }) { "SQL contains control characters" }
        FORBIDDEN_TOKENS.firstOrNull { normalized.contains(it) }?.let {
            throw IllegalArgumentException("single statement only, no comments: '$it' is not allowed")
        }
        require(VERB.containsMatchIn(normalized)) { "only SELECT/SHOW/DESCRIBE/EXPLAIN are allowed" }
        val upper = normalized.uppercase().replace(Regex("\\s*\\(\\s*"), "(")
        FORBIDDEN_CLAUSES.firstOrNull { upper.contains(it) }?.let {
            throw IllegalArgumentException("disallowed clause: $it")
        }
        return normalized
    }
}
