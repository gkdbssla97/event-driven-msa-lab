package com.example.kafkatoy.incident

import java.io.BufferedReader
import java.io.InputStreamReader
import java.nio.charset.CodingErrorAction
import java.nio.file.Files
import java.nio.file.Path

/** 도구 출력 공통 규칙: 한 줄 최대 길이, 제어 문자 제거, 예외는 "error: ..." 텍스트로 돌려준다. */
object Text {
    const val MAX_LINE = 400

    /** 줄바꿈·탭을 공백으로 바꾸고 나머지 제어 문자(NUL 포함)는 버린다. */
    fun oneLine(s: String?, max: Int = MAX_LINE): String {
        if (s == null) return "NULL"
        val cleaned = buildString(s.length) {
            for (c in s) when {
                c == '\n' || c == '\r' || c == '\t' -> append(' ')
                c.isISOControl() -> {}
                else -> append(c)
            }
        }
        return if (cleaned.length > max) cleaned.take(max) + "…" else cleaned
    }

    fun safe(block: () -> String): String =
        try {
            block()
        } catch (e: IllegalArgumentException) {
            "error: ${e.message}"
        } catch (e: Exception) {
            var root: Throwable = e
            while (root.cause != null && root.cause !== root) root = root.cause!!
            val cause = if (root === e) "" else " (cause: ${root.javaClass.simpleName}: ${oneLine(root.message, 200)})"
            "error: ${e.javaClass.simpleName}: ${oneLine(e.message, 200)}$cause"
        }

    fun clampLines(n: Int?, default: Int = 20, max: Int = 50): Int = (n ?: default).coerceIn(1, max)

    /** 깨진 바이트가 있어도 멈추지 않고 읽는다. */
    fun reader(path: Path): BufferedReader {
        val decoder = Charsets.UTF_8.newDecoder()
            .onMalformedInput(CodingErrorAction.REPLACE)
            .onUnmappableCharacter(CodingErrorAction.REPLACE)
        return BufferedReader(InputStreamReader(Files.newInputStream(path), decoder))
    }

    /** 조건에 맞는 줄 중 마지막 n 개 */
    fun lastLines(path: Path, n: Int, filter: (String) -> Boolean = { true }): List<String> {
        val buf = ArrayDeque<String>(n)
        reader(path).useLines { lines ->
            for (line in lines) if (filter(line)) {
                if (buf.size == n) buf.removeFirst()
                buf.addLast(line)
            }
        }
        return buf.toList()
    }
}
