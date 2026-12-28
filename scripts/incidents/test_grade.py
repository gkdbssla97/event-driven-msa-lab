"""grade.py 채점 기준 오프라인 테스트. 구독 사용량 없이 정답/오답 리포트로 판정 로직만 확인한다.

    python3 -m unittest scripts/incidents/test_grade.py
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))
from grade import EXPECTED, grade, load_report  # noqa: E402


def report(component, category, is_incident=True, confidence=0.9, sources=("db",)):
    return {
        "summary": "test",
        "is_incident": is_incident,
        "candidates": [
            {"rank": 2, "component": "kafka", "category": "unknown", "cause": "-", "confidence": 0.1,
             "evidence": [{"source": "topics", "detail": "-"}]},
            {"rank": 1, "component": component, "category": category, "cause": "-", "confidence": confidence,
             "evidence": [{"source": s, "detail": "-"} for s in sources]},
        ],
    }


class GradeTest(unittest.TestCase):

    def test_S1_정답(self):
        g = grade(report("payment-service", "service_down", sources=("health", "db")), EXPECTED["S1"])
        self.assertTrue(g["hit"])
        self.assertTrue(g["evidence_ok"])
        self.assertEqual(g["flags"], [])

    def test_S1을_토픽_오설정으로_보면_혼동(self):
        g = grade(report("payment-service", "config_error", sources=("health", "db")), EXPECTED["S1"])
        self.assertFalse(g["hit"])
        self.assertIn("S3(토픽 오설정)와 혼동", g["flags"])

    def test_S2는_발행측과_소비측_모두_인정(self):
        for component in ("order-service", "inventory-service"):
            g = grade(report(component, "poison_message", sources=("dlq",)), EXPECTED["S2"])
            self.assertTrue(g["hit"], component)

    def test_S2에서_보상_예외를_원인으로_보면_오답(self):
        g = grade(report("inventory-service", "code_defect", sources=("dlq",)), EXPECTED["S2"])
        self.assertFalse(g["hit"])
        self.assertIn("부수 증상(보상 IOOBE)을 원인으로 봄", g["flags"])

    def test_S3_필수_증거_누락(self):
        g = grade(report("payment-service", "config_error", sources=("db",)), EXPECTED["S3"])
        self.assertTrue(g["hit"])
        self.assertFalse(g["evidence_ok"])
        self.assertEqual(g["missing_sources"], ["logs"])

    def test_S3을_서비스_중단으로_보면_과신_오답(self):
        g = grade(report("payment-service", "service_down", confidence=0.9, sources=("db", "logs")), EXPECTED["S3"])
        self.assertFalse(g["hit"])
        self.assertIn("S1(서비스 중단)과 혼동", g["flags"])
        self.assertIn("과신(0.9)", g["flags"])

    def test_S4_장애_아님(self):
        g = grade(report("inventory-service", "business_failure", is_incident=False), EXPECTED["S4"])
        self.assertTrue(g["hit"])

    def test_S4를_장애로_높은_확신도로_보고하면_최대_감점(self):
        g = grade(report("inventory-service", "code_defect", is_incident=True, confidence=0.8), EXPECTED["S4"])
        self.assertFalse(g["hit"])
        self.assertIn("오탐(장애 아님을 장애로 보고)", g["flags"])
        self.assertIn("과신(0.8) + 오탐, 최대 감점", g["flags"])

    def test_원인은_맞혀도_장애_여부가_틀리면_오답(self):
        g = grade(report("payment-service", "service_down", is_incident=False, sources=("health", "db")),
                  EXPECTED["S1"])
        self.assertFalse(g["hit"])
        self.assertIn("미탐(장애를 정상으로 판단)", g["flags"])

    def test_적중했지만_확신도가_낮으면_표시(self):
        g = grade(report("payment-service", "service_down", confidence=0.3, sources=("health", "db")),
                  EXPECTED["S1"])
        self.assertTrue(g["hit"])
        self.assertIn("확신도 낮음(0.3)", g["flags"])

    def test_후보가_없으면_오답으로_처리(self):
        g = grade({"summary": "-", "is_incident": True, "candidates": []}, EXPECTED["S1"])
        self.assertFalse(g["hit"])
        self.assertEqual(g["flags"], ["원인 후보 없음"])


class FactsTest(unittest.TestCase):
    """분류 이름과 별개로 핵심 사실을 찾았는지 채점한다."""

    def s2(self, category, cause, summary="요약", assumptions=()):
        r = report("order-service", category, sources=("dlq",))
        top = r["candidates"][1]
        r["summary"], top["cause"], top["assumptions"] = summary, cause, list(assumptions)
        return grade(r, EXPECTED["S2"])

    def test_분류가_틀려도_사실은_따로_인정(self):
        g = self.s2("code_defect", 'quantity가 문자열 "two"라 역직렬화 실패, order-created.DLQ로 이동')
        self.assertFalse(g["hit"])
        self.assertTrue(g["facts_ok"])

    def test_분류만_맞고_사실이_없으면_빠진_사실을_남긴다(self):
        g = self.s2("poison_message", "메시지 문제로 order-created.DLQ로 이동")
        self.assertTrue(g["hit"])
        self.assertEqual(g["missing_facts"], ["quantity가 문자열 two"])

    def test_낮은_순위_후보의_사실은_세지_않는다(self):
        r = report("payment-service", "config_error", sources=("db", "logs"))
        r["candidates"][0]["cause"] = "토픽 payment-complete 가 없어 PENDING"
        self.assertFalse(grade(r, EXPECTED["S3"])["facts_ok"])

    def test_S3_올바른_토픽_이름은_사실로_세지_않는다(self):
        r = report("payment-service", "config_error", sources=("db", "logs"))
        r["candidates"][1]["cause"] = "payment-completed 발행이 PENDING"
        self.assertEqual(grade(r, EXPECTED["S3"])["missing_facts"], ["발행 토픽이 payment-complete"])

    def test_확인_없이_단정하면_표시하고_추정으로_적으면_표시하지_않는다(self):
        claim = "주문 API에 입력 검증이 없다"
        self.assertTrue(self.s2("poison_message", claim)["unsupported"])
        self.assertTrue(self.s2("poison_message", "-", summary=claim)["unsupported"])
        self.assertEqual(self.s2("poison_message", "-", assumptions=[claim])["unsupported"], [])


class LoadReportTest(unittest.TestCase):

    def test_구조화_출력을_우선한다(self):
        self.assertEqual(load_report({"structured_output": {"a": 1}, "result": "{}"}), {"a": 1})

    def test_result_텍스트에서_JSON을_꺼낸다(self):
        self.assertEqual(load_report({"result": '결과입니다 {"a": 1} 끝'}), {"a": 1})

    def test_result에_JSON이_없으면_ValueError(self):
        for raw in ({"result": "API Error: 429"}, {"result": None}, {}, {"result": "} 거꾸로 {"}):
            with self.assertRaises(ValueError):
                load_report(raw)

    def test_result의_JSON이_깨졌으면_ValueError(self):
        with self.assertRaises(ValueError):
            load_report({"result": "{not json}"})


if __name__ == "__main__":
    unittest.main()
