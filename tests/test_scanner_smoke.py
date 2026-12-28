import json
import os
import tempfile
import unittest

import realtime_signal_engine as rse
import scanner


class TestDart3TrackScanner(unittest.TestCase):
    def setUp(self):
        self.rules = rse.load_signal_rules("dart_signal_rules.json")

    def test_pattern_matching_and_dedup(self):
        disclosures = [
            {"rcept_no": "20261228000010", "rcept_dt": "20261228", "stock_code": "005960", "corp_name": "동부건설", "report_nm": "단일판매ㆍ공급계약체결", "flr_nm": "동부건설"},
            {"rcept_no": "20261228000020", "rcept_dt": "20261228", "stock_code": "005960", "corp_name": "동부건설", "report_nm": "[기재정정]단일판매ㆍ공급계약체결", "flr_nm": "동부건설"},
            {"rcept_no": "20261228000030", "rcept_dt": "20261228", "stock_code": "999999", "corp_name": "테스트스팩10호", "report_nm": "주식소각결정", "flr_nm": "테스트스팩10호"},
            {"rcept_no": "20261228000040", "rcept_dt": "20261228", "stock_code": "123456", "corp_name": "보통기업", "report_nm": "자기주식처분결정", "flr_nm": "보통기업"},
            {"rcept_no": "20261228000050", "rcept_dt": "20261228", "stock_code": "005930", "corp_name": "삼성전자", "report_nm": "횡령ㆍ배임혐의발생", "flr_nm": "삼성전자"},
        ]
        hits, new_nos = rse.match_disclosures(
            disclosures=disclosures,
            rules=self.rules,
            watchlist_codes={"005930"},
            already_alerted=set(),
            exclude_spac_and_reit=True,
            alert_bearish_for_all_market=False,
        )
        # 스팩 제외, 미보유 악재(123456) 제외, 동일종목 정정 병합(005960) -> 총 2건
        self.assertEqual(len(hits), 2)
        db_hit = [h for h in hits if h["stock_code"] == "005960"][0]
        self.assertEqual(db_hit["rcept_no"], "20261228000020")
        self.assertTrue(db_hit["is_correction"])
        self.assertEqual(db_hit["merged_count"], 2)
        self.assertIn("20261228000050", new_nos)

    def test_alert_state_persistence_and_retention(self):
        with tempfile.TemporaryDirectory() as td:
            p = os.path.join(td, "alerted.json")
            rse.save_alerted_state("2026-12-20", {"111"}, state_path=p, retention_days=3)
            rse.save_alerted_state("2026-12-28", {"222"}, state_path=p, retention_days=3)
            with open(p, "r", encoding="utf-8") as f:
                data = json.load(f)
            self.assertNotIn("2026-12-20", data)
            self.assertEqual(data["2026-12-28"], ["222"])
            self.assertEqual(rse.get_all_alerted_nos(p), {"222"})

    def test_extract_disclosure_context_mock(self):
        class MockDart:
            def document(self, rno):
                if rno == "1":
                    return "<html><body>2026-12-28 16:42 매출액 대비(%) 25.28 선급금 유</body></html>"
                if rno == "2":
                    return "<html><body>기취득 보유 자기주식 소각 결정</body></html>"
                return "<html><body>제3자배정 시설자금 유상증자</body></html>"

        md = MockDart()
        criteria = json.load(open("criteria.json", "r", encoding="utf-8"))

        c1 = scanner.extract_disclosure_context(
            md,
            {"rcept_no": "1", "rcept_dt": "20261228", "report_nm": "단일판매ㆍ공급계약체결", "signal_code": "BIG_CONTRACT", "pattern_id": "[P-02]", "check_note": ""},
            criteria,
        )
        self.assertEqual(c1["refined_pattern_id"], "[P-02A]")
        self.assertAlmostEqual(c1["sales_ratio_pct"], 25.28)
        self.assertTrue(c1["has_advance_payment"])
        self.assertIn("16:42 KST", c1["rcept_time_kst"])

        c2 = scanner.extract_disclosure_context(
            md,
            {"rcept_no": "2", "rcept_dt": "20261228", "report_nm": "주식소각결정", "signal_code": "BUYBACK_BURN", "pattern_id": "[P-01A]", "check_note": ""},
            criteria,
        )
        self.assertTrue(c2["is_burn_purpose"])
        self.assertTrue(c2["is_existing_treasury_burn"])

        c3 = scanner.extract_disclosure_context(
            md,
            {"rcept_no": "3", "rcept_dt": "20261228", "report_nm": "유상증자결정", "signal_code": "RIGHTS_OR_MAJOR_CHANGE", "pattern_id": "[P-07A]", "check_note": ""},
            criteria,
        )
        self.assertEqual(c3["rights_type"], "제3자배정")

    def test_scoring_and_html_links(self):
        hit = {"signal_code": "BUYBACK_BURN", "category": "BULLISH", "is_burn_purpose": True, "sales_ratio_pct": None}
        sc = scanner.score_stock_30({"pbr": 0.42, "per": 6.5, "div_yield_pct": 5.2, "roe_pct": 14.0}, hit)
        self.assertGreaterEqual(sc["total_30"], 20.0)
        res = scanner.run_scanner(mode="scheduled", dry_run=True)
        self.assertEqual(res["hit_count"], 2)
        with open("reports/latest_report_scheduled.html", "r", encoding="utf-8") as f:
            html_txt = f.read()
        self.assertIn("https://finance.naver.com/item/main.naver?code=005930", html_txt)
        self.assertIn("https://dart.fss.or.kr/dsaf001/main.do?rcpNo=", html_txt)
        self.assertIn("구루 · 저자 주목 코멘트", html_txt)


if __name__ == "__main__":
    unittest.main()
