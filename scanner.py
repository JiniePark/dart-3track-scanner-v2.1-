import argparse
import html
import json
import os
import re
import smtplib
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from email.header import Header
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Any, Dict, List, Optional, Set, Tuple

import pandas as pd
import requests

from realtime_signal_engine import (
    ALERT_STATE_PATH,
    get_all_alerted_nos,
    load_signal_rules,
    match_disclosures,
    save_alerted_state,
)

# 1. OpenDartReader 안전 임포트 (dry-run 환경 지원)
try:
    from opendartreader import OpenDartReader
except ImportError:
    try:
        import OpenDartReader as _odr
        OpenDartReader = _odr if callable(_odr) else getattr(_odr, "OpenDartReader")
    except ImportError:
        OpenDartReader = None

KST = timezone(timedelta(hours=9))
NAVER_M_BASE = "https://m.stock.naver.com/api/stock"
LATEST_CANDIDATES_PATH = "reports/latest_candidates.json"

# 엄격 5색 시맨틱 컬러 제한 (파랑 · 초록 · 빨강 · 보라 · 검정)
C_BLUE = "#1d4ed8"
C_GREEN = "#15803d"
C_RED = "#dc2626"
C_PURPLE = "#7e22ce"
C_BLACK = "#111827"

FIN_SECTOR_KEYWORDS = ("은행", "증권", "보험", "금융지주", "카드", "캐피탈", "저축은행", "자산운용", "신탁")

_NAVER_CACHE: Dict[str, Dict[str, Any]] = {}
_CACHE_LOCK = threading.Lock()
_HTTP = requests.Session()
_HTTP.headers.update({"User-Agent": "Mozilla/5.0"})


def load_json_safe(filepath: str, default_data: Any) -> Any:
    if not os.path.exists(filepath):
        return default_data
    try:
        with open(filepath, "r", encoding="utf-8") as f:
            content = f.read().strip()
        return json.loads(content) if content else default_data
    except Exception as e:
        print(f"[WARN] {filepath} 읽기 예외로 기본값 적용: {e}")
        return default_data


DEFAULT_CRITERIA: Dict[str, Any] = {
    "screening_lookback_days": 90,
    "daily_scan_days": 7,
    "max_corps_to_evaluate": 80,
    "max_detail_fetches_scheduled": 60,
    "max_detail_fetches_realtime": 30,
    "require_positive_net_cash": True,
    "realtime_alert": {
        "min_contract_sales_ratio_pct": 10.0,
        "strong_contract_sales_ratio_pct": 20.0,
        "exclude_spac_and_reit": True,
        "alert_bearish_for_all_market": False,
        "state_retention_days": 3,
    },
    "hard_pass_tracks": {
        "track_a_owner_delist": {
            "min_major_share_pct": 50.0,
            "max_debt_ratio_pct": 70.0,
            "min_net_cash_eok": 1.0,
        },
        "track_b_consortium": {
            "min_major_share_pct": 27.0,
            "max_major_share_pct": 48.5,
            "min_external_fund_pct": 6.5,
            "max_debt_ratio_pct": 75.0,
            "min_net_cash_eok": 1.0,
        },
        "track_c_pef_driven": {
            "min_pef_share_pct": 12.0,
            "min_net_cash_eok": 1.0,
            "exclude_simple_filing": True,
            "exclude_financial_sectors": True,
            "pef_keywords": ["사모", "PEF", "인베스트", "파트너스", "캐피탈", "에쿼티", "유한회사", "유암코", "Fund", "펀드"],
            "exclude_fund_names": [
                "삼성자산운용", "미래에셋자산운용", "KB자산운용",
                "한국투자신탁운용", "신한자산운용", "한화자산운용",
                "NH-Amundi", "키움투자자산운용", "교보악사자산운용",
            ],
        },
    },
}


def get_track_cfg(criteria: Dict[str, Any], key: str) -> Dict[str, Any]:
    hp = criteria.get("hard_pass_tracks", {})
    if key in hp:
        return hp[key]
    return criteria.get(key, DEFAULT_CRITERIA["hard_pass_tracks"][key])


def to_num(v: Any) -> float:
    if v is None:
        return 0.0
    try:
        if pd.isna(v):
            return 0.0
    except Exception:
        pass
    s = str(v).replace(",", "").replace("%", "").replace("배", "").replace("원", "").replace("억", "").strip()
    if s in ("", "-", "None", "nan", "N/A"):
        return 0.0
    try:
        return float(s)
    except ValueError:
        return 0.0


def safe_float_or_none(v: Any) -> Optional[float]:
    if v is None:
        return None
    s = str(v).replace(",", "").replace("%", "").replace("배", "").replace("원", "").replace("억", "").strip()
    if s in ("", "-", "None", "nan", "N/A"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def strip_html_xml(raw_text: str) -> str:
    txt = re.sub(r"<style[^>]*>.*?</style>", " ", raw_text, flags=re.I | re.S)
    txt = re.sub(r"<script[^>]*>.*?</script>", " ", txt, flags=re.I | re.S)
    txt = re.sub(r"<[^>]+>", " ", txt)
    txt = html.unescape(txt)
    return re.sub(r"\s+", " ", txt).strip()


def extract_disclosure_context(
    dart: Any,
    hit: Dict[str, Any],
    criteria: Dict[str, Any],
) -> Dict[str, Any]:
    """
    2차 공시 원문 파싱:
    - 매출액 대비 수주 비율(%) / 자기자본 대비 투자 비율(%)
    - 자사주 소각 목적 여부 및 기취득 소각 vs 신규 장내 취득 구분
    - 유상증자 배정방식(제3자배정 vs 주주배정) 및 배정대상자 힌트
    - CB/BW 리픽싱(전환가 조정) 여부
    - 배당금·시가배당률 및 접수 시각(HH:MM KST)
    """
    ctx: Dict[str, Any] = {
        "rcept_time_kst": hit.get("rcept_dt", ""),
        "sales_ratio_pct": None,
        "is_burn_purpose": False,
        "is_existing_treasury_burn": False,
        "rights_type": None,
        "has_refixing": None,
        "div_yield_hint": None,
        "has_advance_payment": None,
        "is_bonus_or_internal_move": False,
        "detail_summary": hit.get("check_note", ""),
        "refined_pattern_id": hit.get("pattern_id", ""),
    }
    if dart is None:
        return ctx

    rno = hit["rcept_no"]
    rnm = hit["report_nm"]
    rt_cfg = criteria.get("realtime_alert", {})
    strong_pct = float(rt_cfg.get("strong_contract_sales_ratio_pct", 20.0))
    min_pct = float(rt_cfg.get("min_contract_sales_ratio_pct", 10.0))

    raw_doc = ""
    try:
        res = dart.document(rno)
        raw_doc = res if isinstance(res, str) else ""
    except Exception as e:
        ctx["detail_summary"] = f"원문 파싱 생략({type(e).__name__}) · {hit.get('check_note', '')}"
        return ctx

    if not raw_doc:
        return ctx

    clean = strip_html_xml(raw_doc)[:18000]

    # 접수 일시(HH:MM) 추출 시도
    tm_m = re.search(r"(20\d{2})[-./년]\s*(\d{1,2})[-./월]\s*(\d{1,2})일?\s*(\d{1,2}):(\d{2})", clean)
    if tm_m:
        y, mo, d_, hh, mm = tm_m.groups()
        ctx["rcept_time_kst"] = f"{y}-{int(mo):02d}-{int(d_):02d} {int(hh):02d}:{int(mm):02d} KST"

    code = hit.get("signal_code", "")

    if code in ("BUYBACK_BURN", "BUYBACK_ACQUIRE"):
        is_burn = any(k in clean for k in ("소각", "이익소각", "주식소각", "주주가치 제고 및 소각"))
        is_existing = ("기취득" in clean or "보유 자기주식" in clean or "주식소각결정" in rnm) and ("취득예정기간" not in clean)
        ctx["is_burn_purpose"] = is_burn
        ctx["is_existing_treasury_burn"] = is_existing
        if "주식소각결정" in rnm or is_burn:
            ctx["refined_pattern_id"] = "[P-01A]"
            label = "기취득 자사주 영구소각" if is_existing else "소각 목적 자사주 취득·소각"
        else:
            ctx["refined_pattern_id"] = "[P-01B]"
            label = "자사주 취득·신탁(소각 목적 미명시)"
        amt_m = re.search(r"(?:취득예정금액|소각예정금액)[^0-9]{0,20}([0-9,]{4,})\s*(?:원|백만원)?", clean)
        amt_note = f" · 규모 {amt_m.group(1)}" if amt_m else ""
        ctx["detail_summary"] = f"{label}{amt_note}"

    elif code == "BIG_CONTRACT":
        ratio_m = re.search(r"매출액\s*대비\s*\(?\s*%\s*\)?[^0-9]{0,15}([0-9]+(?:\.[0-9]+)?)", clean)
        if not ratio_m:
            ratio_m = re.search(r"최근\s*매출액\s*대비[^0-9]{0,15}([0-9]+(?:\.[0-9]+)?)", clean)
        if ratio_m:
            ratio = float(ratio_m.group(1))
            ctx["sales_ratio_pct"] = ratio
            if ratio >= strong_pct:
                ctx["refined_pattern_id"] = "[P-02A]"
                tier = f"초대형 수주({ratio:.1f}%)"
            elif ratio >= min_pct:
                ctx["refined_pattern_id"] = "[P-02B]"
                tier = f"유효 수주({ratio:.1f}%)"
            else:
                ctx["refined_pattern_id"] = "[P-02C]"
                tier = f"소규모 수주({ratio:.1f}%)"
        else:
            tier = "수주 비율 원문 확인 필요"
        if "선급금" in clean:
            has_adv = bool(re.search(r"선급금\s*[:\-]?\s*유|선급금\s*지급", clean)) and not bool(
                re.search(r"선급금\s*[:\-]?\s*무|선급금\s*없음", clean)
            )
            ctx["has_advance_payment"] = has_adv
            adv_note = " · 선급금 유" if has_adv else " · 선급금 무(기성불)"
        else:
            adv_note = ""
        corr_tag = " [기재정정: 증액 여부 필수 확인]" if hit.get("is_correction") else ""
        ctx["detail_summary"] = f"{tier}{adv_note}{corr_tag}"

    elif code == "CASH_DIVIDEND":
        dy_m = re.search(r"시가배당률[^0-9]{0,20}([0-9]+(?:\.[0-9]+)?)", clean)
        dps_m = re.search(r"1주당\s*배당금[^0-9]{0,20}([0-9,]+)", clean)
        parts = []
        if dps_m:
            parts.append(f"주당 {dps_m.group(1)}원")
        if dy_m:
            ctx["div_yield_hint"] = float(dy_m.group(1))
            parts.append(f"시가배당률 {float(dy_m.group(1)):.2f}%")
        ctx["detail_summary"] = " · ".join(parts) if parts else "현금배당 원문 확인 필요"

    elif code == "MAJOR_STAKE_5PCT":
        is_mgmt = "경영권" in clean or "경영권에 영향" in clean or "경영참여" in clean
        is_bonus = any(k in clean for k in ("상여금", "성과급", "주식보상", "임원보수"))
        ctx["is_bonus_or_internal_move"] = is_bonus
        if is_bonus:
            ctx["refined_pattern_id"] = "[P-05C]"
            ctx["detail_summary"] = "단순 상여금/임원 보상성 지분 변동 가능성(지분경쟁 착시 주의)"
        elif is_mgmt:
            ctx["refined_pattern_id"] = "[P-05B]"
            ctx["detail_summary"] = "경영권 영향 목적 5% 일반보고 확인"
        else:
            ctx["detail_summary"] = "보유목적·보고자 원문 확인 필요"

    elif code == "RIGHTS_OR_MAJOR_CHANGE":
        if "제3자배정" in clean:
            ctx["rights_type"] = "제3자배정"
            ctx["refined_pattern_id"] = "[P-07A]"
            purpose = "시설/전략투자" if ("시설자금" in clean or "타법인" in clean) else "운영/채무상환 점검"
            ctx["detail_summary"] = f"제3자배정({purpose}) — 배정대상자(SI/PEF vs 조합) 확인"
        elif "주주배정" in clean:
            ctx["rights_type"] = "주주배정"
            ctx["refined_pattern_id"] = "[P-07C]"
            ctx["detail_summary"] = "주주배정 유증(희석 경보) — 운영·채무상환 목적 시 회피"
        elif "최대주주변경" in rnm:
            ctx["refined_pattern_id"] = "[P-07B]"
            ctx["detail_summary"] = "최대주주 변경 — 인수자(SI/PEF vs 투자조합·무자본 M&A) 검증"
        else:
            ctx["detail_summary"] = "배정방식·자금용도 원문 확인 필요"

    elif code == "MEZZANINE_ISSUE":
        refix = any(k in clean for k in ("전환가액 조정", "리픽싱", "행사가액 조정", "최저조정가액"))
        zero_cpn = bool(re.search(r"표면이자율[^0-9]{0,15}0(?:\.0+)?\s*%?", clean))
        ctx["has_refixing"] = refix
        ctx["refined_pattern_id"] = "[P-07C]"
        flags = []
        if zero_cpn:
            flags.append("표면이자 0%")
        if refix:
            flags.append("리픽싱 포함")
        if "운영자금" in clean:
            flags.append("운영자금")
        ctx["detail_summary"] = (" · ".join(flags) + " — 오버행/희석 주의") if flags else "발행조건·리픽싱 원문 점검"

    elif code == "EARNINGS_SURPRISE":
        op_m = re.search(r"영업이익[^0-9\-+]{0,30}([+-]?[0-9]+(?:\.[0-9]+)?)\s*%", clean)
        if op_m:
            ctx["detail_summary"] = f"영업이익 증감률 힌트 {op_m.group(1)}% · 일회성 이익 제외 여부 확인"

    elif code == "CAPEX_EXPAND":
        eq_m = re.search(r"자기자본\s*대비[^0-9]{0,15}([0-9]+(?:\.[0-9]+)?)", clean)
        if eq_m:
            ctx["detail_summary"] = f"자기자본 대비 투자비율 {float(eq_m.group(1)):.1f}% · 자체현금 조달 확인"

    return ctx


def fetch_naver_metrics(code: str) -> Dict[str, Any]:
    with _CACHE_LOCK:
        if code in _NAVER_CACHE:
            return dict(_NAVER_CACHE[code])

    out: Dict[str, Any] = {
        "price": None,
        "chg_pct": None,
        "per": None,
        "pbr": None,
        "div_yield_pct": None,
        "mcap_eok": None,
        "roe_pct": None,
    }
    try:
        r1 = _HTTP.get(f"{NAVER_M_BASE}/{code}/basic", timeout=8)
        if r1.status_code == 200:
            j1 = r1.json()
            p_str = str(j1.get("closePrice", "")).replace(",", "").strip()
            if p_str.isdigit():
                out["price"] = int(p_str)
            out["chg_pct"] = safe_float_or_none(j1.get("fluctuationsRatio"))
    except Exception:
        pass

    try:
        r2 = _HTTP.get(f"{NAVER_M_BASE}/{code}/integration", timeout=8)
        if r2.status_code == 200:
            j2 = r2.json()
            for item in (j2.get("totalInfos") or []):
                k = item.get("code", "")
                v = item.get("value", "")
                if k == "per":
                    out["per"] = safe_float_or_none(v)
                elif k == "pbr":
                    out["pbr"] = safe_float_or_none(v)
                elif k == "dividendYieldRatio":
                    out["div_yield_pct"] = safe_float_or_none(v)
                elif k == "marketValue":
                    out["mcap_eok"] = str(v).strip()
                elif k == "roe":
                    out["roe_pct"] = safe_float_or_none(v)
    except Exception:
        pass

    with _CACHE_LOCK:
        _NAVER_CACHE[code] = dict(out)
    return out


def score_stock_30(metrics: Dict[str, Any], hit: Dict[str, Any]) -> Dict[str, float]:
    """30점 만점 정량 스코어링 (가치 10 + 배당 10 + 성장 10)"""
    pbr = metrics.get("pbr")
    per = metrics.get("per")
    dy = metrics.get("div_yield_pct")
    if dy is None and hit.get("div_yield_hint") is not None:
        dy = hit.get("div_yield_hint")
    roe = metrics.get("roe_pct")

    # 1. 가치 (10점)
    val_score = 4.0
    if pbr is not None and pbr > 0:
        if pbr <= 0.45:
            val_score = 6.0
        elif pbr <= 0.70:
            val_score = 5.0
        elif pbr <= 1.00:
            val_score = 3.5
        elif pbr <= 1.50:
            val_score = 2.0
        else:
            val_score = 1.0
    if per is not None and per > 0:
        if per <= 7.0:
            val_score += 4.0
        elif per <= 12.0:
            val_score += 3.0
        elif per <= 20.0:
            val_score += 2.0
        else:
            val_score += 1.0
    elif per is not None and per < 0:
        val_score = max(0.5, val_score - 1.5)
    value_10 = round(min(10.0, max(0.0, val_score)), 1)

    # 2. 배당·환원 (10점)
    div_score = 2.0
    if dy is not None and dy >= 0:
        if dy >= 6.0:
            div_score = 8.0
        elif dy >= 4.0:
            div_score = 6.5
        elif dy >= 2.5:
            div_score = 5.0
        elif dy >= 1.0:
            div_score = 3.0
        else:
            div_score = 1.5
    if hit.get("signal_code") == "BUYBACK_BURN" or hit.get("is_burn_purpose"):
        div_score += 2.0
    elif hit.get("signal_code") in ("BUYBACK_ACQUIRE", "CASH_DIVIDEND", "VALUEUP_PLAN"):
        div_score += 1.5
    elif hit.get("category") == "BEARISH":
        div_score = max(0.0, div_score - 2.0)
    dividend_10 = round(min(10.0, max(0.0, div_score)), 1)

    # 3. 성장·모멘텀 (10점)
    gr_score = 4.0
    if roe is not None:
        if roe >= 15.0:
            gr_score = 7.0
        elif roe >= 10.0:
            gr_score = 5.5
        elif roe >= 5.0:
            gr_score = 4.0
        elif roe > 0:
            gr_score = 2.5
        else:
            gr_score = 1.0
    ratio = hit.get("sales_ratio_pct")
    if ratio is not None:
        if ratio >= 20.0:
            gr_score += 3.0
        elif ratio >= 10.0:
            gr_score += 2.0
    elif hit.get("signal_code") in ("EARNINGS_SURPRISE", "CAPEX_EXPAND", "TENDER_OFFER"):
        gr_score += 2.5
    elif hit.get("category") == "BEARISH":
        gr_score = max(0.0, gr_score - 2.5)
    if hit.get("is_correction"):
        gr_score = max(0.0, gr_score - 1.0)
    growth_10 = round(min(10.0, max(0.0, gr_score)), 1)

    total_30 = round(value_10 + dividend_10 + growth_10, 1)
    return {
        "value_10": value_10,
        "dividend_10": dividend_10,
        "growth_10": growth_10,
        "total_30": total_30,
    }


def safe_dart_list(dart: Any, *args: Any, **kwargs: Any) -> pd.DataFrame:
    if dart is None:
        return pd.DataFrame()
    try:
        res = dart.list(*args, **kwargs)
        return res if isinstance(res, pd.DataFrame) else pd.DataFrame()
    except Exception as e:
        print(f"[WARN] DART 조회 예외 무시 ({args}, {kwargs}): {e}")
        return pd.DataFrame()


def get_major_shareholder_pct(dart: Any, code: str) -> float:
    """최대주주 및 특수관계인 지분율 정밀 추출 (보통주·합계행·개별합산 3중 보완)"""
    cur_yr = datetime.now(KST).year
    periods = [(cur_yr, "11014"), (cur_yr, "11012"), (cur_yr, "11013"), (cur_yr - 1, "11011")]
    for yr, r_code in periods:
        try:
            hyslr = dart.report(code, "최대주주", yr, reprt_code=r_code)
            if hyslr is None or hyslr.empty:
                continue
            df = hyslr.copy()
            if "stock_knd" in df.columns:
                common_df = df[df["stock_knd"].astype(str).str.contains("보통", na=False)]
                if not common_df.empty:
                    df = common_df
            for col in ["nm", "relate", "stock_knd"]:
                if col in df.columns:
                    tot = df[df[col].astype(str).str.strip().isin(["계", "합계", "총계"])]
                    if not tot.empty:
                        val = max(to_num(x) for x in tot["trmend_posesn_stock_qota_rt"])
                        if val > 0:
                            return val
            if "trmend_posesn_stock_qota_rt" in df.columns:
                nm_series = df["nm"] if "nm" in df.columns else pd.Series([""] * len(df), index=df.index)
                indiv = df[~nm_series.astype(str).str.contains("계|합계", na=False)]
                val_sum = round(sum(to_num(x) for x in indiv["trmend_posesn_stock_qota_rt"]), 2)
                if 0 < val_sum <= 100.0:
                    return val_sum
        except Exception:
            continue
    return 0.0


def classify_urgent_action(report_nm: str, flr_nm: str) -> Tuple[str, str]:
    if "공개매수" in report_nm:
        return "긴급 투자검토", f"{report_nm} (공개매수자: {flr_nm})"
    if "포괄적교환" in report_nm or "합병" in report_nm:
        return "조건 정밀검토", f"{report_nm} (제출: {flr_nm})"
    if "상장폐지" in report_nm or "불성실공시" in report_nm or "매매거래정지" in report_nm:
        if "자진" in report_nm:
            return "긴급 투자검토", f"{report_nm} (자진상폐 트랙)"
        return "투자 철회·주의", f"{report_nm} (시장조치·부실리스크: {flr_nm})"
    if "기업가치제고" in report_nm:
        return "검증 필요", f"{report_nm} (소각·배당 구체성 확인)"
    return "확인 필요", f"{report_nm} ({flr_nm})"


def evaluate_corp_by_criteria(
    dart: Any,
    code: str,
    corp_name: str,
    criteria: Dict[str, Any],
) -> Tuple[Optional[str], str, Dict[str, Any]]:
    ta = get_track_cfg(criteria, "track_a_owner_delist")
    tb = get_track_cfg(criteria, "track_b_consortium")
    tc = get_track_cfg(criteria, "track_c_pef_driven")
    req_pos_nc = bool(criteria.get("require_positive_net_cash", True))
    pef_kw = tc.get("pef_keywords", [])
    excl_funds = tc.get("exclude_fund_names", [])

    is_fin = tc.get("exclude_financial_sectors", True) and any(k in corp_name for k in FIN_SECTOR_KEYWORDS)

    major_rt = get_major_shareholder_pct(dart, code)

    fund_rt = 0.0
    fund_names: List[str] = []
    try:
        m5 = dart.major_shareholders(code)
        if m5 is not None and not m5.empty and "repror" in m5.columns:
            latest_m5 = m5.drop_duplicates(subset=["repror"], keep="last")
            for _, r in latest_m5.iterrows():
                fnm = str(r.get("repror", "")).strip()
                rt = to_num(r.get("stkrt", 0))
                if any(ex in fnm for ex in excl_funds):
                    continue
                if any(k in fnm for k in pef_kw) and rt >= 5.0:
                    fund_rt += rt
                    fund_names.append(f"{fnm}({rt:.1f}%)")
    except Exception:
        pass

    cur_yr = datetime.now(KST).year
    cash, interest_debt, total_debt, equity = 0.0, 0.0, 0.0, 0.0
    for yr, r_code in [(cur_yr, "11014"), (cur_yr, "11012"), (cur_yr - 1, "11011")]:
        for div in ["CFS", "OFS"]:
            try:
                fs = dart.finstate_all(code, yr, reprt_code=r_code, fs_div=div)
                if fs is not None and not fs.empty and "account_nm" in fs.columns:
                    def get_v(kws: List[str]) -> float:
                        sub = fs[fs["account_nm"].astype(str).str.contains("|".join(kws), na=False)]
                        return to_num(sub.iloc[0]["thstrm_amount"]) if not sub.empty else 0.0

                    def sum_v(kws: List[str]) -> float:
                        sub = fs[fs["account_nm"].astype(str).str.contains("|".join(kws), na=False)]
                        return sum(to_num(x) for x in sub["thstrm_amount"]) if not sub.empty else 0.0

                    cash = get_v(["현금및현금성자산", "단기금융상품", "단기금융자산"])
                    interest_debt = sum_v(["단기차입금", "유동성장기부채", "장기차입금", "사채"])
                    total_debt = get_v(["부채총계"])
                    equity = get_v(["지배기업의 소유주에게 귀속되는 자본", "자본총계"])
                    if equity > 0:
                        break
            except Exception:
                continue
        if equity > 0:
            break

    debt_ratio = round((total_debt / equity) * 100.0, 1) if equity > 0 else 999.0
    net_cash_eok = round((cash - interest_debt) / 100_000_000.0, 1)

    matched_track: Optional[str] = None
    if (
        not is_fin
        and fund_rt >= tc.get("min_pef_share_pct", 12.0)
        and (not req_pos_nc or net_cash_eok >= tc.get("min_net_cash_eok", 1.0))
        and (major_rt < tb.get("min_major_share_pct", 27.0) or fund_rt >= 25.0)
    ):
        matched_track = "Track C"
    elif (
        tb.get("min_major_share_pct", 27.0) <= major_rt <= tb.get("max_major_share_pct", 48.5)
        and fund_rt >= tb.get("min_external_fund_pct", 6.5)
        and debt_ratio <= tb.get("max_debt_ratio_pct", 75.0)
        and (not req_pos_nc or net_cash_eok >= tb.get("min_net_cash_eok", 1.0))
    ):
        matched_track = "Track B"
    elif (
        major_rt >= ta.get("min_major_share_pct", 50.0)
        and debt_ratio <= ta.get("max_debt_ratio_pct", 70.0)
        and equity > 0
        and (not req_pos_nc or net_cash_eok >= ta.get("min_net_cash_eok", 1.0))
    ):
        matched_track = "Track A"

    summary = f"최대주주 {major_rt:.1f}% · PEF/펀드 {fund_rt:.1f}% · 부채비율 {debt_ratio}% · 순현금 {net_cash_eok:,.1f}억"
    if fund_names:
        summary += f" [{', '.join(fund_names)}]"
    metrics = {
        "major_share_pct": major_rt,
        "pef_fund_pct": round(fund_rt, 1),
        "debt_ratio_pct": debt_ratio,
        "net_cash_eok": net_cash_eok,
        "fund_names": fund_names,
    }
    return matched_track, summary, metrics


def enrich_hits(
    dart: Any,
    hits: List[Dict[str, Any]],
    criteria: Dict[str, Any],
    max_details: int = 40,
    dry_run: bool = False,
) -> List[Dict[str, Any]]:
    if not hits:
        return []

    # 1) 2차 원문 파싱 (상한 max_details 적용하여 OpenDART 한도 보호)
    for idx, hit in enumerate(hits):
        if not dry_run and idx < max_details:
            ctx = extract_disclosure_context(dart, hit, criteria)
            hit.update(ctx)
            time.sleep(0.08)
        else:
            hit.setdefault("rcept_time_kst", hit.get("rcept_dt", ""))
            hit.setdefault("detail_summary", hit.get("check_note", ""))
            hit.setdefault("refined_pattern_id", hit.get("pattern_id", ""))

    # 2) 네이버 금융 시세·밸류에이션 병렬 조회 + 30점 만점 스코어링
    unique_codes = sorted({h["stock_code"] for h in hits})
    metrics_map: Dict[str, Dict[str, Any]] = {}
    if dry_run:
        for sc in unique_codes:
            metrics_map[sc] = {
                "price": 15000,
                "chg_pct": 1.2,
                "per": 8.5,
                "pbr": 0.62,
                "div_yield_pct": 4.2,
                "mcap_eok": "2,100억",
                "roe_pct": 11.4,
            }
    else:
        with ThreadPoolExecutor(max_workers=6) as ex:
            fetched = list(ex.map(fetch_naver_metrics, unique_codes))
        for sc, m in zip(unique_codes, fetched):
            metrics_map[sc] = m

    for hit in hits:
        m = metrics_map.get(hit["stock_code"], {})
        sc_res = score_stock_30(m, hit)
        hit["price"] = m.get("price")
        hit["chg_pct"] = m.get("chg_pct")
        hit["per"] = m.get("per")
        hit["pbr"] = m.get("pbr")
        hit["div_yield_pct"] = m.get("div_yield_pct")
        hit["roe_pct"] = m.get("roe_pct")
        hit.update(sc_res)

    hits.sort(key=lambda x: (x["table_key"], -float(x.get("total_30", 0.0)), x["stock_code"]))
    return hits


def scan_3track_and_watchlist(
    dart: Any,
    listed_df: pd.DataFrame,
    criteria: Dict[str, Any],
    watchlist: List[Dict[str, Any]],
    start_dt: str,
) -> Tuple[List[Dict[str, Any]], Dict[str, List[Dict[str, Any]]]]:
    scan_days = int(criteria.get("daily_scan_days", 7))
    max_eval = int(criteria.get("max_corps_to_evaluate", 80))
    tc = get_track_cfg(criteria, "track_c_pef_driven")
    pef_kw = tc.get("pef_keywords", [])
    excl_funds = tc.get("exclude_fund_names", [])
    excl_simple = bool(tc.get("exclude_simple_filing", True))

    urgent_market: List[Dict[str, Any]] = []
    track_results: Dict[str, List[Dict[str, Any]]] = {"Track A": [], "Track B": [], "Track C": []}
    seen_rcp: Set[str] = set()
    seen_track_corp: Dict[str, Set[str]] = {"Track A": set(), "Track B": set(), "Track C": set()}

    if not listed_df.empty and {"stock_code", "report_nm", "rcept_no"}.issubset(listed_df.columns):
        hot_df = listed_df[listed_df["report_nm"].str.contains("공개매수|상장폐지|포괄적교환|기업가치제고", na=False)]
        for _, r in hot_df.iterrows():
            rcp = str(r["rcept_no"]).strip()
            if rcp in seen_rcp:
                continue
            seen_rcp.add(rcp)
            badge, desc = classify_urgent_action(str(r["report_nm"]), str(r.get("flr_nm", "-")))
            urgent_market.append({
                "종목명": f"{r['corp_name']}({r['stock_code']})",
                "코드": str(r["stock_code"]),
                "상태": badge,
                "공시제목": desc,
                "접수일": str(r["rcept_dt"]),
                "링크": f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcp}",
            })

        trigger_df = listed_df[listed_df["report_nm"].str.contains("대량보유|자기주식|소유상황|기업가치제고", na=False)]
        checked_corps: Dict[str, Tuple[Optional[str], str, Dict[str, Any]]] = {}

        for _, r in trigger_df.iterrows():
            code = str(r["stock_code"]).strip()
            name = str(r["corp_name"]).strip()
            rep_nm = str(r["report_nm"]).strip()
            flr_nm = str(r.get("flr_nm", "-")).strip()
            rcp = str(r["rcept_no"]).strip()

            if excl_simple and ("대량보유" in rep_nm) and ("약식" in rep_nm):
                continue
            if ("대량보유" in rep_nm) and any(ex in flr_nm for ex in excl_funds):
                continue

            if code not in checked_corps:
                if len(checked_corps) >= max_eval or dart is None:
                    checked_corps[code] = (None, "", {})
                else:
                    checked_corps[code] = evaluate_corp_by_criteria(dart, code, name, criteria)
                    time.sleep(0.12)

            matched_track, metric_summary, m_dict = checked_corps[code]
            if matched_track and code not in seen_track_corp[matched_track]:
                seen_track_corp[matched_track].add(code)
                seen_rcp.add(rcp)
                track_results[matched_track].append({
                    "종목명": f"{name}({code})",
                    "코드": code,
                    "상태": "엄격 기준점 돌파",
                    "공시제목": f"{rep_nm} | {metric_summary}",
                    "접수일": str(r["rcept_dt"]),
                    "링크": f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcp}",
                    "metrics": m_dict,
                })

    sig_kw = ["대량보유", "소유상황", "자기주식", "공개매수", "주식매매", "합병", "분할", "기업가치", "주주총회"]
    for item in watchlist:
        t_key = item.get("track", "Track A")
        track_results.setdefault(t_key, [])
        code = str(item.get("code", "")).strip()
        name = str(item.get("name", code)).strip()
        note = str(item.get("note", "")).strip()
        if not code:
            continue
        disc = safe_dart_list(dart, code, start=start_dt)
        matched_rows = []
        if not disc.empty and {"report_nm", "rcept_no"}.issubset(disc.columns):
            disc["report_nm"] = disc["report_nm"].fillna("").astype(str)
            matched = disc[disc["report_nm"].str.contains("|".join(sig_kw), na=False)]
            for _, r in matched.iterrows():
                rcp = str(r["rcept_no"]).strip()
                if rcp in seen_rcp:
                    continue
                seen_rcp.add(rcp)
                matched_rows.append({
                    "종목명": f"{name}({code})",
                    "코드": code,
                    "상태": "관심종목 촉매",
                    "공시제목": str(r["report_nm"]),
                    "접수일": str(r["rcept_dt"]),
                    "링크": f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcp}",
                })
        if matched_rows:
            track_results[t_key].extend(matched_rows)
        else:
            track_results[t_key].append({
                "종목명": f"{name}({code})",
                "코드": code,
                "상태": "모니터링 유지",
                "공시제목": f"특이변동 없음 ({note})" if note else "특이변동 없음",
                "접수일": "-",
                "링크": f"https://dart.fss.or.kr/dsab007/main.do?option=corp&textCrpNm={code}",
            })
        time.sleep(0.12)

    for t_key in ("Track A", "Track B", "Track C"):
        if not track_results[t_key]:
            track_results[t_key].append({
                "종목명": "-",
                "코드": "",
                "상태": "신규 포착 0건",
                "공시제목": f"최근 {scan_days}일 내 엄격 기준점(criteria.json) 충족 신규 기업 없음",
                "접수일": "-",
                "링크": "https://dart.fss.or.kr/dsac001/mainAll.do",
            })

    return urgent_market, track_results


def _fmt(val: Any, suffix: str = "", dec: int = 1) -> str:
    if val is None:
        return "N/A"
    try:
        num = float(val)
        return f"{int(round(num)):,}{suffix}" if dec == 0 else f"{num:,.{dec}f}{suffix}"
    except Exception:
        return str(val)


def build_signal_section_html(table_meta: Dict[str, Any], rows: List[Dict[str, Any]]) -> str:
    if not rows:
        return ""
    h_color = table_meta.get("header_color", C_BLUE)
    title = html.escape(table_meta.get("title", table_meta["table_key"]))
    guru_focus = html.escape(table_meta.get("guru_focus", ""))

    tbody = ""
    for rank, r in enumerate(rows, start=1):
        sc = r["stock_code"]
        cname = html.escape(r["corp_name"])
        rnm = html.escape(r["report_nm"])
        pat_id = html.escape(r.get("refined_pattern_id") or r.get("pattern_id", ""))
        cat = r.get("category", "BULLISH")
        sig_color = C_RED if cat == "BEARISH" else (C_PURPLE if cat == "CONTEXT" else C_GREEN)
        tot = float(r.get("total_30", 0.0))
        tot_color = C_GREEN if tot >= 20.0 else (C_BLUE if tot >= 15.0 else C_BLACK)
        hold_badge = " [보유·관심]" if r.get("is_holding") else ""
        merge_note = f" (정정·중복 {r['merged_count']}건 병합)" if r.get("merged_count", 1) > 1 else ""
        detail_txt = html.escape(str(r.get("detail_summary", "")))
        horizon_txt = html.escape(str(r.get("horizon", "")))
        rtime_txt = html.escape(str(r.get("rcept_time_kst") or r.get("rcept_dt", "")))

        tbody += f"""
        <tr style="background-color:#ffffff;">
            <td style="padding:7px; border:1px solid #d1d5db; text-align:center; color:{C_BLACK}; font-weight:bold;">{rank}</td>
            <td style="padding:7px; border:1px solid #d1d5db; white-space:nowrap;">
                <a href="{r['naver_url']}" target="_blank" style="color:{C_BLUE}; text-decoration:none; font-weight:bold;">{cname}({sc})</a>{html.escape(hold_badge)}<br>
                <span style="color:{C_BLACK}; font-size:11.5px;">{_fmt(r.get('price'), '원', 0)} · PER {_fmt(r.get('per'), 'x', 1)} · PBR {_fmt(r.get('pbr'), 'x', 2)}</span><br>
                <span style="color:{C_BLACK}; font-size:11.5px;">배당 {_fmt(r.get('div_yield_pct'), '%', 2)} · ROE {_fmt(r.get('roe_pct'), '%', 1)}</span>
            </td>
            <td style="padding:7px; border:1px solid #d1d5db; text-align:center; white-space:nowrap;">
                <span style="color:{tot_color}; font-weight:bold; font-size:13px;">{_fmt(tot, '점', 1)}</span><br>
                <span style="color:{C_BLACK}; font-size:11px;">가{_fmt(r.get('value_10'), '', 1)}·배{_fmt(r.get('dividend_10'), '', 1)}·성{_fmt(r.get('growth_10'), '', 1)}</span>
            </td>
            <td style="padding:7px; border:1px solid #d1d5db;">
                <span style="color:{C_PURPLE}; font-weight:bold;">{pat_id}</span>
                <span style="color:{sig_color}; font-weight:bold;"> {html.escape(r.get('signal_label', ''))}</span><br>
                <a href="{r['dart_url']}" target="_blank" style="color:{C_BLUE}; text-decoration:none; font-weight:bold;">{rnm}</a>
                <span style="color:{C_PURPLE}; font-size:11px;">{html.escape(merge_note)}</span><br>
                <span style="color:{C_BLACK}; font-size:11.5px;">판단 근거: {detail_txt}</span>
            </td>
            <td style="padding:7px; border:1px solid #d1d5db; white-space:nowrap; font-size:11.5px;">
                <span style="color:{C_PURPLE}; font-weight:bold;">{horizon_txt}</span><br>
                <span style="color:{C_BLACK};">{rtime_txt}</span>
            </td>
        </tr>"""

    top_items = rows[:3]
    top_desc = ", ".join(
        f"<b style='color:{C_BLUE};'>{html.escape(x['corp_name'])}({x['stock_code']})</b> "
        f"[{_fmt(x.get('total_30'), '점', 1)} · PBR {_fmt(x.get('pbr'), 'x', 2)} · 배당 {_fmt(x.get('div_yield_pct'), '%', 2)}]"
        for x in top_items
    )

    return f"""
    <div style="margin-top:20px;">
        <div style="background-color:{h_color}; color:#ffffff; padding:8px 12px; border-radius:4px 4px 0 0; font-size:14px; font-weight:bold;">
            {title} (총 {len(rows)}건)
        </div>
        <table style="border-collapse:collapse; width:100%; font-size:12.5px; color:{C_BLACK};">
            <thead>
                <tr style="background-color:#ffffff; color:{C_BLACK};">
                    <th style="padding:7px; border:1px solid #d1d5db; width:5%;">순위</th>
                    <th style="padding:7px; border:1px solid #d1d5db; width:22%;">종목명(네이버금융) · 지표</th>
                    <th style="padding:7px; border:1px solid #d1d5db; width:12%;">총점(30)</th>
                    <th style="padding:7px; border:1px solid #d1d5db;">패턴 · DART 원문 · 판단 근거</th>
                    <th style="padding:7px; border:1px solid #d1d5db; width:20%;">기대 기간 · 접수 시각</th>
                </tr>
            </thead>
            <tbody>{tbody}</tbody>
        </table>
        <div style="padding:8px 10px; border:1px solid #d1d5db; border-top:none; border-left:3px solid {C_PURPLE}; font-size:12px; color:{C_BLACK};">
            <span style="color:{C_PURPLE}; font-weight:bold;">[구루 · 저자 주목 코멘트]</span>
            상위 주목 종목: {top_desc} | 적용 관점: <span style="color:{C_PURPLE};">{guru_focus}</span>
        </div>
    </div>"""


def build_track_table_html(title: str, header_color: str, rows: List[Dict[str, Any]]) -> str:
    if not rows:
        return ""
    tbody = ""
    for r in rows:
        st = r["상태"]
        st_color = C_RED if ("철회" in st or "주의" in st) else (C_GREEN if ("돌파" in st or "촉매" in st) else C_BLACK)
        code = r.get("코드", "")
        if code:
            name_html = f'<a href="https://finance.naver.com/item/main.naver?code={code}" target="_blank" style="color:{C_BLUE}; text-decoration:none; font-weight:bold;">{html.escape(r["종목명"])}</a>'
        else:
            name_html = f'<span style="color:{C_BLACK};">{html.escape(r["종목명"])}</span>'
        tbody += f"""
        <tr style="background-color:#ffffff;">
            <td style="padding:7px; border:1px solid #d1d5db; white-space:nowrap;">{name_html}</td>
            <td style="padding:7px; border:1px solid #d1d5db; white-space:nowrap; color:{st_color}; font-weight:bold;">{html.escape(st)}</td>
            <td style="padding:7px; border:1px solid #d1d5db;"><a href="{r['링크']}" target="_blank" style="color:{C_BLUE}; text-decoration:none;">{html.escape(r['공시제목'])}</a></td>
            <td style="padding:7px; border:1px solid #d1d5db; text-align:center; white-space:nowrap; color:{C_BLACK};">{html.escape(r['접수일'])}</td>
        </tr>"""
    return f"""
    <div style="margin-top:18px;">
        <div style="background-color:{header_color}; color:#ffffff; padding:8px 12px; border-radius:4px 4px 0 0; font-size:14px; font-weight:bold;">
            {html.escape(title)}
        </div>
        <table style="border-collapse:collapse; width:100%; font-size:12.5px; color:{C_BLACK};">
            <thead>
                <tr style="background-color:#ffffff; color:{C_BLACK};">
                    <th style="padding:7px; border:1px solid #d1d5db; width:18%;">종목명(코드)</th>
                    <th style="padding:7px; border:1px solid #d1d5db; width:18%;">상태</th>
                    <th style="padding:7px; border:1px solid #d1d5db;">공시 제목 및 정량 기준점 분석</th>
                    <th style="padding:7px; border:1px solid #d1d5db; width:12%;">접수일</th>
                </tr>
            </thead>
            <tbody>{tbody}</tbody>
        </table>
    </div>"""


def build_full_html(
    mode: str,
    now_kst: str,
    rules: Dict[str, Any],
    enriched_hits: List[Dict[str, Any]],
    urgent_market: Optional[List[Dict[str, Any]]] = None,
    track_results: Optional[Dict[str, List[Dict[str, Any]]]] = None,
) -> str:
    mode_label = "실시간 수시 포착" if mode == "realtime" else "정기 3-Track 브리핑"
    top_hit = max(enriched_hits, key=lambda x: float(x.get("total_30", 0.0))) if enriched_hits else None
    top_summary = (
        f"최상위: <b style='color:{C_BLUE};'>{html.escape(top_hit['corp_name'])}({top_hit['stock_code']})</b> "
        f"<b style='color:{C_GREEN};'>{_fmt(top_hit.get('total_30'), '점', 1)}</b>"
        if top_hit else "신규 시그널 0건"
    )

    by_table: Dict[str, List[Dict[str, Any]]] = {}
    for h in enriched_hits:
        by_table.setdefault(h["table_key"], []).append(h)

    signal_html = ""
    for t_meta in rules.get("tables", []):
        rows = by_table.get(t_meta["table_key"], [])
        if rows:
            signal_html += build_signal_section_html(t_meta, rows)

    track_html = ""
    if mode == "scheduled":
        if urgent_market:
            track_html += build_track_table_html("[긴급] 시장 전체 공개매수 · 상장폐지 · 포괄적교환 · 밸류업", C_RED, urgent_market)
        if track_results:
            track_html += build_track_table_html("Track A: 오너 고지분 · 저부채 · 순현금 양수 엄격형", C_BLUE, track_results.get("Track A", []))
            track_html += build_track_table_html("Track B: 최대주주 + 외부 PEF/펀드 연합 컨소시엄형", C_GREEN, track_results.get("Track B", []))
            track_html += build_track_table_html("Track C: PEF 주도 경영참여 엄격형 (금융업·약식 제외)", C_PURPLE, track_results.get("Track C", []))

    return f"""<!DOCTYPE html>
<html lang="ko">
<head><meta charset="utf-8"></head>
<body style="margin:0; padding:12px; background-color:#ffffff; color:{C_BLACK};">
    <div style="font-family:'Malgun Gothic', Arial, sans-serif; max-width:1020px; margin:0 auto;">
        <h2 style="margin:0 0 6px 0; color:{C_BLACK}; border-bottom:2px solid {C_BLACK}; padding-bottom:8px;">
            [DART {html.escape(mode_label)}] {html.escape(now_kst)} (총 {len(enriched_hits)}건)
        </h2>
        <p style="font-size:12px; color:{C_BLACK}; margin:6px 0 10px 0;">
            {top_summary} | 종목명 클릭 → <span style="color:{C_BLUE}; font-weight:bold;">네이버 금융</span> ·
            공시제목 클릭 → <span style="color:{C_BLUE}; font-weight:bold;">DART 원문</span> |
            <span style="color:{C_GREEN}; font-weight:bold;">20점↑ 우선 검토</span> ·
            <span style="color:{C_PURPLE}; font-weight:bold;">[P-번호] 패턴</span> ·
            <span style="color:{C_RED}; font-weight:bold;">경보·희석 주의</span>
        </p>
        {signal_html}
        {track_html}
        <p style="margin-top:20px; font-size:11px; color:{C_BLACK}; border-top:1px solid #d1d5db; padding-top:8px;">
            ※ 본 메일은 공시 모니터링 및 증거기반 리서치를 위한 자동화 참고 자료이며, [기재정정] 공시와 본문 '기타 투자판단에 참고할 사항' 원문 재확인이 필요합니다.
        </p>
    </div>
</body>
</html>"""


def send_naver_email(subject: str, html_body: str, dry_run: bool = False) -> bool:
    if dry_run:
        print(f"[DRY_RUN] 메일 발송 생략 | 제목: {subject}")
        return False

    naver_user = os.environ.get("NAVER_USER", "").strip()
    naver_pw = os.environ.get("NAVER_PW", "").replace(" ", "").strip()
    to_email = os.environ.get("TO_EMAIL", naver_user).strip() or naver_user
    if not naver_user or not naver_pw or not to_email:
        raise RuntimeError("필수 메일 Secrets(NAVER_USER, NAVER_PW, TO_EMAIL)가 설정되지 않았습니다.")

    msg = MIMEMultipart("alternative")
    msg["Subject"] = Header(subject, "utf-8")
    msg["From"] = naver_user
    msg["To"] = to_email
    msg.attach(MIMEText(html_body, "html", "utf-8"))

    last_err: Optional[Exception] = None
    for port in (465, 587):
        try:
            if port == 465:
                with smtplib.SMTP_SSL("smtp.naver.com", port, timeout=20) as server:
                    server.ehlo()
                    server.login(naver_user, naver_pw)
                    server.sendmail(naver_user, [to_email], msg.as_string())
            else:
                with smtplib.SMTP("smtp.naver.com", port, timeout=20) as server:
                    server.ehlo()
                    server.starttls()
                    server.ehlo()
                    server.login(naver_user, naver_pw)
                    server.sendmail(naver_user, [to_email], msg.as_string())
            print(f"[OK] 네이버 메일 발송 완료 ({to_email}, port={port})")
            return True
        except Exception as e:
            last_err = e
            print(f"[WARN] SMTP port {port} 실패: {type(e).__name__}: {e}")

    raise RuntimeError(f"네이버 SMTP 발송 실패: {last_err}")


def save_json_atomic(path: str, payload: Any) -> None:
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def normalize_dart_df(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    if not {"stock_code", "report_nm", "rcept_no"}.issubset(df.columns):
        return pd.DataFrame()
    out = df.copy()
    out["stock_code"] = out["stock_code"].fillna("").astype(str).str.strip()
    out["corp_name"] = out.get("corp_name", pd.Series([""] * len(out), index=out.index)).fillna("").astype(str).str.strip()
    out["flr_nm"] = out.get("flr_nm", pd.Series(["-"] * len(out), index=out.index)).fillna("-").astype(str).str.strip()
    out["report_nm"] = out["report_nm"].fillna("").astype(str).str.strip()
    out["rcept_dt"] = out.get("rcept_dt", pd.Series([""] * len(out), index=out.index)).fillna("").astype(str).str.strip()
    out["rcept_no"] = out["rcept_no"].fillna("").astype(str).str.strip()
    return out[out["stock_code"].str.len() == 6]


def run_scanner(mode: str = "realtime", dry_run: bool = False) -> Dict[str, Any]:
    now_dt = datetime.now(KST)
    today_dash = now_dt.strftime("%Y-%m-%d")
    now_kst = now_dt.strftime("%Y-%m-%d %H:%M KST")

    criteria = load_json_safe("criteria.json", DEFAULT_CRITERIA)
    watchlist = load_json_safe("watchlist.json", [])
    rules = load_signal_rules()
    rt_cfg = criteria.get("realtime_alert", {})
    watchlist_codes = {str(w.get("code", "")).strip() for w in watchlist if isinstance(w, dict) and w.get("code")}

    dart_key = os.environ.get("DART_API_KEY", "").strip()
    if not dry_run:
        if not dart_key:
            raise RuntimeError("DART_API_KEY 환경변수가 설정되지 않았습니다.")
        if OpenDartReader is None:
            raise RuntimeError("opendartreader 패키지가 설치되지 않았습니다.")
        dart = OpenDartReader(dart_key)
    else:
        dart = None

    if dry_run:
        sample_disclosures = [
            {"rcept_no": "20261228000001", "rcept_dt": now_dt.strftime("%Y%m%d"), "stock_code": "005930", "corp_name": "삼성전자", "report_nm": "주식소각결정", "flr_nm": "삼성전자"},
            {"rcept_no": "20261228000002", "rcept_dt": now_dt.strftime("%Y%m%d"), "stock_code": "005960", "corp_name": "동부건설", "report_nm": "단일판매ㆍ공급계약체결", "flr_nm": "동부건설"},
        ]
        listed_today = normalize_dart_df(pd.DataFrame(sample_disclosures))
        listed_window = listed_today
        start_dt = today_dash
    elif mode == "realtime":
        listed_today = normalize_dart_df(safe_dart_list(dart, start=today_dash, end=today_dash))
        listed_window = listed_today
        start_dt = today_dash
    else:
        scan_days = int(criteria.get("daily_scan_days", 7))
        start_dt = (now_dt - timedelta(days=scan_days)).strftime("%Y-%m-%d")
        listed_window = normalize_dart_df(safe_dart_list(dart, start=start_dt, end=today_dash))
        today_compact = now_dt.strftime("%Y%m%d")
        listed_today = listed_window[listed_window["rcept_dt"].str.replace("-", "") == today_compact]

    already_alerted = get_all_alerted_nos(ALERT_STATE_PATH)
    disclosures_for_signals = listed_today.to_dict(orient="records") if not listed_today.empty else []

    hits, new_rcept_nos = match_disclosures(
        disclosures=disclosures_for_signals,
        rules=rules,
        watchlist_codes=watchlist_codes,
        already_alerted=already_alerted,
        exclude_spac_and_reit=bool(rt_cfg.get("exclude_spac_and_reit", True)),
        alert_bearish_for_all_market=bool(rt_cfg.get("alert_bearish_for_all_market", False)),
        respect_already_alerted=(mode == "realtime"),
    )

    if mode == "realtime" and not hits:
        print(f"[DONE] mode=realtime | 신규 포착 0건 — 메일 미발송 종료 ({now_kst})")
        return {"mode": mode, "updated_at": now_kst, "hit_count": 0, "email_sent": False}

    max_det = int(criteria.get("max_detail_fetches_realtime" if mode == "realtime" else "max_detail_fetches_scheduled", 30))
    enriched_hits = enrich_hits(dart, hits, criteria, max_details=max_det, dry_run=dry_run)

    urgent_market: Optional[List[Dict[str, Any]]] = None
    track_results: Optional[Dict[str, List[Dict[str, Any]]]] = None
    if mode == "scheduled":
        urgent_market, track_results = scan_3track_and_watchlist(dart, listed_window, criteria, watchlist, start_dt)

    html_body = build_full_html(mode, now_kst, rules, enriched_hits, urgent_market, track_results)
    os.makedirs("reports", exist_ok=True)
    html_out = f"reports/latest_report_{mode}.html"
    with open(html_out, "w", encoding="utf-8") as f:
        f.write(html_body)

    if enriched_hits:
        top = max(enriched_hits, key=lambda x: float(x.get("total_30", 0.0)))
        if mode == "realtime":
            subject = f"[DART 3-Track 실시간 수시] {today_dash} 포착 {len(enriched_hits)}건 (최상위 {top['corp_name']} {_fmt(top.get('total_30'), '점', 1)})"
        else:
            subject = f"[DART 시그널 포착] {top['corp_name']}({top['stock_code']} · {_fmt(top.get('total_30'), '점', 1)}) 외 {max(0, len(enriched_hits) - 1)}건 ({now_dt.strftime('%H:%M')} KST)"
    else:
        subject = f"[DART 시그널 포착] {today_dash} 정기 브리핑 (당일 신규 시그널 0건)"

    email_sent = send_naver_email(subject, html_body, dry_run=dry_run)

    # 중복 발송 방지 상태 저장 (실시간 발송 성공 또는 dry-run 제외)
    if mode == "realtime" and new_rcept_nos and not dry_run:
        retention = int(rt_cfg.get("state_retention_days", 3))
        save_alerted_state(today_dash, new_rcept_nos, ALERT_STATE_PATH, retention_days=retention)

    summary = {
        "updated_at": now_kst,
        "mode": mode,
        "dry_run": dry_run,
        "hit_count": len(enriched_hits),
        "email_sent": email_sent,
        "top_signals": [
            {
                "stock_code": x["stock_code"],
                "corp_name": x["corp_name"],
                "pattern_id": x.get("refined_pattern_id") or x.get("pattern_id"),
                "signal_label": x.get("signal_label"),
                "total_30": x.get("total_30"),
                "pbr": x.get("pbr"),
                "per": x.get("per"),
                "div_yield_pct": x.get("div_yield_pct"),
                "detail_summary": x.get("detail_summary"),
                "horizon": x.get("horizon"),
                "rcept_no": x.get("rcept_no"),
                "dart_url": x.get("dart_url"),
            }
            for x in sorted(enriched_hits, key=lambda i: float(i.get("total_30", 0.0)), reverse=True)[:30]
        ],
        "track_counts": {k: sum(1 for r in v if r.get("코드")) for k, v in (track_results or {}).items()},
        "urgent_count": len(urgent_market or []),
    }
    if mode == "scheduled":
        save_json_atomic(LATEST_CANDIDATES_PATH, summary)

    print(f"[DONE] mode={mode} hits={len(enriched_hits)} email_sent={email_sent} html={html_out}")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="DART 3-Track & Real-time Signal Scanner")
    parser.add_argument("--mode", choices=["realtime", "scheduled"], default="realtime")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    run_scanner(mode=args.mode, dry_run=args.dry_run)


if __name__ == "__main__":
    main()
