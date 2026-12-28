import json
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Set, Tuple

KST = timezone(timedelta(hours=9))
ALERT_STATE_PATH = "cache/alerted_rcept_nos.json"
RULES_PATH = "dart_signal_rules.json"


def load_signal_rules(rules_path: str = RULES_PATH) -> Dict[str, Any]:
    if not os.path.exists(rules_path):
        return {"tables": [], "patterns": []}
    with open(rules_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    for pat in data.get("patterns", []):
        pat["_compiled"] = re.compile(pat["regex"])
        ex = pat.get("exclude_regex")
        pat["_compiled_exclude"] = re.compile(ex) if ex else None
    return data


def load_alerted_state(state_path: str = ALERT_STATE_PATH) -> Dict[str, List[str]]:
    if not os.path.exists(state_path):
        return {}
    try:
        with open(state_path, "r", encoding="utf-8") as f:
            raw = json.load(f)
        return raw if isinstance(raw, dict) else {}
    except Exception:
        return {}


def get_all_alerted_nos(state_path: str = ALERT_STATE_PATH) -> Set[str]:
    state = load_alerted_state(state_path)
    out: Set[str] = set()
    for vals in state.values():
        if isinstance(vals, list):
            out.update(str(v).strip() for v in vals if str(v).strip())
    return out


def save_alerted_state(
    today_str: str,
    new_rcept_nos: Set[str],
    state_path: str = ALERT_STATE_PATH,
    retention_days: int = 3,
) -> Dict[str, List[str]]:
    parent = os.path.dirname(state_path)
    if parent:
        os.makedirs(parent, exist_ok=True)

    state = load_alerted_state(state_path)
    existing_today = set(state.get(today_str, []))
    state[today_str] = sorted(existing_today | {str(x).strip() for x in new_rcept_nos if str(x).strip()})

    # 최근 retention_days 일치 날짜 키만 유지하여 상태 파일 비대화 방지
    try:
        cutoff = (datetime.strptime(today_str, "%Y-%m-%d") - timedelta(days=max(1, retention_days - 1))).strftime("%Y-%m-%d")
        pruned = {k: v for k, v in sorted(state.items()) if k >= cutoff}
    except ValueError:
        pruned = {today_str: state[today_str]}

    tmp_path = f"{state_path}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(pruned, f, ensure_ascii=False, indent=2)
    os.replace(tmp_path, state_path)
    return pruned


def is_correction_report(report_nm: str) -> bool:
    return "[기재정정]" in report_nm or "기재정정" in report_nm or "[정정]" in report_nm


def match_disclosures(
    disclosures: List[Dict[str, Any]],
    rules: Dict[str, Any],
    watchlist_codes: Set[str],
    already_alerted: Set[str],
    exclude_spac_and_reit: bool = True,
    alert_bearish_for_all_market: bool = False,
    respect_already_alerted: bool = True,
) -> Tuple[List[Dict[str, Any]], Set[str]]:
    """
    공시 목록을 정규표현식으로 매칭하여 시그널 히트 리스트와 신규 rcept_no 집합을 반환.
    - 같은 날 동일 (stock_code, table_key) 중복/정정 공시는 최신 rcept_no 1건으로 병합.
    - BEARISH 시그널은 기본적으로 watchlist_codes 종목일 때만 수시 알람.
    """
    patterns = rules.get("patterns", [])
    best_by_key: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    matched_rcept_nos: Set[str] = set()

    for d in disclosures:
        rno = str(d.get("rcept_no") or "").strip()
        sc = str(d.get("stock_code") or "").strip()
        cname = str(d.get("corp_name") or "").strip()
        rnm = str(d.get("report_nm") or "").strip()
        rdt = str(d.get("rcept_dt") or "").strip()
        flr = str(d.get("flr_nm") or "-").strip()

        if len(sc) != 6 or not rno or not rnm:
            continue
        if exclude_spac_and_reit and ("스팩" in cname or "리츠" in cname or "SPAC" in cname.upper()):
            continue
        if respect_already_alerted and rno in already_alerted:
            continue

        for pat in patterns:
            comp = pat.get("_compiled")
            if comp is None:
                comp = re.compile(pat["regex"])
                pat["_compiled"] = comp
            if not comp.search(rnm):
                continue

            ex_comp = pat.get("_compiled_exclude")
            if ex_comp is None and pat.get("exclude_regex"):
                ex_comp = re.compile(pat["exclude_regex"])
                pat["_compiled_exclude"] = ex_comp
            if ex_comp is not None and ex_comp.search(rnm):
                continue

            is_holding = sc in watchlist_codes
            if pat["category"] == "BEARISH" and not (is_holding or alert_bearish_for_all_market):
                continue

            hit = {
                "rcept_no": rno,
                "rcept_dt": rdt,
                "stock_code": sc,
                "corp_name": cname,
                "report_nm": rnm,
                "flr_nm": flr,
                "signal_code": pat["code"],
                "pattern_id": pat["pattern_id"],
                "table_key": pat["table_key"],
                "category": pat["category"],
                "signal_label": pat["label"],
                "horizon": pat["horizon"],
                "check_note": pat["check_note"],
                "is_holding": is_holding,
                "is_correction": is_correction_report(rnm),
                "dart_url": f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rno}",
                "naver_url": f"https://finance.naver.com/item/main.naver?code={sc}",
            }
            matched_rcept_nos.add(rno)

            # 동일 날짜 + 종목 + 시그널 테이블 기준 최신 rcept_no 1건으로 병합
            dedup_key = (rdt, sc, pat["table_key"])
            prev = best_by_key.get(dedup_key)
            if prev is None or rno > prev["rcept_no"]:
                if prev is not None:
                    hit["merged_count"] = prev.get("merged_count", 1) + 1
                else:
                    hit["merged_count"] = 1
                best_by_key[dedup_key] = hit
            else:
                prev["merged_count"] = prev.get("merged_count", 1) + 1
            break

    hits = sorted(best_by_key.values(), key=lambda x: (x["table_key"], x["rcept_no"]), reverse=False)
    return hits, matched_rcept_nos
