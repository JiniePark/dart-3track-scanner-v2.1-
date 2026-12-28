"""
선택 모듈: 최근 DART 공시 이벤트별 T+1 / T+5 / T+20 / T+60 수익률 및
베이지안 사후 승률(m=10) + 윌슨 신뢰구간 하한선을 계산해 cache/dart_signal_stats.json으로 저장합니다.
추가 패키지 없이 기존 requirements.txt(opendartreader, pandas, requests)만 사용합니다.
"""
import argparse
import ast
import json
import math
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple

import pandas as pd
import requests

from realtime_signal_engine import load_signal_rules, match_disclosures

try:
    from opendartreader import OpenDartReader
except ImportError:
    OpenDartReader = None

KST = timezone(timedelta(hours=9))
OUT_PATH = "cache/dart_signal_stats.json"


def wilson_lower_bound(wins: int, n: int, z: float = 1.96) -> float:
    if n <= 0:
        return 0.0
    p = wins / n
    denom = 1.0 + (z ** 2) / n
    centre = p + (z ** 2) / (2.0 * n)
    margin = z * math.sqrt((p * (1.0 - p) + (z ** 2) / (4.0 * n)) / n)
    return round(max(0.0, (centre - margin) / denom), 4)


def bayesian_win_rate(wins: int, n: int, prior_p: float = 0.5, m: float = 10.0) -> float:
    return round((wins + prior_p * m) / (n + m), 4)


def fetch_naver_daily_closes(code: str, start_yyyymmdd: str, end_yyyymmdd: str) -> List[Tuple[str, float]]:
    url = "https://api.finance.naver.com/siseJson.naver"
    params = {
        "symbol": code,
        "requestType": "1",
        "startTime": start_yyyymmdd,
        "endTime": end_yyyymmdd,
        "timeframe": "day",
    }
    try:
        resp = requests.get(url, params=params, headers={"User-Agent": "Mozilla/5.0"}, timeout=10)
        if resp.status_code != 200 or not resp.text.strip():
            return []
        rows = ast.literal_eval(resp.text.strip())
        out: List[Tuple[str, float]] = []
        for row in rows[1:]:
            if isinstance(row, list) and len(row) >= 5:
                dt_s = str(row[0]).strip()
                close_v = float(row[4])
                if close_v > 0:
                    out.append((dt_s, close_v))
        return out
    except Exception:
        return []


def build_stats(lookback_days: int = 120, max_events: int = 150) -> Dict:
    dart_key = os.environ.get("DART_API_KEY", "").strip()
    if not dart_key or OpenDartReader is None:
        raise RuntimeError("DART_API_KEY 및 opendartreader가 필요합니다.")

    dart = OpenDartReader(dart_key)
    rules = load_signal_rules()
    now = datetime.now(KST)
    start_dt = (now - timedelta(days=lookback_days)).strftime("%Y-%m-%d")
    end_dt = (now - timedelta(days=25)).strftime("%Y-%m-%d")

    df = dart.list(start=start_dt, end=end_dt)
    if df is None or df.empty:
        print("[INFO] 조회된 과거 공시가 없습니다.")
        return {}

    records = df.to_dict(orient="records")
    hits, _ = match_disclosures(
        disclosures=records,
        rules=rules,
        watchlist_codes=set(),
        already_alerted=set(),
        exclude_spac_and_reit=True,
        alert_bearish_for_all_market=True,
        respect_already_alerted=False,
    )
    hits = hits[:max_events]

    buckets: Dict[str, Dict[int, List[float]]] = {}
    end_str = now.strftime("%Y%m%d")
    for h in hits:
        rdt = str(h.get("rcept_dt", "")).replace("-", "")
        if len(rdt) != 8:
            continue
        dt_obj = datetime.strptime(rdt, "%Y%m%d")
        s_q = (dt_obj - timedelta(days=7)).strftime("%Y%m%d")
        closes = fetch_naver_daily_closes(h["stock_code"], s_q, end_str)
        time.sleep(0.08)
        if len(closes) < 5:
            continue

        # 공시일 직전 거래일(T-1) 기준 수익률 계산
        idx_t0: Optional[int] = None
        for i, (d_s, _) in enumerate(closes):
            if d_s >= rdt:
                idx_t0 = i
                break
        if idx_t0 is None or idx_t0 < 1:
            continue
        base_px = closes[idx_t0 - 1][1]
        code = h["signal_code"]
        buckets.setdefault(code, {1: [], 5: [], 20: [], 60: []})
        for horizon in (1, 5, 20, 60):
            target_i = idx_t0 + horizon - 1
            if target_i < len(closes):
                ret_pct = (closes[target_i][1] / base_px - 1.0) * 100.0
                buckets[code][horizon].append(ret_pct)

    summary = {"updated_at": now.strftime("%Y-%m-%d %H:%M KST"), "lookback_days": lookback_days, "signals": {}}
    for code, h_map in buckets.items():
        sig_out = {}
        for horizon, vals in h_map.items():
            n = len(vals)
            if n == 0:
                continue
            wins = sum(1 for v in vals if v > 0)
            sig_out[f"T+{horizon}"] = {
                "n": n,
                "avg_ret_pct": round(sum(vals) / n, 2),
                "raw_win_rate": round(wins / n, 4),
                "bayesian_win_rate": bayesian_win_rate(wins, n),
                "wilson_lower_bound": wilson_lower_bound(wins, n),
            }
        summary["signals"][code] = sig_out

    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    with open(OUT_PATH, "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)
    print(f"[OK] Saved {OUT_PATH} ({len(summary['signals'])} signal types)")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Build historical DART event return statistics")
    parser.add_argument("--lookback-days", type=int, default=120)
    parser.add_argument("--max-events", type=int, default=150)
    args = parser.parse_args()
    build_stats(lookback_days=args.lookback_days, max_events=args.max_events)


if __name__ == "__main__":
    main()
