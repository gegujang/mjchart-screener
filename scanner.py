#!/usr/bin/env python3
"""
초절정 매집차트 법칙별 종목 자동 스캐너 (KOSPI / KOSDAQ 일봉 기준)
- 데이터 출처: pykrx (KRX 공개 시세 데이터)
- 출력: scan_results.json (웹앱 '법칙별 검색' 탭이 자동으로 읽어오는 파일)
- 주의: 실시간 호가창, 0110 순간체결량, 장전 시간외 수량, 재료·테마는
        일봉 데이터에 포함되지 않으므로 앱의 '종목 진단기'에서 직접 확인하세요.
"""

from __future__ import annotations

import json
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Any

import numpy as np
import pandas as pd
from pykrx import stock

# =============================================================================
# 설정
# =============================================================================
OUTPUT_PATH = Path(__file__).parent / "scan_results.json"
MIN_TRADING_VALUE = 500_000_000  # 최소 거래대금 5억 원 (거래 없는 동전/관리주 노이즈 완화)
MAX_STOCKS_PER_LAW = 60          # 법칙당 저장 최대 종목 수 (거래대금·점수순)
LOOKBACK_DAYS = 750              # 480일선 계산을 위한 조회 기간 (달력 기준 약 2년+)


# 법칙 메타데이터 (웹앱과 ID 일치)
LAW_CATALOG = [
    # 거래량 법칙
    {"id": "law1", "group": "거래량 법칙", "name": "거래량 법칙 1: 아일랜드 갭/변형", "pts": 10},
    {"id": "law2", "group": "거래량 법칙", "name": "거래량 법칙 2: 1일 조정 돌파", "pts": 8},
    {"id": "law3", "group": "거래량 법칙", "name": "거래량 법칙 3: 2일 조정 돌파", "pts": 7},
    {"id": "law4", "group": "거래량 법칙", "name": "거래량 법칙 4: 3일 조정 돌파", "pts": 6},
    {"id": "law5", "group": "거래량 법칙", "name": "거래량 법칙 5: 4일+ 조정 돌파", "pts": 5},
    {"id": "combo", "group": "거래량 법칙", "name": "복합 거래량 법칙 (2회+ 연속 결합)", "pts": 10},
    {"id": "v_center", "group": "거래량 법칙", "name": "거래량 중심선(50%) 돌파", "pts": 10},
    {"id": "v_daebak", "group": "거래량 법칙", "name": "대박라인(60일 전고점) 거래량 돌파", "pts": 6},
    {"id": "v_stair_warn", "group": "경고·리스크", "name": "[주의] 계단식 거래량 과열(3일+ 연속 증가)", "pts": -6, "warn": True},
    # 이동평균선 법칙
    {"id": "m_240", "group": "이동평균선", "name": "240일선 지지 또는 돌파", "pts": 7},
    {"id": "m_480", "group": "이동평균선", "name": "480일선 바닥 지지", "pts": 3},
    {"id": "m_10", "group": "이동평균선", "name": "10일선 종가 지지", "pts": 6},
    {"id": "m_5_20", "group": "이동평균선", "name": "5일선 45도 상승 / 20일선 지지", "pts": 4},
    {"id": "m_10_break", "group": "경고·리스크", "name": "[경고] 10일선 종가 이탈", "pts": -8, "warn": True},
    # 캔들·패턴 법칙
    {"id": "p_hammer", "group": "캔들·패턴", "name": "양봉 역망치 / 더블 역망치", "pts": 6},
    {"id": "p_123", "group": "캔들·패턴", "name": "패턴 매매 원칙 1·2·3 성립", "pts": 4},
    {"id": "p_combo", "group": "캔들·패턴", "name": "복합 패턴 + 거래량 법칙 일치", "pts": 4},
    {"id": "p_doji", "group": "캔들·패턴", "name": "옆구리(임신형) 도찌 / 쓰리 도찌", "pts": 3},
    {"id": "p_low_up", "group": "캔들·패턴", "name": "앞선 저점 상승", "pts": 3},
    {"id": "p_ddong", "group": "경고·리스크", "name": "[경고] 고점 장대 윗꼬리 음봉(똥침)", "pts": -6, "warn": True},
    # 첫 상한가 / 바닥
    {"id": "l_first", "group": "첫 상한가·바닥", "name": "첫 상한가 (최근 20일 내 최초)", "pts": 5},
    {"id": "b_low52", "group": "첫 상한가·바닥", "name": "52주 신저가 바닥권 (+30% 이내)", "pts": 0},
]

RULE_PTS = {
    "v_center": 10, "v_daebak": 6, "v_stair_warn": -6,
    "m_240": 7, "m_480": 3, "m_10": 6, "m_5_20": 4, "m_10_break": -8,
    "p_hammer": 6, "p_123": 4, "p_combo": 4, "p_doji": 3, "p_low_up": 3, "p_ddong": -6,
    "l_first": 5,
}
VOL_LAW_PTS = {"none": 0, "law1": 10, "law2": 8, "law3": 7, "law4": 6, "law5": 5, "combo": 10}


def get_latest_trading_date() -> str:
    """오늘 기준으로 최근 KRX 영업일(YYYYMMDD)을 반환"""
    dt = datetime.now()
    for _ in range(10):
        dstr = dt.strftime("%Y%m%d")
        try:
            df = stock.get_market_ohlcv_by_ticker(dstr, market="KOSPI")
            if df is not None and not df.empty and df["거래량"].sum() > 0:
                return dstr
        except Exception:
            pass
        dt -= timedelta(days=1)
    raise RuntimeError("최근 KRX 영업일 데이터를 찾지 못했습니다.")


def is_inverted_hammer(o: float, h: float, l: float, c: float) -> bool:
    """양봉 역망치: 윗꼬리가 몸통의 1.5배 이상, 아랫꼬리 짧음, 양봉"""
    rng = h - l
    if rng <= 0:
        return False
    body = abs(c - o)
    upper = h - max(o, c)
    lower = min(o, c) - l
    return (c >= o) and (upper >= max(body * 1.5, rng * 0.45)) and (lower <= rng * 0.2)


def is_doji(o: float, h: float, l: float, c: float) -> bool:
    rng = h - l
    if rng <= 0:
        return False
    return abs(c - o) <= rng * 0.18


def detect_volume_laws(df: pd.DataFrame) -> Dict[str, Any]:
    """최근 25봉 내 거래량 법칙 1~5, 복합 법칙 판정"""
    vols = df["거래량"].values.astype(float)
    opens = df["시가"].values.astype(float)
    highs = df["고가"].values.astype(float)
    lows = df["저가"].values.astype(float)
    closes = df["종가"].values.astype(float)

    matched = set()
    primary_law = "none"

    n = len(df)
    if n < 25:
        return {"laws": [], "primary_law": "none", "prev_max_vol": 0.0, "center_break": False}

    # 기준일: 최근 20거래일 중 오늘을 제외한 최대 거래량일
    recent_vols = vols[-21:-1]
    max_idx_rel = int(np.argmax(recent_vols))
    prev_max_vol = float(recent_vols[max_idx_rel])
    cur_vol = float(vols[-1])

    # 거래량 중심선(50%) 돌파 여부
    center_break = prev_max_vol > 0 and cur_vol >= prev_max_vol * 0.5
    if center_break:
        matched.add("v_center")

    # 법칙 1: 아일랜드 갭 / 변형 (갭하락 -> 1~4일 외딴섬 저거래량 -> 갭상승 + 대량 거래량)
    for k in range(1, 5):
        if n < k + 4:
            continue
        i_gap_up = n - 1
        i_island_end = n - 2
        i_island_start = n - 1 - k
        i_before = i_island_start - 1
        if i_before < 1:
            continue
        gap_down = highs[i_island_start] < lows[i_before]
        gap_up = lows[i_gap_up] > highs[i_island_end]
        island_low_vol = np.mean(vols[i_island_start:i_island_end + 1]) < np.mean(vols[max(0, n - 20):i_before + 1]) * 0.8
        surge_vol = vols[i_gap_up] >= np.mean(vols[i_island_start:i_island_end + 1]) * 2.0
        if gap_down and gap_up and island_low_vol and surge_vol:
            matched.add("law1")
            break

    # 법칙 2~5: 대량 거래량(20일 평균의 1.8배+) -> N일 연속 중심선(50%) 하회 조정 -> 금일 중심선 재돌파
    avg20 = float(np.mean(vols[-21:-1])) if np.mean(vols[-21:-1]) > 0 else 1.0
    spike_indices = []
    for idx in range(max(0, n - 15), n - 1):
        if vols[idx] >= avg20 * 1.8:
            spike_indices.append(idx)

    law_events = []
    for sp in reversed(spike_indices):
        gap = (n - 1) - sp - 1  # 스파이크와 금일 사이의 조정일 수
        if gap < 1 or gap > 10:
            continue
        center = vols[sp] * 0.5
        if all(vols[j] < center for j in range(sp + 1, n - 1)) and vols[-1] >= center:
            if gap == 1:
                matched.add("law2")
                law_events.append("law2")
            elif gap == 2:
                matched.add("law3")
                law_events.append("law3")
            elif gap == 3:
                matched.add("law4")
                law_events.append("law4")
            else:
                matched.add("law5")
                law_events.append("law5")
            break

    # 과거 20봉 내에도 동일한 돌파 이벤트가 1회 이상 더 있었는지 -> 복합 법칙
    combo_count = 0
    for t in range(max(12, n - 20), n):
        base_avg = float(np.mean(vols[max(0, t - 20):t]))
        if base_avg <= 0:
            continue
        for back in range(2, 7):
            sp = t - back
            if sp < 0:
                continue
            if vols[sp] >= base_avg * 1.7:
                c = vols[sp] * 0.5
                if all(vols[j] < c for j in range(sp + 1, t)) and vols[t] >= c:
                    combo_count += 1
                    break
    if combo_count >= 2 and any(x in matched for x in ("law2", "law3", "law4", "law5")):
        matched.add("combo")

    # 우선 법칙 선택
    for cand in ("combo", "law1", "law2", "law3", "law4", "law5"):
        if cand in matched:
            primary_law = cand
            break

    # 계단식 거래량 과열(주의): 최근 4일 거래량 연속 증가 + 양봉 연속
    if n >= 5 and vols[-1] > vols[-2] > vols[-3] > vols[-4] and closes[-1] > opens[-1] and closes[-2] > opens[-2]:
        matched.add("v_stair_warn")

    return {
        "laws": sorted(matched),
        "primary_law": primary_law,
        "prev_max_vol": prev_max_vol,
        "center_break": center_break,
    }


def analyze_stock(ticker: str, name: str, market: str, df: pd.DataFrame) -> Dict[str, Any] | None:
    if df is None or len(df) < 30:
        return None

    df = df.sort_index()
    closes = df["종가"].values.astype(float)
    opens = df["시가"].values.astype(float)
    highs = df["고가"].values.astype(float)
    lows = df["저가"].values.astype(float)
    vols = df["거래량"].values.astype(float)

    cur_close = float(closes[-1])
    prev_close = float(closes[-2])
    if prev_close <= 0 or cur_close <= 0:
        return None

    cur_vol = float(vols[-1])
    trading_val = cur_close * cur_vol
    if trading_val < MIN_TRADING_VALUE:
        return None

    chg_pct = ((cur_close - prev_close) / prev_close) * 100.0
    n = len(df)

    # 이동평균선 계산
    s_close = pd.Series(closes)
    ma5 = float(s_close.rolling(5).mean().iloc[-1]) if n >= 5 else np.nan
    ma10 = float(s_close.rolling(10).mean().iloc[-1]) if n >= 10 else np.nan
    ma20 = float(s_close.rolling(20).mean().iloc[-1]) if n >= 20 else np.nan
    ma240 = float(s_close.rolling(240).mean().iloc[-1]) if n >= 240 else np.nan
    ma480 = float(s_close.rolling(480).mean().iloc[-1]) if n >= 480 else np.nan
    ma5_prev = float(s_close.rolling(5).mean().iloc[-3]) if n >= 7 else np.nan

    # 52주(250거래일) 신저가
    low52 = float(np.min(lows[-min(250, n):]))
    high60_prev = float(np.max(highs[-min(61, n):-1])) if n >= 2 else cur_close

    # 거래량 법칙 판정
    vinfo = detect_volume_laws(df)
    matched = set(vinfo["laws"])
    primary_law = vinfo["primary_law"]

    # 대박라인(60일 전고점) 거래량 동반 돌파
    if cur_close >= high60_prev and vinfo["center_break"]:
        matched.add("v_daebak")

    # 이동평균선 법칙
    if not np.isnan(ma240):
        dist240 = (cur_close - ma240) / ma240
        if -0.02 <= dist240 <= 0.12 or (prev_close < ma240 and cur_close >= ma240):
            matched.add("m_240")
    if not np.isnan(ma480):
        dist480 = (cur_close - ma480) / ma480
        if -0.03 <= dist480 <= 0.10:
            matched.add("m_480")
    if not np.isnan(ma10):
        if cur_close >= ma10 and lows[-1] <= ma10 * 1.04:
            matched.add("m_10")
        elif cur_close < ma10 and prev_close < ma10:
            matched.add("m_10_break")
    if not np.isnan(ma5) and not np.isnan(ma5_prev) and not np.isnan(ma20):
        ma5_up = ma5 > ma5_prev * 1.02
        near20 = (cur_close >= ma20 and lows[-1] <= ma20 * 1.04)
        if (ma5_up and cur_close >= ma5) or near20:
            matched.add("m_5_20")

    # 캔들·패턴 법칙
    cur_hammer = is_inverted_hammer(opens[-1], highs[-1], lows[-1], closes[-1])
    prev_hammer = is_inverted_hammer(opens[-2], highs[-2], lows[-2], closes[-2])
    if cur_hammer or prev_hammer:
        matched.add("p_hammer")

    # 패턴 매매 원칙 1·2·3 (양봉/역망치 - 음봉 N개 - 양봉/역망치 재돌파)
    if closes[-1] > opens[-1] and n >= 8:
        for gap in range(1, 6):
            idx_base = n - 2 - gap
            if idx_base < 0:
                continue
            all_bear = all(closes[j] < opens[j] for j in range(idx_base + 1, n - 1))
            if closes[idx_base] > opens[idx_base] and all_bear and closes[-1] >= closes[idx_base] * 0.98:
                matched.add("p_123")
                break

    if "p_123" in matched and primary_law != "none":
        matched.add("p_combo")

    # 옆구리(임신형) 도찌 / 쓰리 도찌 (기준 장대양봉 몸통 안 거래량 축소)
    if n >= 6:
        doji_today = is_doji(opens[-1], highs[-1], lows[-1], closes[-1])
        doji_yest = is_doji(opens[-2], highs[-2], lows[-2], closes[-2])
        if doji_today:
            for j in range(n - 2, max(0, n - 6), -1):
                body_j = closes[j] - opens[j]
                if body_j > 0 and (body_j / opens[j]) >= 0.05:
                    if opens[j] <= closes[-1] <= closes[j] and vols[-1] < vols[j] * 0.7:
                        matched.add("p_doji")
                        break
        if doji_today and doji_yest and is_doji(opens[-3], highs[-3], lows[-3], closes[-3]):
            matched.add("p_doji")

    # 앞선 저점 상승 (최근 5일 저점 > 그 이전 10일 저점)
    if n >= 16:
        if np.min(lows[-5:]) > np.min(lows[-15:-5]) * 1.015:
            matched.add("p_low_up")

    # 고점 장대 윗꼬리 음봉(똥침, 경고)
    rng = highs[-1] - lows[-1]
    if rng > 0:
        upper = highs[-1] - max(opens[-1], closes[-1])
        is_high_zone = cur_close >= np.max(closes[-min(20, n):]) * 0.92
        if is_high_zone and closes[-1] < opens[-1] and upper >= rng * 0.45 and vols[-1] >= np.mean(vols[-21:-1]) * 1.5:
            matched.add("p_ddong")

    # 첫 상한가 (등락률 +29.0% 이상 & 직전 19거래일 내 상한가 없음)
    pct_series = s_close.pct_change().values * 100.0
    if chg_pct >= 29.0:
        had_limit = any(pct_series[j] >= 29.0 for j in range(max(1, n - 20), n - 1))
        if not had_limit:
            matched.add("l_first")

    # 52주 신저가 바닥권 (+30% 이내)
    if low52 > 0 and cur_close <= low52 * 1.30:
        matched.add("b_low52")

    # 기본 점수 계산 (앱의 6대 분야 중 일봉으로 자동 판정 가능한 항목 합산)
    score = VOL_LAW_PTS.get(primary_law, 0)
    for rid in matched:
        score += RULE_PTS.get(rid, 0)
    score = max(0, min(100, score))

    # 등급 (자동 판정 항목만으로도 최대 ~65~72점 가능 -> 참고 표시용)
    if score >= 50:
        grade = "A"
    elif score >= 35:
        grade = "B"
    else:
        grade = "C"

    # 체크박스 ID 목록 (앱 진단기에 바로 체크해서 넘기기 위함)
    diag_checks = [rid for rid in matched if rid in RULE_PTS]

    return {
        "ticker": ticker,
        "name": name,
        "market": market,
        "price": int(round(cur_close)),
        "chgPct": round(chg_pct, 2),
        "prevVolMan": round(vinfo["prev_max_vol"] / 10000.0, 1),
        "curVolMan": round(cur_vol / 10000.0, 1),
        "centerRatio": round((cur_vol / vinfo["prev_max_vol"]) * 100.0, 1) if vinfo["prev_max_vol"] > 0 else 0.0,
        "tradingValEok": round(trading_val / 100_000_000.0, 1),
        "low52": int(round(low52)),
        "volLaw": primary_law,
        "laws": sorted(matched),
        "checks": diag_checks,
        "autoScore": score,
        "autoGrade": grade,
    }


def main() -> None:
    target_date = get_latest_trading_date()
    start_date = (datetime.strptime(target_date, "%Y%m%d") - timedelta(days=LOOKBACK_DAYS)).strftime("%Y%m%d")
    print(f"[INFO] 기준 영업일: {target_date} (조회 시작: {start_date})")

    # 당일 시세로 거래대금 필터링 (속도 대폭 단축)
    candidates = []
    for market in ("KOSPI", "KOSDAQ"):
        day_df = stock.get_market_ohlcv_by_ticker(target_date, market=market)
        if day_df is None or day_df.empty:
            continue
        day_df = day_df[day_df["거래대금"] >= MIN_TRADING_VALUE]
        day_df = day_df.sort_values("거래대금", ascending=False)
        for ticker in day_df.index.tolist():
            name = stock.get_market_ticker_name(ticker)
            # 우선주/스팩/ETF 단순 제외
            if any(k in name for k in ("스팩", "SPAC", "ETN", "ETF")):
                continue
            candidates.append((ticker, name, market))

    print(f"[INFO] 거래대금 {MIN_TRADING_VALUE // 100_000_000}억+ 분석 대상: {len(candidates)}종목")

    by_law: Dict[str, List[Dict[str, Any]]] = {law["id"]: [] for law in LAW_CATALOG}
    analyzed_count = 0

    for idx, (ticker, name, market) in enumerate(candidates, 1):
        try:
            df = stock.get_market_ohlcv_by_date(start_date, target_date, ticker)
            res = analyze_stock(ticker, name, market, df)
            analyzed_count += 1
            if res and res["laws"]:
                for lid in res["laws"]:
                    if lid in by_law:
                        by_law[lid].append(res)
        except Exception as e:
            print(f"[WARN] {ticker} ({name}) 스킵: {e}", file=sys.stderr)

        if idx % 100 == 0:
            print(f"[PROGRESS] {idx}/{len(candidates)} 완료...")
        time.sleep(0.03)  # KRX 요청 부하 완화

    # 법칙별 정렬 & 상위 N개 슬림화
    law_results = {}
    for law in LAW_CATALOG:
        lid = law["id"]
        items = by_law[lid]
        items.sort(key=lambda x: (x["autoScore"], x["tradingValEok"]), reverse=True)
        law_results[lid] = {
            **law,
            "count": len(items),
            "stocks": items[:MAX_STOCKS_PER_LAW],
        }

    payload = {
        "updatedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S KST"),
        "tradeDate": f"{target_date[:4]}-{target_date[4:6]}-{target_date[6:8]}",
        "scannedCount": analyzed_count,
        "minTradingValEok": MIN_TRADING_VALUE // 100_000_000,
        "note": "일봉·거래량 기반 자동 스캔 결과입니다. 실시간 호가창, 0110 순간체결량, 장전 수량, 재료는 종목 진단기에서 직접 체크하세요.",
        "laws": law_results,
    }

    OUTPUT_PATH.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[DONE] 저장 완료: {OUTPUT_PATH} (분석 {analyzed_count}종목)")


if __name__ == "__main__":
    main()
