#!/usr/bin/env python3
"""
초절정 매집차트 법칙별 종목 자동 스캐너 (KOSPI / KOSDAQ 일봉 기준)
- 데이터 출처: 네이버 증권 공개 시세 API (KRX 로그인 / API 키 불필요)
  1) 종목 목록: https://m.stock.naver.com/api/stocks/marketValue/{KOSPI|KOSDAQ}
  2) 일봉 OHLCV: https://fchart.stock.naver.com/sise.nhn (수정주가 기준 최근 520거래일)
- 출력: scan_results.json (웹앱 '법칙별 검색' 탭이 자동으로 읽어오는 파일)
- 주의: 실시간 호가창, 0110 순간체결량, 장전 시간외 수량, 재료·테마는
        일봉 데이터에 포함되지 않으므로 앱의 '종목 진단기'에서 직접 확인하세요.
"""

from __future__ import annotations

import json
import os
import sys
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Dict, List, Any, Tuple

import numpy as np
import pandas as pd
import requests

# =============================================================================
# 설정
# =============================================================================
OUTPUT_PATH = Path(__file__).parent / "scan_results.json"
MIN_TRADING_VALUE_EOK = 5.0   # 최소 거래대금 5억 원 (거래 없는 동전/관리주 노이즈 완화)
MAX_STOCKS_PER_LAW = 60       # 법칙당 저장 최대 종목 수 (자동점수·거래대금순)
MAX_SCAN_PER_MARKET = 600     # 시장당 시가총액 상위 탐색 한도 (빠른 GitHub Actions 실행용)
OHLCV_COUNT = 520             # 480일선 계산용 최근 거래일 수
CHART_DAYS = 60               # 웹앱 차트 표시용 최근 거래일 수
MAX_WORKERS = 10              # 병렬 조회 스레드 수

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Referer": "https://m.stock.naver.com/",
}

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

# 핵심 5대 카테고리 단순화 분류 (당일 상승 가능성 중심)
CORE_GROUPS = [
    {"id": "breakout", "name": "1. 돌파·복합 (최우선)", "desc": "복합 거래량 법칙 · 중심선(50%) 돌파 · 대박라인 돌파", "lawIds": ["combo", "v_center", "v_daebak"], "warn": False},
    {"id": "pullback", "name": "2. 1·2·3일 눌림 돌파", "desc": "아일랜드 갭 · 1~4일+ 조정 후 중심선 재돌파", "lawIds": ["law1", "law2", "law3", "law4", "law5"], "warn": False},
    {"id": "ma_support", "name": "3. 바닥·이평선 지지", "desc": "10일선 · 240일선 · 480일선 · 5/20일선 · 52주 바닥", "lawIds": ["m_10", "m_240", "m_480", "m_5_20", "b_low52"], "warn": False},
    {"id": "pattern_limit", "name": "4. 첫 상한가·패턴", "desc": "첫 상한가 · 양봉 역망치 · 복합 패턴 · 도찌 · 저점상승", "lawIds": ["l_first", "p_hammer", "p_combo", "p_123", "p_doji", "p_low_up"], "warn": False},
    {"id": "warning", "name": "5. 주의·제외 경고", "desc": "10일선 이탈 · 고점 윗꼬리 음봉 · 계단식 과열", "lawIds": ["m_10_break", "p_ddong", "v_stair_warn"], "warn": True},
]

# 당일 상승 가능성 핵심 가중치
RISE_LAW_PTS = {
    "v_center": 15, "combo": 15, "law1": 12, "law2": 10, "law3": 8, "law4": 6, "law5": 4,
    "v_daebak": 10, "l_first": 12, "m_10": 8, "m_240": 8, "m_5_20": 5, "m_480": 3,
    "p_hammer": 8, "p_combo": 8, "p_123": 5, "p_doji": 3, "p_low_up": 3,
    "m_10_break": -18, "p_ddong": -15, "v_stair_warn": -12,
}

NEWS_POS_KEYWORDS = (
    "수주", "계약", "특허", "임상", "FDA", "상한가", "급등", "호실적", "흑자", "실적",
    "신고가", "AI", "로봇", "원전", "방산", "반도체", "2차전지", "인수", "합병",
    "공급", "투자", "정부", "국책", "독점", "돌파", "승인", "허가", "매출", "성장",
)
NEWS_NEG_KEYWORDS = (
    "유상증자", "전환사채", "CB", "BW", "감자", "관리종목", "상장폐지", "적자",
    "횡령", "배임", "거래정지", "불성실", "투자위험", "투자경고", "급락", "압수수색",
)
NEWS_SHORTLIST_SIZE = 50      # 뉴스 조회 상위 후보 수 (빠른 실행용)
TOP_CANDIDATES_COUNT = 30     # 아침 8시 전 TOP 후보 저장 수


def parse_number(raw: Any) -> float:
    if raw is None:
        return 0.0
    s = str(raw).replace(",", "").strip()
    if not s or s == "-":
        return 0.0
    try:
        return float(s)
    except ValueError:
        return 0.0


def fetch_stock_list(market: str, session: requests.Session) -> List[Tuple[str, str, str]]:
    """네이버 증권 시가총액 API로 종목 목록(코드, 종목명, 시장) 수집"""
    results: List[Tuple[str, str, str]] = []
    seen = set()
    page_size = 100
    max_pages = max(1, (MAX_SCAN_PER_MARKET + page_size - 1) // page_size)

    for page in range(1, max_pages + 1):
        url = f"https://m.stock.naver.com/api/stocks/marketValue/{market}?page={page}&pageSize={page_size}"
        try:
            resp = session.get(url, headers=HEADERS, timeout=15)
            resp.raise_for_status()
            data = resp.json()
        except Exception as e:
            print(f"[WARN] {market} {page}페이지 목록 조회 실패: {e}", file=sys.stderr)
            break

        stocks = data.get("stocks") or []
        if not stocks:
            break

        for item in stocks:
            code = str(item.get("itemCode") or "").strip()
            name = str(item.get("stockName") or "").strip()
            if not code or not name or code in seen:
                continue
            # ETF/ETN/스팩/리츠/우선주 단순 제외
            if any(k in name for k in ("스팩", "SPAC", "ETN", "ETF", "KODEX", "TIGER", "RISE", "ACE")):
                continue
            seen.add(code)
            results.append((code, name, market))

        if len(stocks) < page_size:
            break

    return results


def parse_fchart_xml(xml_text: str) -> pd.DataFrame:
    root = ET.fromstring(xml_text)
    rows = []
    for node in root.findall(".//item"):
        data_attr = node.attrib.get("data", "")
        parts = data_attr.split("|")
        if len(parts) < 6:
            continue
        dt_str, o, h, l, c, v = parts[:6]
        rows.append((dt_str, float(o), float(h), float(l), float(c), float(v)))
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["날짜", "시가", "고가", "저가", "종가", "거래량"])
    return df


def fetch_ohlcv(ticker: str, count: int = OHLCV_COUNT) -> pd.DataFrame:
    url = (
        f"https://fchart.stock.naver.com/sise.nhn"
        f"?symbol={ticker}&timeframe=day&count={count}&requestType=0"
    )
    resp = requests.get(url, headers=HEADERS, timeout=12)
    resp.raise_for_status()
    return parse_fchart_xml(resp.text)


def score_news_items(items: List[Dict[str, str]]) -> Tuple[int, List[str]]:
    pos_hits: List[str] = []
    neg_hits: List[str] = []
    for it in items:
        title = it.get("title", "")
        for kw in NEWS_POS_KEYWORDS:
            if kw in title and kw not in pos_hits:
                pos_hits.append(kw)
        for kw in NEWS_NEG_KEYWORDS:
            if kw in title and kw not in neg_hits:
                neg_hits.append(kw)
    score = min(12, len(pos_hits) * 4) - min(16, len(neg_hits) * 8)
    hits = [f"+{k}" for k in pos_hits[:4]] + [f"-{k}" for k in neg_hits[:3]]
    return score, hits


def fetch_stock_news(ticker: str, page_size: int = 3) -> List[Dict[str, str]]:
    """네이버 증권 공개 뉴스 JSON API 조회 (로그인·키 불필요)"""
    url = f"https://m.stock.naver.com/api/news/stock/{ticker}?pageSize={page_size}&page=1"
    resp = requests.get(url, headers=HEADERS, timeout=8)
    resp.raise_for_status()
    raw = resp.json()
    # 응답 구조가 리스트([{"items": [...]}]) 또는 딕셔너리일 수 있어 유연하게 파싱
    articles = []
    if isinstance(raw, list):
        for group in raw:
            if isinstance(group, dict) and isinstance(group.get("items"), list):
                articles.extend(group["items"])
            elif isinstance(group, dict) and group.get("title"):
                articles.append(group)
    elif isinstance(raw, dict):
        if isinstance(raw.get("items"), list):
            articles.extend(raw["items"])
        elif isinstance(raw.get("result"), list):
            articles.extend(raw["result"])

    out: List[Dict[str, str]] = []
    seen_titles = set()
    for a in articles:
        title = str(a.get("title") or a.get("tit") or "").strip()
        if not title or title in seen_titles:
            continue
        seen_titles.add(title)
        office = str(a.get("officeName") or a.get("ohnm") or "").strip()
        dt_raw = str(a.get("datetime") or a.get("dt") or "").strip()
        if len(dt_raw) >= 12 and dt_raw[:12].isdigit():
            dt_fmt = f"{dt_raw[4:6]}/{dt_raw[6:8]} {dt_raw[8:10]}:{dt_raw[10:12]}"
        else:
            dt_fmt = dt_raw[:12]
        oid = str(a.get("officeId") or a.get("oid") or "").strip()
        aid = str(a.get("articleId") or a.get("aid") or "").strip()
        if oid and aid:
            link = f"https://n.news.naver.com/mnews/article/{oid}/{aid}"
        else:
            link = f"https://m.stock.naver.com/domestic/stock/{ticker}/news"
        out.append({"title": title, "office": office, "time": dt_fmt, "url": link})
        if len(out) >= page_size:
            break
    return out


def fetch_krx_official_snapshot(auth_key: str) -> Tuple[str, Dict[str, Dict[str, Any]]]:
    """KRX Open API(AUTH_KEY)로 최신 영업일 KOSPI/KOSDAQ 공식 일별매매정보 조회 (실패 시 안전 폴백)"""
    if not auth_key:
        return "", {}
    base = "https://data-dbg.krx.co.kr/svc/apis/sto"
    headers = {"AUTH_KEY": auth_key, "Accept": "application/json"}
    kst = timezone(timedelta(hours=9))
    today = datetime.now(kst).date()

    def _get(endpoint: str, bas_dd: str) -> List[Dict[str, Any]]:
        r = requests.get(f"{base}/{endpoint}", headers=headers, params={"basDd": bas_dd}, timeout=20)
        r.raise_for_status()
        return (r.json() or {}).get("OutBlock_1") or []

    for offset in range(0, 10):
        d = today - timedelta(days=offset)
        if d.weekday() >= 5:
            continue
        bas_dd = d.strftime("%Y%m%d")
        try:
            kospi = _get("stk_bydd_trd", bas_dd)
            if not kospi:
                continue
            kosdaq = _get("ksq_bydd_trd", bas_dd)
        except Exception as e:
            print(f"[WARN] KRX Open API 조회 실패({bas_dd}): {e}", file=sys.stderr)
            return "", {}

        mapping: Dict[str, Dict[str, Any]] = {}
        for row in kospi + kosdaq:
            raw_cd = str(row.get("ISU_SRT_CD") or row.get("ISU_CD") or "").strip()
            code = raw_cd[-6:] if len(raw_cd) >= 6 else raw_cd
            if not code:
                continue
            close_p = parse_number(row.get("TDD_CLSPRC"))
            if close_p <= 0:
                continue
            mapping[code] = {
                "close": int(round(close_p)),
                "chgPct": round(parse_number(row.get("FLUC_RT")), 2),
                "volume": int(round(parse_number(row.get("ACC_TRDVOL")))),
                "tradingValEok": round(parse_number(row.get("ACC_TRDVAL")) / 100_000_000.0, 1),
            }
        if mapping:
            return d.strftime("%Y-%m-%d"), mapping
    return "", {}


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

    recent_vols = vols[-21:-1]
    prev_max_vol = float(np.max(recent_vols))
    cur_vol = float(vols[-1])

    center_break = prev_max_vol > 0 and cur_vol >= prev_max_vol * 0.5
    if center_break:
        matched.add("v_center")

    # 법칙 1: 아일랜드 갭 / 변형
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
        island_avg = float(np.mean(vols[i_island_start:i_island_end + 1]))
        prev_avg = float(np.mean(vols[max(0, n - 20):i_before + 1]))
        if gap_down and gap_up and prev_avg > 0 and island_avg < prev_avg * 0.8 and vols[i_gap_up] >= island_avg * 2.0:
            matched.add("law1")
            break

    # 법칙 2~5: 대량 거래량 -> N일 중심선 미만 조정 -> 금일 중심선 재돌파
    avg20 = float(np.mean(vols[-21:-1])) if float(np.mean(vols[-21:-1])) > 0 else 1.0
    spike_indices = [idx for idx in range(max(0, n - 15), n - 1) if vols[idx] >= avg20 * 1.8]

    for sp in reversed(spike_indices):
        gap = (n - 1) - sp - 1
        if gap < 1 or gap > 10:
            continue
        center = vols[sp] * 0.5
        if all(vols[j] < center for j in range(sp + 1, n - 1)) and vols[-1] >= center:
            if gap == 1:
                matched.add("law2")
            elif gap == 2:
                matched.add("law3")
            elif gap == 3:
                matched.add("law4")
            else:
                matched.add("law5")
            break

    # 복합 법칙: 최근 20봉 내 돌파 이벤트 2회+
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

    for cand in ("combo", "law1", "law2", "law3", "law4", "law5"):
        if cand in matched:
            primary_law = cand
            break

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
    trading_val_eok = (cur_close * cur_vol) / 100_000_000.0
    if trading_val_eok < MIN_TRADING_VALUE_EOK:
        return None

    chg_pct = ((cur_close - prev_close) / prev_close) * 100.0
    n = len(df)

    s_close = pd.Series(closes)
    ma5 = float(s_close.rolling(5).mean().iloc[-1]) if n >= 5 else np.nan
    ma10 = float(s_close.rolling(10).mean().iloc[-1]) if n >= 10 else np.nan
    ma20 = float(s_close.rolling(20).mean().iloc[-1]) if n >= 20 else np.nan
    ma240 = float(s_close.rolling(240).mean().iloc[-1]) if n >= 240 else np.nan
    ma480 = float(s_close.rolling(480).mean().iloc[-1]) if n >= 480 else np.nan
    ma5_prev = float(s_close.rolling(5).mean().iloc[-3]) if n >= 7 else np.nan

    low52 = float(np.min(lows[-min(250, n):]))
    high60_prev = float(np.max(highs[-min(61, n):-1])) if n >= 2 else cur_close

    vinfo = detect_volume_laws(df)
    matched = set(vinfo["laws"])
    primary_law = vinfo["primary_law"]

    if cur_close >= high60_prev and vinfo["center_break"]:
        matched.add("v_daebak")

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

    if is_inverted_hammer(opens[-1], highs[-1], lows[-1], closes[-1]) or is_inverted_hammer(opens[-2], highs[-2], lows[-2], closes[-2]):
        matched.add("p_hammer")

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

    if n >= 6:
        doji_today = is_doji(opens[-1], highs[-1], lows[-1], closes[-1])
        doji_yest = is_doji(opens[-2], highs[-2], lows[-2], closes[-2])
        if doji_today:
            for j in range(n - 2, max(0, n - 6), -1):
                body_j = closes[j] - opens[j]
                if body_j > 0 and opens[j] > 0 and (body_j / opens[j]) >= 0.05:
                    if opens[j] <= closes[-1] <= closes[j] and vols[-1] < vols[j] * 0.7:
                        matched.add("p_doji")
                        break
        if doji_today and doji_yest and is_doji(opens[-3], highs[-3], lows[-3], closes[-3]):
            matched.add("p_doji")

    if n >= 16 and np.min(lows[-5:]) > np.min(lows[-15:-5]) * 1.015:
        matched.add("p_low_up")

    rng = highs[-1] - lows[-1]
    if rng > 0:
        upper = highs[-1] - max(opens[-1], closes[-1])
        is_high_zone = cur_close >= np.max(closes[-min(20, n):]) * 0.92
        avg20 = float(np.mean(vols[-21:-1]))
        if is_high_zone and closes[-1] < opens[-1] and upper >= rng * 0.45 and avg20 > 0 and vols[-1] >= avg20 * 1.5:
            matched.add("p_ddong")

    pct_series = s_close.pct_change().values * 100.0
    if chg_pct >= 29.0:
        had_limit = any(pct_series[j] >= 29.0 for j in range(max(1, n - 20), n - 1))
        if not had_limit:
            matched.add("l_first")

    if low52 > 0 and cur_close <= low52 * 1.30:
        matched.add("b_low52")

    score = VOL_LAW_PTS.get(primary_law, 0) + sum(RULE_PTS.get(rid, 0) for rid in matched)
    score = max(0, min(100, score))
    grade = "A" if score >= 50 else ("B" if score >= 35 else "C")

    rise_score = sum(RISE_LAW_PTS.get(rid, 0) for rid in matched)
    if chg_pct >= 2.0 and chg_pct <= 29.8 and "v_center" in matched:
        rise_score += 4
    if trading_val_eok >= 100.0:
        rise_score += 4
    elif trading_val_eok >= 30.0:
        rise_score += 2
    rise_score = max(0, min(100, rise_score))
    diag_checks = [rid for rid in matched if rid in RULE_PTS]

    trade_date_raw = str(df["날짜"].iloc[-1])
    trade_date = (
        f"{trade_date_raw[:4]}-{trade_date_raw[4:6]}-{trade_date_raw[6:8]}"
        if len(trade_date_raw) == 8
        else trade_date_raw
    )

    def _ma_int(val: float) -> int | None:
        return None if np.isnan(val) else int(round(val))

    # 최근 60거래일 차트 캔들 데이터 (중복 저장 방지를 위해 별도 charts 맵에 저장)
    tail_df = df.iloc[-CHART_DAYS:]
    candles = []
    for row in tail_df.itertuples(index=False):
        d_raw = str(row.날짜)
        d_fmt = f"{d_raw[:4]}-{d_raw[4:6]}-{d_raw[6:8]}" if len(d_raw) == 8 else d_raw
        candles.append([
            d_fmt,
            int(round(float(row.시가))),
            int(round(float(row.고가))),
            int(round(float(row.저가))),
            int(round(float(row.종가))),
            int(round(float(row.거래량))),
        ])

    chart_info = {
        "candles": candles,
        "ma5": _ma_int(ma5),
        "ma10": _ma_int(ma10),
        "ma20": _ma_int(ma20),
        "ma240": _ma_int(ma240),
        "ma480": _ma_int(ma480),
        "prevMaxVol": int(round(vinfo["prev_max_vol"])),
    }

    return {
        "ticker": ticker,
        "name": name,
        "market": market,
        "tradeDate": trade_date,
        "price": int(round(cur_close)),
        "chgPct": round(chg_pct, 2),
        "prevVolMan": round(vinfo["prev_max_vol"] / 10000.0, 1),
        "curVolMan": round(cur_vol / 10000.0, 1),
        "centerRatio": round((cur_vol / vinfo["prev_max_vol"]) * 100.0, 1) if vinfo["prev_max_vol"] > 0 else 0.0,
        "tradingValEok": round(trading_val_eok, 1),
        "low52": int(round(low52)),
        "ma5": _ma_int(ma5),
        "ma10": _ma_int(ma10),
        "ma20": _ma_int(ma20),
        "ma240": _ma_int(ma240),
        "ma480": _ma_int(ma480),
        "volLaw": primary_law,
        "laws": sorted(matched),
        "checks": diag_checks,
        "autoScore": score,
        "autoGrade": grade,
        "riseScore": rise_score,
        "newsScore": 0,
        "newsHits": [],
        "news": [],
        "_chart": chart_info,
    }


def worker(item: Tuple[str, str, str]) -> Dict[str, Any] | None:
    ticker, name, market = item
    try:
        df = fetch_ohlcv(ticker, OHLCV_COUNT)
        return analyze_stock(ticker, name, market, df)
    except Exception:
        return None


def main() -> None:
    session = requests.Session()
    krx_key = os.environ.get("KRX_AUTH_KEY", "").strip()
    krx_date, krx_map = ("", {})
    if krx_key:
        print("[INFO] KRX_AUTH_KEY 감지 -> KRX 공식 일별매매정보 조회 중...")
        krx_date, krx_map = fetch_krx_official_snapshot(krx_key)
        if krx_map:
            print(f"[INFO] KRX 공식 확정 데이터 확보: 기준일 {krx_date}, {len(krx_map)}종목")
        else:
            print("[WARN] KRX 응답 없음/오류 -> 네이버 증권 일봉 단독으로 계속 진행합니다.")
    candidates: List[Tuple[str, str, str]] = []
    for market in ("KOSPI", "KOSDAQ"):
        found = fetch_stock_list(market, session)
        print(f"[INFO] {market} 종목 목록 수집: {len(found)}개")
        candidates.extend(found)

    if not candidates:
        raise RuntimeError("종목 목록을 가져오지 못했습니다. (네이버 증권 API 응답 없음)")

    print(f"[INFO] 총 {len(candidates)}개 종목 일봉 병렬 분석 시작...")
    by_law: Dict[str, List[Dict[str, Any]]] = {law["id"]: [] for law in LAW_CATALOG}
    analyzed_count = 0
    latest_trade_date = ""

    charts_pool: Dict[str, Dict[str, Any]] = {}
    all_matched_stocks: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futures = [ex.submit(worker, c) for c in candidates]
        for idx, fut in enumerate(as_completed(futures), 1):
            res = fut.result()
            if res is not None:
                analyzed_count += 1
                krx_item = krx_map.get(res["ticker"]) if krx_map else None
                if krx_item:
                    res["krxVerified"] = True
                    res["krxDate"] = krx_date
                    if res.get("tradeDate") == krx_date:
                        res["price"] = krx_item["close"]
                        res["chgPct"] = krx_item["chgPct"]
                        res["tradingValEok"] = krx_item["tradingValEok"]
                else:
                    res["krxVerified"] = False
                chart_obj = res.pop("_chart", None)
                if chart_obj and res.get("laws"):
                    charts_pool[res["ticker"]] = chart_obj
                if res.get("tradeDate", "") > latest_trade_date:
                    latest_trade_date = res["tradeDate"]
                if res.get("laws"):
                    all_matched_stocks.append(res)
                for lid in res["laws"]:
                    if lid in by_law:
                        by_law[lid].append(res)
            if idx % 200 == 0:
                print(f"[PROGRESS] {idx}/{len(candidates)} 처리 (유효 {analyzed_count}개)")

    if analyzed_count == 0:
        raise RuntimeError("유효한 일봉 데이터를 한 건도 분석하지 못했습니다.")

    # 아침 8시 전 TOP 후보: 경고 없는 종목 중 상승 점수·거래대금 상위 50개에 뉴스 조회
    shortlist = [
        s for s in all_matched_stocks
        if "m_10_break" not in s["laws"] and "p_ddong" not in s["laws"] and s["riseScore"] >= 15
    ]
    shortlist.sort(key=lambda x: (x["riseScore"], x["tradingValEok"]), reverse=True)
    shortlist = shortlist[:NEWS_SHORTLIST_SIZE]

    print(f"[INFO] 상위 후보 {len(shortlist)}개 최신 뉴스 수집 중...")
    def _news_worker(stk: Dict[str, Any]) -> Tuple[str, List[Dict[str, str]]]:
        try:
            return stk["ticker"], fetch_stock_news(stk["ticker"], page_size=3)
        except Exception:
            return stk["ticker"], []

    news_map: Dict[str, List[Dict[str, str]]] = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        for t, items in ex.map(_news_worker, shortlist):
            news_map[t] = items

    for s in shortlist:
        items = news_map.get(s["ticker"], [])
        n_score, n_hits = score_news_items(items)
        s["news"] = items
        s["newsScore"] = n_score
        s["newsHits"] = n_hits
        s["riseScore"] = max(0, min(100, s["riseScore"] + n_score))

    shortlist.sort(key=lambda x: (x["riseScore"], x["tradingValEok"]), reverse=True)
    top_candidates = shortlist[:TOP_CANDIDATES_COUNT]

    law_results = {}
    used_tickers = {s["ticker"] for s in top_candidates}
    for law in LAW_CATALOG:
        lid = law["id"]
        items = by_law[lid]
        items.sort(key=lambda x: (x["riseScore"], x["autoScore"], x["tradingValEok"]), reverse=True)
        top_items = items[:MAX_STOCKS_PER_LAW]
        for s in top_items:
            used_tickers.add(s["ticker"])
        law_results[lid] = {
            **law,
            "count": len(items),
            "stocks": top_items,
        }

    # 결과 목록에 실제로 포함된 종목의 차트만 저장해 JSON 용량 최적화
    charts_used = {t: charts_pool[t] for t in used_tickers if t in charts_pool}

    kst = timezone(timedelta(hours=9))
    payload = {
        "updatedAt": datetime.now(kst).strftime("%Y-%m-%d %H:%M:%S KST"),
        "tradeDate": latest_trade_date or datetime.now(kst).strftime("%Y-%m-%d"),
        "scannedCount": analyzed_count,
        "minTradingValEok": MIN_TRADING_VALUE_EOK,
        "chartDays": CHART_DAYS,
        "source": (
            f"KRX 공식 일별매매정보({krx_date}) + Naver Finance(60일 차트·뉴스) 하이브리드"
            if krx_map else "Naver Finance 공개 일봉(수정주가) + 종목 뉴스 API 기준"
        ),
        "krxEnabled": bool(krx_map),
        "krxDate": krx_date or None,
        "note": "일봉·거래량·뉴스 키워드 기반 자동 스캔 결과입니다. 실시간 호가창, 0110 순간체결량, 장전 수량은 종목 진단기에서 직접 체크하세요.",
        "coreGroups": CORE_GROUPS,
        "topCandidates": top_candidates,
        "laws": law_results,
        "charts": charts_used,
    }

    OUTPUT_PATH.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print(f"[DONE] 저장 완료: {OUTPUT_PATH} (기준일 {payload['tradeDate']}, 분석 {analyzed_count}종목)")


if __name__ == "__main__":
    main()
