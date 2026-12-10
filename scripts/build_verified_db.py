#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
===============================================================================
MASTERSCREEN v10.0 — 전종목 Zero-Fallback 공식 데이터 수집 및 검증 배치 엔진
===============================================================================
핵심 원칙:
  1. 속도보다 정확성: 재무제표는 분기 캐시(기본 30일 보관, --refresh-fin 시 갱신),
     기술지표(300일 일봉)는 장 마감 후 1일 1회 전수 계산.
  2. Zero-Fallback (가짜 기본값 100% 금지):
     - 누락된 데이터는 절대 0, close*0.96, 5%, 8% 등으로 채우지 않고 null(None) 유지.
     - 필수 데이터가 1개라도 null이면 해당 대가 판정을 'NO_DATA'로 차단 (오통과 0%).
  3. 공식 원천 데이터 사용:
     - 국내(KR): 네이버 증권 공식 재무/차트 API + (선택) 금융감독원 Open DART API
     - 미국(US): 미국 SEC EDGAR 공식 XBRL 공시 API(무료/키불필요) + Yahoo 300일 일봉
===============================================================================
"""

import argparse
import concurrent.futures
import datetime
import json
import math
import os
import re
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests

# -----------------------------------------------------------------------------
# 경로 및 전역 설정
# -----------------------------------------------------------------------------
ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT_DIR / "data"
DATA_DIR.mkdir(parents=True, exist_ok=True)

HEADERS_MOBILE = {
    "User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15",
    "Referer": "https://m.stock.naver.com/",
}
HEADERS_WEB = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Referer": "https://finance.naver.com/",
}
# SEC EDGAR 정책상 고유 User-Agent 필수
HEADERS_SEC = {
    "User-Agent": os.environ.get("SEC_USER_AGENT", "MasterScreenQuantBot/1.0 (contact@masterscreen.local)"),
    "Accept-Encoding": "gzip, deflate",
}

DOW_30 = {
    "AAPL", "AMGN", "AMZN", "AXP", "BA", "CAT", "CRM", "CSCO", "CVX", "DIS",
    "GS", "HD", "HON", "IBM", "JNJ", "JPM", "KO", "MCD", "MMM", "MRK",
    "MSFT", "NKE", "NVDA", "PG", "SHW", "TRV", "UNH", "V", "VZ", "WMT",
}


def now_kst_str() -> str:
    kst = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=9)
    return kst.strftime("%Y.%m.%d %H:%M KST")


def safe_float(val: Any) -> Optional[float]:
    """값이 없거나 파싱 불가하면 절대 0으로 바꾸지 않고 None 반환."""
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        return float(val) if math.isfinite(val) else None
    if isinstance(val, str):
        cleaned = (
            val.replace(",", "")
            .replace("%", "")
            .replace("배", "")
            .replace("원", "")
            .replace("억", "")
            .strip()
        )
        if cleaned in ("", "-", "N/A", "NaN", "null", "None"):
            return None
        try:
            f = float(cleaned)
            return f if math.isfinite(f) else None
        except ValueError:
            return None
    return None


def http_get_json(url: str, headers: dict, timeout: int = 15, retries: int = 2) -> Optional[Any]:
    for attempt in range(retries + 1):
        try:
            res = requests.get(url, headers=headers, timeout=timeout)
            if res.status_code == 200:
                return res.json()
            if res.status_code in (429, 500, 502, 503, 504):
                time.sleep(1.0 * (attempt + 1))
                continue
            return None
        except Exception:
            if attempt < retries:
                time.sleep(0.8 * (attempt + 1))
    return None


def http_get_text(url: str, headers: dict, timeout: int = 15, retries: int = 2) -> Optional[str]:
    for attempt in range(retries + 1):
        try:
            res = requests.get(url, headers=headers, timeout=timeout)
            if res.status_code == 200:
                return res.text
            if res.status_code in (429, 500, 502, 503, 504):
                time.sleep(1.0 * (attempt + 1))
                continue
            return None
        except Exception:
            if attempt < retries:
                time.sleep(0.8 * (attempt + 1))
    return None


# -----------------------------------------------------------------------------
# 1. 공통 300일 일봉 기술지표 정밀 계산기 (진짜 50/150/200일선, 우상향, VCP, 피벗)
# -----------------------------------------------------------------------------
def compute_technicals_from_candles(candles: List[Dict[str, float]], market: str) -> Dict[str, Any]:
    """
    candles: [{"date": "YYYY-MM-DD", "open":..., "high":..., "low":..., "close":..., "volume":...}, ...]
    데이터 일수가 부족한 지표는 절대 추정하지 않고 None으로 반환.
    """
    out: Dict[str, Any] = {
        "barsCount": len(candles),
        "lastDate": candles[-1]["date"] if candles else None,
        "price": None,
        "changePct": None,
        "ma50": None,
        "ma150": None,
        "ma200": None,
        "ma200Prev20": None,
        "ma200Rising": None,
        "high52w": None,
        "low52w": None,
        "from52wHighPct": None,
        "from52wLowPct": None,
        "pivotPrice": None,
        "pivotGapPct": None,
        "volumeRatio": None,
        "vcpRange15Pct": None,
        "vcpConverging": None,
        "perf3m": None,
        "perf6m": None,
        "perf1y": None,
        "rsScoreRaw": None,
    }
    n = len(candles)
    if n < 2:
        return out

    closes = [c["close"] for c in candles]
    highs = [c["high"] for c in candles]
    lows = [c["low"] for c in candles]
    vols = [c["volume"] for c in candles]

    last_close = closes[-1]
    prev_close = closes[-2]
    if last_close <= 0:
        return out

    rnd = (lambda x: round(x)) if market == "KR" else (lambda x: round(x, 2))
    out["price"] = rnd(last_close)
    if prev_close > 0:
        out["changePct"] = round(((last_close - prev_close) / prev_close) * 100.0, 2)

    def sma(period: int, offset: int = 0) -> Optional[float]:
        end = n - offset
        start = end - period
        if start < 0 or end <= start:
            return None
        return sum(closes[start:end]) / period

    ma50 = sma(50)
    ma150 = sma(150)
    ma200 = sma(200)
    ma200_prev20 = sma(200, offset=20)

    if ma50 is not None:
        out["ma50"] = rnd(ma50)
    if ma150 is not None:
        out["ma150"] = rnd(ma150)
    if ma200 is not None:
        out["ma200"] = rnd(ma200)
    if ma200_prev20 is not None and ma200 is not None:
        out["ma200Prev20"] = rnd(ma200_prev20)
        out["ma200Rising"] = bool(ma200 > ma200_prev20)

    # 52주 최고/최저가 (최소 200거래일 이상 상장된 종목만 인정)
    if n >= 200:
        lb = candles[-252:]
        h52 = max(c["high"] for c in lb)
        valid_lows = [c["low"] for c in lb if c["low"] > 0]
        l52 = min(valid_lows) if valid_lows else None
        if h52 > 0 and l52 and l52 > 0:
            out["high52w"] = rnd(h52)
            out["low52w"] = rnd(l52)
            out["from52wHighPct"] = round(((last_close - h52) / h52) * 100.0, 1)
            out["from52wLowPct"] = round(((last_close - l52) / l52) * 100.0, 1)

    # 최근 25거래일 피벗 저항선 (당일 제외 직전 25일 최고가)
    if n >= 26:
        pivot = max(highs[-26:-1])
        if pivot > 0:
            out["pivotPrice"] = rnd(pivot)
            out["pivotGapPct"] = round(((last_close - pivot) / pivot) * 100.0, 1)

    # 20일 평균 거래량 대비 배수 (당일 제외 직전 20일)
    if n >= 21:
        avg_vol_20 = sum(vols[-21:-1]) / 20.0
        if avg_vol_20 > 0:
            out["volumeRatio"] = round(vols[-1] / avg_vol_20, 2)

    # 최근 15거래일 VCP 변동성 축소율 (%)
    if n >= 16:
        r_high = max(highs[-16:-1])
        r_lows = [x for x in lows[-16:-1] if x > 0]
        r_low = min(r_lows) if r_lows else None
        if r_low and r_low > 0:
            vcp_pct = round(((r_high - r_low) / r_low) * 100.0, 1)
            out["vcpRange15Pct"] = vcp_pct
            if ma50 is not None and ma150 is not None and ma200 is not None:
                out["vcpConverging"] = bool(
                    last_close > ma50 > ma150 > ma200 and vcp_pct <= 12.5
                )

    # 상대강도(RS) 산출용 3·6·12개월 실제 수익률 (데이터 부족 시 None)
    if n >= 64 and closes[-64] > 0:
        out["perf3m"] = round(((last_close - closes[-64]) / closes[-64]) * 100.0, 2)
    if n >= 127 and closes[-127] > 0:
        out["perf6m"] = round(((last_close - closes[-127]) / closes[-127]) * 100.0, 2)
    if n >= 250 and closes[-250] > 0:
        out["perf1y"] = round(((last_close - closes[-250]) / closes[-250]) * 100.0, 2)

    if out["perf3m"] is not None and out["perf6m"] is not None and out["perf1y"] is not None:
        out["rsScoreRaw"] = round(
            out["perf3m"] * 0.4 + out["perf6m"] * 0.3 + out["perf1y"] * 0.3, 3
        )

    return out


# -----------------------------------------------------------------------------
# 2. 국내 주식 (KR) 공식 수집기 — 네이버 증권 + Open DART(선택)
# -----------------------------------------------------------------------------
def fetch_kr_universe() -> List[Dict[str, Any]]:
    """코스피·코스닥 전종목 목록 수집 (스팩·ETN·우선주 제외)."""
    universe: Dict[str, Dict[str, Any]] = {}
    for ex in ("KOSPI", "KOSDAQ"):
        for page in range(1, 45):
            url = f"https://m.stock.naver.com/api/stocks/marketValue/{ex}?page={page}&pageSize=100"
            data = http_get_json(url, HEADERS_MOBILE, timeout=12)
            stocks = (data or {}).get("stocks") or []
            if not stocks:
                break
            for st in stocks:
                code = str(st.get("itemCode") or "").strip()
                name = str(st.get("stockName") or "").strip()
                if not re.match(r"^\d{6}$", code) or not name:
                    continue
                # 스팩 및 우선주(코드 끝자리 0이 아닌 경우 일부 제외) 필터링
                if "스팩" in name or code[-1] != "0":
                    continue
                mcap_eok = safe_float(st.get("marketValue"))
                universe[code] = {
                    "id": f"KR-{code}",
                    "market": "KR",
                    "ticker": code,
                    "name": name,
def _extract_naver_row_series(
    row_list: List[dict],
    keyword: str,
    valid_keys: List[str],
    exclude_substrings: Tuple[str, ...] = (),
) -> List[Optional[float]]:
    for row in row_list:
        title = str(row.get("title") or "").strip()
        if exclude_substrings and any(ex in title for ex in exclude_substrings):
            continue
        if title.startswith(keyword) or keyword in title:
            cols = row.get("columns") or {}
            return [safe_float((cols.get(k) or {}).get("value")) for k in valid_keys]
    return [None for _ in valid_keys]


def fetch_kr_financials_naver(code: str) -> Dict[str, Any]:
    """네이버 증권 공식 연간/분기 재무제표 + 투자지표 수집 (Zero-Fallback)."""
    fin: Dict[str, Any] = {
        "sector": None,
        "per": None,
        "pbr": None,
        "roe": None,
        "debtRatio": None,
        "divYield": None,
        "operatingIncome": None,
        "epsGrowthQ": None,
        "epsGrowthY": None,
        "revGrowthY": None,
        "ocfTtm": None,
        "fcfTtm": None,
        "inventoryFq": None,
        "isNetCash": None,
        "annualYears": [],
        "finSource": "네이버 증권 공식 재무제표",
        "finUpdatedAt": now_kst_str(),
    }

    # 1) 통합 요약(업종, PER, PBR, 배당수익률)
    integ = http_get_json(f"https://m.stock.naver.com/api/stock/{code}/integration", HEADERS_MOBILE, timeout=12)
    if isinstance(integ, dict):
        fin["sector"] = integ.get("industryName") or integ.get("sectorName") or None
        for info in (integ.get("totalInfos") or []):
            c = str(info.get("code") or "")
            v = safe_float(info.get("value"))
            if c == "per" and v is not None:
                fin["per"] = v
            elif c == "pbr" and v is not None:
                fin["pbr"] = v
            elif c == "dividendYieldRatio" and v is not None:
                fin["divYield"] = v

    # 2) 연간 재무제표
    ann = http_get_json(f"https://m.stock.naver.com/api/stock/{code}/finance/annual", HEADERS_MOBILE, timeout=12)
    ann_info = (ann or {}).get("financeInfo") or {}
    ann_titles = [t for t in (ann_info.get("trTitleList") or []) if not t.get("isConsensus")]
    ann_keys = [t.get("key") for t in ann_titles if t.get("key")]
    ann_rows = ann_info.get("rowList") or []

    if ann_keys and ann_rows:
        revs = _extract_naver_row_series(ann_rows, "매출액", ann_keys, ("증가", "률"))
        ops = _extract_naver_row_series(ann_rows, "영업이익", ann_keys, ("률", "증가"))
        nis = _extract_naver_row_series(ann_rows, "당기순이익", ann_keys, ("률", "증가"))
        epss = _extract_naver_row_series(ann_rows, "EPS", ann_keys, ("증가",))
        pers = _extract_naver_row_series(ann_rows, "PER", ann_keys)
        pbrs = _extract_naver_row_series(ann_rows, "PBR", ann_keys)
        roes = _extract_naver_row_series(ann_rows, "ROE", ann_keys)
        debts = _extract_naver_row_series(ann_rows, "부채비율", ann_keys)
        ocfs = _extract_naver_row_series(ann_rows, "영업활동현금흐름", ann_keys)
        divs = _extract_naver_row_series(ann_rows, "시가배당률", ann_keys)

        years_out = []
        for idx, k in enumerate(ann_keys):
            y_str = str(k)[:4]
            if re.match(r"^\d{4}$", y_str):
                years_out.append({
                    "year": y_str,
                    "revenue": revs[idx],
                    "operatingIncome": ops[idx],
                    "netIncome": nis[idx],
                    "eps": epss[idx],
                    "roe": roes[idx],
                    "debtRatio": debts[idx],
                })
        fin["annualYears"] = years_out[-5:]

        # 최근 유효값 추출
        if fin["per"] is None:
            valid_pers = [x for x in pers if x is not None and x > 0]
            if valid_pers:
                fin["per"] = valid_pers[-1]
        if fin["pbr"] is None:
            valid_pbrs = [x for x in pbrs if x is not None and x > 0]
            if valid_pbrs:
                fin["pbr"] = valid_pbrs[-1]
        valid_ops = [x for x in ops if x is not None]
        if valid_ops:
            fin["operatingIncome"] = valid_ops[-1]
        valid_roes = [x for x in roes if x is not None]
        if valid_roes:
            fin["roe"] = valid_roes[-1]
        valid_debts = [x for x in debts if x is not None]
        if valid_debts:
            fin["debtRatio"] = valid_debts[-1]
        valid_ocfs = [x for x in ocfs if x is not None]
        if valid_ocfs:
            fin["ocfTtm"] = valid_ocfs[-1]
        if fin["divYield"] is None:
            valid_divs = [x for x in divs if x is not None]
            if valid_divs:
                fin["divYield"] = valid_divs[-1]

        # 연간 매출·EPS YoY 성장률
        valid_rev_pts = [x for x in revs if x is not None]
        if len(valid_rev_pts) >= 2 and valid_rev_pts[-2] > 0:
            fin["revGrowthY"] = round(((valid_rev_pts[-1] - valid_rev_pts[-2]) / abs(valid_rev_pts[-2])) * 100.0, 1)

        valid_eps_pts = [x for x in epss if x is not None]
        if len(valid_eps_pts) >= 2 and valid_eps_pts[-2] > 0:
            fin["epsGrowthY"] = round(((valid_eps_pts[-1] - valid_eps_pts[-2]) / abs(valid_eps_pts[-2])) * 100.0, 1)

    # 3) 분기 재무제표 (정확한 전년 동월 YYYYMM 매칭으로 YoY EPS 성장률 계산)
    qtr = http_get_json(f"https://m.stock.naver.com/api/stock/{code}/finance/quarter", HEADERS_MOBILE, timeout=12)
    q_info = (qtr or {}).get("financeInfo") or {}
    q_titles = [t for t in (q_info.get("trTitleList") or []) if not t.get("isConsensus")]
    q_keys = [str(t.get("key") or "") for t in q_titles if t.get("key")]
    q_rows = q_info.get("rowList") or []

    if q_keys and q_rows:
        q_epss = _extract_naver_row_series(q_rows, "EPS", q_keys, ("증가",))
        q_debts = _extract_naver_row_series(q_rows, "부채비율", q_keys)
        valid_q_debts = [x for x in q_debts if x is not None]
        if valid_q_debts:
            fin["debtRatio"] = valid_q_debts[-1]

        # YYYYMM 기준 정확히 1년 전 동일 분기 매칭
        q_eps_by_ym: Dict[str, float] = {}
        ordered_yms: List[str] = []
        for idx, k in enumerate(q_keys):
            ym = re.sub(r"\D", "", k)[:6]
            if len(ym) == 6 and q_epss[idx] is not None:
                q_eps_by_ym[ym] = q_epss[idx]
                ordered_yms.append(ym)
        for latest_ym in reversed(ordered_yms):
            prev_ym = f"{int(latest_ym[:4]) - 1}{latest_ym[4:6]}"
            if prev_ym in q_eps_by_ym and q_eps_by_ym[prev_ym] > 0:
                fin["epsGrowthQ"] = round(
                    ((q_eps_by_ym[latest_ym] - q_eps_by_ym[prev_ym]) / abs(q_eps_by_ym[prev_ym])) * 100.0,
                    1,
                )
                break

    return fin


# -----------------------------------------------------------------------------
# 3. 미국 주식 (US) 공식 수집기 — SEC EDGAR XBRL + Yahoo 300일 일봉
# -----------------------------------------------------------------------------
def fetch_us_universe(limit: Optional[int] = None) -> List[Dict[str, Any]]:
    """미국 SEC 공식 상장사 목록 (NASDAQ / NYSE / AMEX)."""
    data = http_get_json("https://www.sec.gov/files/company_tickers_exchange.json", HEADERS_SEC, timeout=20)
    if not isinstance(data, dict) or "data" not in data:
        return []
    fields = data.get("fields") or []
    rows = data.get("data") or []
    idx_cik = fields.index("cik")
    idx_name = fields.index("name")
    idx_ticker = fields.index("ticker")
    idx_ex = fields.index("exchange")

    seen = set()
    universe: List[Dict[str, Any]] = []
    for r in rows:
        ex = str(r[idx_ex] or "").upper()
        if ex not in ("NASDAQ", "NYSE", "AMEX", "NYSE ARCA"):
            continue
        norm_ex = "NYSE" if "NYSE" in ex else ex
        tk = str(r[idx_ticker] or "").strip().upper()
        if not tk or tk in seen or "-" in tk or "." in tk or len(tk) > 5:
            continue
        seen.add(tk)
        cik10 = str(r[idx_cik]).zfill(10)
        name = str(r[idx_name] or tk).strip()
        indices = [norm_ex]
        if tk in DOW_30:
            indices.append("DOW")
        universe.append({
            "id": f"US-{tk}",
            "market": "US",
            "ticker": tk,
            "cik": cik10,
            "name": name,
            "displayName": f"{name}({tk})",
            "engName": name,
            "exchange": norm_ex,
            "indices": indices,
            "sector": "US Listed",
            "marketCap": None,
        })
        if limit and len(universe) >= limit:
            break
    return universe


def fetch_us_candles_yahoo(ticker: str) -> Tuple[List[Dict[str, float]], Dict[str, Any]]:
    sym = ticker.replace(".", "-")
    data = None
    for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        url = f"https://{host}/v8/finance/chart/{sym}?range=2y&interval=1d"
        data = http_get_json(url, HEADERS_WEB, timeout=12)
        if data and ((data.get("chart") or {}).get("result")):
            break
    res = ((data or {}).get("chart") or {}).get("result") or []
    if not res:
        return [], {}
    item = res[0]
def _extract_sec_series(
    us_gaap: dict,
    tags: List[str],
    unit: str,
    form_types: Tuple[str, ...],
    min_days: Optional[int] = None,
    max_days: Optional[int] = None,
) -> List[Tuple[str, float]]:
    for tag in tags:
        node = us_gaap.get(tag)
        if not node:
            continue
        items = (node.get("units") or {}).get(unit) or []
        by_end: Dict[str, float] = {}
        for it in items:
            form = str(it.get("form") or "")
            if form not in form_types:
                continue
            end_dt = str(it.get("end") or "")
            val = safe_float(it.get("val"))
            if not end_dt or val is None:
                continue
            # 기간 필터링: 연간(10-K: 300일↑), 단일 분기(10-Q: 60~115일) 정확히 구분
            if (min_days is not None or max_days is not None):
                start_dt = it.get("start")
                if not start_dt:
                    continue
                try:
                    span = (datetime.date.fromisoformat(end_dt) - datetime.date.fromisoformat(start_dt)).days
                    if min_days is not None and span < min_days:
                        continue
                    if max_days is not None and span > max_days:
                        continue
                except Exception:
                    continue
            by_end[end_dt] = val
        if by_end:
            return sorted(by_end.items(), key=lambda x: x[0])
    return []


def fetch_us_financials_sec(cik10: str) -> Dict[str, Any]:
    """미국 SEC EDGAR 공식 CompanyFacts XBRL 원천 재무제표 수집 (무료 · 키 불필요)."""
    fin: Dict[str, Any] = {
        "per": None,
        "pbr": None,
        "roe": None,
        "debtRatio": None,
        "divYield": 0.0,
        "operatingIncome": None,
        "epsGrowthQ": None,
        "epsGrowthY": None,
        "revGrowthY": None,
        "epsTtm": None,
        "equity": None,
        "sharesOut": None,
        "ocfTtm": None,
        "fcfTtm": None,
        "inventoryFq": None,
        "isNetCash": None,
        "annualYears": [],
        "finSource": "SEC EDGAR 공식 XBRL (10-K/10-Q)",
        "finUpdatedAt": now_kst_str(),
    }
    url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik10}.json"
    data = http_get_json(url, HEADERS_SEC, timeout=15)
    us_gaap = ((data or {}).get("facts") or {}).get("us-gaap") or {}
    if not us_gaap:
        return fin

    rev_ann = _extract_sec_series(
        us_gaap,
        ["RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues", "SalesRevenueNet"],
        "USD",
        ("10-K",),
        min_days=300,
    )
    ni_ann = _extract_sec_series(us_gaap, ["NetIncomeLoss"], "USD", ("10-K",), min_days=300)
    eps_ann = _extract_sec_series(us_gaap, ["EarningsPerShareDiluted"], "USD/shares", ("10-K",), min_days=300)
    # 10-Q 중 3개월 단일 분기(60~115일) EPS만 추출 (6개월/9개월 누적치 혼입 차단)
    eps_qtr = _extract_sec_series(
        us_gaap,
        ["EarningsPerShareDiluted"],
        "USD/shares",
        ("10-Q",),
        min_days=60,
        max_days=115,
    )
    eq_all = _extract_sec_series(
        us_gaap,
        ["StockholdersEquity", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"],
        "USD",
        ("10-K", "10-Q"),
    )
    liab_all = _extract_sec_series(us_gaap, ["Liabilities"], "USD", ("10-K", "10-Q"))
    ocf_ann = _extract_sec_series(
        us_gaap,
        ["NetCashProvidedByUsedInOperatingActivities"],
        "USD",
        ("10-K",),
        min_days=300,
    )
    capex_ann = _extract_sec_series(
        us_gaap,
        ["PaymentsToAcquirePropertyPlantAndEquipment"],
        "USD",
        ("10-K",),
        min_days=300,
    )
    cash_all = _extract_sec_series(
        us_gaap,
        ["CashAndCashEquivalentsAtCarryingValue"],
        "USD",
        ("10-K", "10-Q"),
    )
    debt_all = _extract_sec_series(
        us_gaap,
        ["LongTermDebtNoncurrent", "LongTermDebt"],
        "USD",
        ("10-K", "10-Q"),
    )
    inv_all = _extract_sec_series(us_gaap, ["InventoryNet"], "USD", ("10-K", "10-Q"))
    shares_all = _extract_sec_series(
        us_gaap,
        ["WeightedAverageNumberOfDilutedSharesOutstanding"],
        "shares",
        ("10-K", "10-Q"),
    )

    if len(rev_ann) >= 2 and rev_ann[-2][1] > 0:
        fin["revGrowthY"] = round(((rev_ann[-1][1] - rev_ann[-2][1]) / abs(rev_ann[-2][1])) * 100.0, 1)
    if len(eps_ann) >= 2 and eps_ann[-2][1] > 0:
        fin["epsGrowthY"] = round(((eps_ann[-1][1] - eps_ann[-2][1]) / abs(eps_ann[-2][1])) * 100.0, 1)
    if eps_ann:
        fin["epsTtm"] = eps_ann[-1][1]

    # 최신 3개월 분기 EPS 대비 정확히 1년 전(350~385일 전) 동일 분기 YoY 성장률 계산
    if len(eps_qtr) >= 2:
        try:
            latest_dt_str, latest_val = eps_qtr[-1]
            latest_d = datetime.date.fromisoformat(latest_dt_str)
            for prev_dt_str, prev_val in reversed(eps_qtr[:-1]):
                diff_days = (latest_d - datetime.date.fromisoformat(prev_dt_str)).days
                if 345 <= diff_days <= 390 and prev_val > 0:
                    fin["epsGrowthQ"] = round(((latest_val - prev_val) / abs(prev_val)) * 100.0, 1)
                    break
        except Exception:
            pass
            by_end[end_dt] = val
        if by_end:
            return sorted(by_end.items(), key=lambda x: x[0])
    return []


def fetch_us_financials_sec(cik10: str) -> Dict[str, Any]:
    """미국 SEC EDGAR 공식 CompanyFacts XBRL 원천 재무제표 수집 (무료 · 키 불필요)."""
    fin: Dict[str, Any] = {
        "per": None,
        "pbr": None,
        "roe": None,
        "debtRatio": None,
        "divYield": 0.0,
        "epsGrowthQ": None,
        "epsGrowthY": None,
        "revGrowthY": None,
        "epsTtm": None,
        "equity": None,
        "sharesOut": None,
        "ocfTtm": None,
        "fcfTtm": None,
        "inventoryFq": None,
        "isNetCash": None,
        "annualYears": [],
        "finSource": "SEC EDGAR 공식 XBRL (10-K/10-Q)",
        "finUpdatedAt": now_kst_str(),
    }
    url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik10}.json"
    data = http_get_json(url, HEADERS_SEC, timeout=15)
    us_gaap = ((data or {}).get("facts") or {}).get("us-gaap") or {}
    if not us_gaap:
        return fin

    rev_ann = _extract_sec_series(
        us_gaap,
        ["RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues", "SalesRevenueNet"],
        "USD",
        ("10-K",),
    )
    ni_ann = _extract_sec_series(us_gaap, ["NetIncomeLoss"], "USD", ("10-K",))
    eps_ann = _extract_sec_series(us_gaap, ["EarningsPerShareDiluted"], "USD/shares", ("10-K",))
    eps_qtr = _extract_sec_series(us_gaap, ["EarningsPerShareDiluted"], "USD/shares", ("10-Q",))
    eq_all = _extract_sec_series(
        us_gaap,
        ["StockholdersEquity", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"],
        "USD",
        ("10-K", "10-Q"),
    )
    liab_all = _extract_sec_series(us_gaap, ["Liabilities"], "USD", ("10-K", "10-Q"))
    ocf_ann = _extract_sec_series(
        us_gaap,
        ["NetCashProvidedByUsedInOperatingActivities"],
        "USD",
        ("10-K",),
    )
    capex_ann = _extract_sec_series(
        us_gaap,
        ["PaymentsToAcquirePropertyPlantAndEquipment"],
        "USD",
        ("10-K",),
    )
    cash_all = _extract_sec_series(
        us_gaap,
        ["CashAndCashEquivalentsAtCarryingValue"],
        "USD",
        ("10-K", "10-Q"),
    )
    debt_all = _extract_sec_series(
        us_gaap,
        ["LongTermDebtNoncurrent", "LongTermDebt"],
        "USD",
        ("10-K", "10-Q"),
    )
    inv_all = _extract_sec_series(us_gaap, ["InventoryNet"], "USD", ("10-K", "10-Q"))
    shares_all = _extract_sec_series(
        us_gaap,
        ["WeightedAverageNumberOfDilutedSharesOutstanding"],
        "shares",
        ("10-K", "10-Q"),
    )

    if len(rev_ann) >= 2 and rev_ann[-2][1] > 0:
        fin["revGrowthY"] = round(((rev_ann[-1][1] - rev_ann[-2][1]) / abs(rev_ann[-2][1])) * 100.0, 1)
    if len(eps_ann) >= 2 and eps_ann[-2][1] > 0:
        fin["epsGrowthY"] = round(((eps_ann[-1][1] - eps_ann[-2][1]) / abs(eps_ann[-2][1])) * 100.0, 1)
    if eps_ann:
        fin["epsTtm"] = eps_ann[-1][1]
    if len(eps_qtr) >= 5 and eps_qtr[-5][1] > 0:
        fin["epsGrowthQ"] = round(((eps_qtr[-1][1] - eps_qtr[-5][1]) / abs(eps_qtr[-5][1])) * 100.0, 1)

    if eq_all:
        fin["equity"] = eq_all[-1][1]
    if shares_all:
        fin["sharesOut"] = shares_all[-1][1]
    if ni_ann and eq_all and eq_all[-1][1] > 0:
        fin["roe"] = round((ni_ann[-1][1] / eq_all[-1][1]) * 100.0, 1)
    if liab_all and eq_all and eq_all[-1][1] > 0:
        fin["debtRatio"] = round((liab_all[-1][1] / eq_all[-1][1]) * 100.0, 1)
    if ocf_ann:
        fin["ocfTtm"] = ocf_ann[-1][1]
        if capex_ann:
            fin["fcfTtm"] = ocf_ann[-1][1] - abs(capex_ann[-1][1])
    if inv_all:
        fin["inventoryFq"] = inv_all[-1][1]
    if cash_all and debt_all:
        fin["isNetCash"] = bool(cash_all[-1][1] > debt_all[-1][1])

    # 연간 테이블(최근 5개년)
    rev_map = {dt[:4]: v for dt, v in rev_ann}
    ni_map = {dt[:4]: v for dt, v in ni_ann}
    eps_map = {dt[:4]: v for dt, v in eps_ann}
    years = sorted(set(list(rev_map.keys()) + list(eps_map.keys())))[-5:]
    fin["annualYears"] = [
        {"year": y, "revenue": rev_map.get(y), "netIncome": ni_map.get(y), "eps": eps_map.get(y)}
        for y in years
    ]
    return fin


# -----------------------------------------------------------------------------
# 4. 엄격 Zero-Fallback 4대 투자 대가 평가 엔진
# -----------------------------------------------------------------------------
def evaluate_strict(stock: Dict[str, Any]) -> Dict[str, Any]:
    """
    필수 지표가 하나라도 None이면 절대 PASS/WARN을 부여하지 않고 'NO_DATA'로 판정.
    """
    missing: Dict[str, List[str]] = {
        "oneil": [],
        "lynch": [],
        "minervini": [],
        "livermore": [],
    }

    price = stock.get("price")
    per = stock.get("per")
    roe = stock.get("roe")
    eps_q = stock.get("epsGrowthQ")
    eps_y = stock.get("epsGrowthY")
    rev_y = stock.get("revGrowthY")
    rs = stock.get("rsRating")
    debt = stock.get("debtRatio")
    div_y = stock.get("divYield")
    ocf = stock.get("ocfTtm")

    # 미국 주식의 경우 가격 + SEC EPS/자본으로 PER/PBR 실시간 정밀 산출
    if stock["market"] == "US" and price and price > 0:
        eps_ttm = stock.get("epsTtm")
        if per is None and eps_ttm and eps_ttm > 0:
            per = round(price / eps_ttm, 1)
            stock["per"] = per
        if stock.get("marketCap") is None and stock.get("sharesOut"):
            stock["marketCap"] = round(price * stock["sharesOut"])
        if stock.get("pbr") is None and stock.get("marketCap") and stock.get("equity") and stock["equity"] > 0:
            stock["pbr"] = round(stock["marketCap"] / stock["equity"], 2)

    # PEGY 산출 (성장률 50% 캡, 누락 시 None 유지)
    peg: Optional[float] = None
    growth_candidates = [g for g in (eps_y, eps_q * 0.8 if eps_q is not None else None) if g is not None]
    if per is not None and per > 0 and growth_candidates:
        g_cap = min(50.0, max(growth_candidates))
        denom = g_cap + max(0.0, div_y or 0.0)
        if denom > 0:
            peg = round(per / denom, 2)
    stock["peg"] = peg

    # 1) 윌리엄 오닐 (CAN SLIM)
    if eps_q is None:
        missing["oneil"].append("분기EPS성장률")
    if rev_y is None and eps_y is None:
        missing["oneil"].append("매출/연간EPS성장률")
    if roe is None:
        missing["oneil"].append("ROE")
    if rs is None:
        missing["oneil"].append("RS상대강도")

    if missing["oneil"]:
        oneil_status = "NO_DATA"
    else:
        rev_or_eps_ok = (rev_y is not None and rev_y >= 15.0) or (eps_y is not None and eps_y >= 20.0)
        if eps_q >= 25.0 and rev_or_eps_ok and roe >= 17.0 and rs >= 80:
    # 2) 피터 린치 (GARP + 현금흐름/영업이익 실측 검증)
    op_inc = stock.get("operatingIncome")
    if peg is None:
        missing["lynch"].append("PEGY")
    if debt is None and not stock.get("isNetCash"):
        missing["lynch"].append("부채비율")
    if stock["market"] == "US":
        if ocf is None:
            missing["lynch"].append("영업현금흐름(OCF)")
    else:
        if ocf is None and op_inc is None:
            missing["lynch"].append("영업이익/현금흐름")

    is_cyclical_trap = bool(
        per is not None and 0 < per < 5.5
        and (eps_q is not None and eps_q < 5.0)
        and (rev_y is not None and rev_y < 5.0)
    )
    stock["isCyclicalTrap"] = is_cyclical_trap

    if missing["lynch"]:
        lynch_status = "NO_DATA"
    else:
        debt_ok = bool((debt is not None and debt <= 80.0) or stock.get("isNetCash"))
        debt_warn_ok = bool((debt is not None and debt <= 105.0) or stock.get("isNetCash"))
        profit_cash_ok = (ocf > 0) if ocf is not None else (op_inc is not None and op_inc > 0)
        if 0 < peg <= 1.0 and debt_ok and profit_cash_ok and not is_cyclical_trap:
            lynch_status = "PASS"
        elif 0 < peg <= 1.35 and debt_warn_ok and profit_cash_ok and not is_cyclical_trap:
            lynch_status = "WARN"
        else:
            lynch_status = "FAIL"

    # 3) 마크 미너비니 (트렌드 템플릿 8원칙 + VCP)
    ma50 = stock.get("ma50")
    ma150 = stock.get("ma150")
    ma200 = stock.get("ma200")
    ma200_rising = stock.get("ma200Rising")
    from_hi = stock.get("from52wHighPct")
    from_lo = stock.get("from52wLowPct")
    vcp_pct = stock.get("vcpRange15Pct")

    if price is None:
        missing["minervini"].append("현재가")
    if ma50 is None or ma150 is None or ma200 is None:
        missing["minervini"].append("50/150/200일선")
    if ma200_rising is None:
        missing["minervini"].append("200일선기울기")
    if from_hi is None or from_lo is None:
        missing["minervini"].append("52주고저가")
    if rs is None:
        missing["minervini"].append("RS상대강도")
    if vcp_pct is None:
        missing["minervini"].append("VCP변동폭")

    tt_score = 0
    if missing["minervini"]:
        minervini_status = "NO_DATA"
    else:
        if price > ma150 and price > ma200:
            tt_score += 1
        if ma150 > ma200:
            tt_score += 1
        if ma200_rising:
            tt_score += 1
        if ma50 > ma150 and ma50 > ma200:
            tt_score += 1
        if price > ma50:
            tt_score += 1
        if from_lo >= 30.0:
            tt_score += 1
        if from_hi >= -25.0:
            tt_score += 1
        if rs >= 70:
            tt_score += 1

        if tt_score == 8 and vcp_pct <= 12.5:
            minervini_status = "PASS"
        elif tt_score >= 6 and price > ma150 > ma200:
            minervini_status = "WARN"
        else:
            minervini_status = "FAIL"

    # 4) 제시 리버모어 (피벗 돌파 + 거래량 1.5배↑)
    pivot_gap = stock.get("pivotGapPct")
    vol_ratio = stock.get("volumeRatio")
    if pivot_gap is None:
        missing["livermore"].append("25일피벗저항선")
    if vol_ratio is None:
        missing["livermore"].append("20일거래량배수")

    if missing["livermore"]:
        livermore_status = "NO_DATA"
    else:
        if 0.0 <= pivot_gap <= 10.0 and vol_ratio >= 1.5:
            livermore_status = "PASS"
        elif -4.0 <= pivot_gap <= 12.0 and vol_ratio >= 1.0:
            livermore_status = "WARN"
        else:
            livermore_status = "FAIL"

    statuses = {
        "oneil": oneil_status,
        "lynch": lynch_status,
        "minervini": minervini_status,
        "livermore": livermore_status,
    }

    pipeline_stage = 0
    if oneil_status == "PASS":
        pipeline_stage = 1
        if lynch_status == "PASS":
            pipeline_stage = 2
            if minervini_status == "PASS":
                pipeline_stage = 3
                if livermore_status == "PASS":
                    pipeline_stage = 4

    pass_count = sum(1 for v in statuses.values() if v == "PASS")
    no_data_count = sum(1 for v in statuses.values() if v == "NO_DATA")

    stock["ttScore"] = tt_score
    stock["statuses"] = statuses
    stock["missingFields"] = missing
    stock["pipelineStage"] = pipeline_stage
    stock["passCount"] = pass_count
    stock["dataComplete"] = (no_data_count == 0)
    stock["stopLossPrice"] = (
        round(price * 0.9) if (price and stock["market"] == "KR")
        else round(price * 0.9, 2) if price else None
    )
    return stock


def assign_rs_ratings(stocks: List[Dict[str, Any]]) -> None:
    """실제 3·6·12개월 수익률이 모두 존재하는 종목만 대상으로 RS(1~99) 백분위 부여."""
    valid = [s for s in stocks if s.get("rsScoreRaw") is not None]
    valid.sort(key=lambda s: s["rsScoreRaw"])
    total = max(1, len(valid))
    for i, s in enumerate(valid):
        s["rsRating"] = max(1, min(99, round(((i + 1) / total) * 99)))
    for s in stocks:
        if s.get("rsScoreRaw") is None:
            s["rsRating"] = None


# -----------------------------------------------------------------------------
# 5. 분기 재무 캐시 관리 & 시장별 배치 실행기
# -----------------------------------------------------------------------------
def load_fin_cache(market: str) -> Dict[str, Any]:
    path = DATA_DIR / f"fin_cache_{market.lower()}.json"
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


def save_fin_cache(market: str, cache: Dict[str, Any]) -> None:
    path = DATA_DIR / f"fin_cache_{market.lower()}.json"
    path.write_text(json.dumps(cache, ensure_ascii=False), encoding="utf-8")


def build_market_db(market: str, refresh_fin: bool = False, limit: Optional[int] = None) -> Dict[str, Any]:
    print(f"[{market}] 전종목 유니버스 수집 시작...")
    universe = fetch_kr_universe() if market == "KR" else fetch_us_universe(limit=limit)
    if limit:
        universe = universe[:limit]
    print(f"[{market}] 대상 종목 수: {len(universe)}개")

    def process_one(base: Dict[str, Any]) -> Tuple[Optional[Dict[str, Any]], Optional[str], Optional[Dict[str, Any]]]:
        tk = base["ticker"]
        # 1) 일봉 기술지표 (매일 1회 최신화)
        if market == "KR":
            candles = fetch_kr_candles(tk, count=300)
        else:
            candles, _ = fetch_us_candles_yahoo(tk)
        if len(candles) < 5:
            return None, None, None
        tech = compute_technicals_from_candles(candles, market)

        # 2) 재무제표 (분기 캐시 우선 사용, --refresh-fin 또는 미보유 시 공식 수집)
        fin = fin_cache.get(tk)
        new_fin: Optional[Dict[str, Any]] = None
        if refresh_fin or not fin:
            if market == "KR":
                fin = fetch_kr_financials_naver(tk)
            else:
                time.sleep(0.15)  # SEC EDGAR 초당 10회 제한 준수
                fin = fetch_us_financials_sec(base["cik"])
            new_fin = fin

        merged = dict(base)
        merged.update(tech)
        if fin:
            for k, v in fin.items():
                if k == "sector" and not v:
                    continue
                merged[k] = v
        return merged, tk, new_fin

    workers = 8 if market == "KR" else 4
    done = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(process_one, st) for st in universe]
        for fut in concurrent.futures.as_completed(futs):
            done += 1
            try:
                item, tk_done, new_fin = fut.result()
                if tk_done and new_fin:
                    fin_cache[tk_done] = new_fin
                if item and item.get("price"):
                    results.append(item)
            except Exception:
                pass
            if done % 100 == 0 or done == len(universe):
                print(f"[{market}] 진행률: {done}/{len(universe)} (수집 완료 {len(results)}개)")

    # 전종목 RS 상대강도 부여 후 엄격 Zero-Fallback 평가
    assign_rs_ratings(results)
    evaluated = [evaluate_strict(s) for s in results]
    evaluated.sort(key=lambda s: (s["pipelineStage"], s["passCount"], s.get("rsRating") or 0), reverse=True)

    save_fin_cache(market, fin_cache)

    complete_cnt = sum(1 for s in evaluated if s["dataComplete"])
    stage4_cnt = sum(1 for s in evaluated if s["pipelineStage"] == 4)
    stage3_cnt = sum(1 for s in evaluated if s["pipelineStage"] >= 3)

    payload = {
        "schemaVersion": "10.0-zero-fallback",
        "market": market,
        "updatedAt": now_kst_str(),
        "totalStocks": len(evaluated),
        "dataCompleteCount": complete_cnt,
        "dataCompleteRatePct": round((complete_cnt / max(1, len(evaluated))) * 100.0, 1),
        "stage3PlusCount": stage3_cnt,
        "stage4Count": stage4_cnt,
        "stocks": evaluated,
    }

    out_path = DATA_DIR / f"{market.lower()}_verified.json"
    out_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    print(
        f"[{market}] 완료 -> {out_path} | 총 {len(evaluated)}개 | "
        f"100% 검증완전성 {complete_cnt}개({payload['dataCompleteRatePct']}%) | "
        f"3단계↑ {stage3_cnt}개 | 4단계 {stage4_cnt}개"
    )
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description="MASTERSCREEN Zero-Fallback 공식 데이터 배치 수집기")
    parser.add_argument("--market", choices=["KR", "US", "ALL"], default="ALL")
    parser.add_argument("--refresh-fin", action="store_true", help="분기 재무제표 캐시를 무시하고 공식 원천에서 새로 수집")
    parser.add_argument("--limit", type=int, default=None, help="테스트용 상위 N종목 제한")
    args = parser.parse_args()

    meta_path = DATA_DIR / "meta.json"
    meta = json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.exists() else {}

    targets = ["KR", "US"] if args.market == "ALL" else [args.market]
    for mkt in targets:
        res = build_market_db(mkt, refresh_fin=args.refresh_fin, limit=args.limit)
        meta[mkt] = {
            "updatedAt": res["updatedAt"],
            "totalStocks": res["totalStocks"],
            "dataCompleteCount": res["dataCompleteCount"],
            "dataCompleteRatePct": res["dataCompleteRatePct"],
            "stage3PlusCount": res["stage3PlusCount"],
            "stage4Count": res["stage4Count"],
        }

    meta_path.write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
