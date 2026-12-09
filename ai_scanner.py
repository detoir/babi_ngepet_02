"""
================================================================================
MODULE: ai_scanner.py
ROLE  : Discovery Engine (Pending Capping, Whale Fast Trades & Speed Watchlist)
================================================================================
"""

import os
import sys
import io
import json
import time
import sqlite3
import datetime
import html
import asyncio
import re
import aiohttp
import xml.etree.ElementTree as ET
from email.utils import parsedate_to_datetime
from openai import OpenAI
from telegram import Update, BotCommand
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    ContextTypes,
)
from config_db import (
    BOT_NAME,
    SCAN_INTERVAL_SECONDS,
    MIN_RRR,
    CONFIDENCE_THRESHOLD,
    MAX_24H_LOSS_THRESHOLD,
    MAX_CONCURRENT_POSITIONS,
    MAX_DAILY_TRADES,
    MAX_CORRELATED_POSITIONS_PER_SIDE,
    MAX_CORRELATED_SCALPS_PER_SIDE,
    MAX_SCALP_ATR_1H_PCT,
    MAX_SWING_ATR_1H_PCT,
    SCAN_UNIVERSE_SIZE,
    ALLOW_TRADFI_PERPS,
    DEFAULT_LEVERAGE,
    SCALP_LEVERAGE,
    POSITION_SIZE_MULTIPLIER,
    SCALP_ENTRY_TYPE,
    TRADE_ENTRY_TYPE,
    TRADING_MODE,
    DEEPSEEK_API_KEY,
    TELEGRAM_BOT_TOKEN,
    TELEGRAM_CHAT_ID,
    ACCOUNT_BALANCE_SIMULATED,
    WHALE_MIN_PROBABILITY,
    SCALP_MIN_PROBABILITY,
    ENABLE_WHALE_SIGNALS,
    is_weekend_regime,
    generate_monthly_performance_report,
    export_monthly_report_csv,
    get_exchange_instance,
    get_public_exchange_instance,
    get_outbound_ip_sync,
    get_db_connection,
    log_event,
    is_scanning_enabled,
    check_rolling_24h_drawdown,
    count_active_and_daily_trades,
    count_active_positions_by_direction,
    fetch_current_account_capital,
    bridge_symbol_formats,
    get_contextual_trade_lessons,
    get_cooldown_symbols,
    upsert_watched_signal,
    remove_watched_signal_by_symbol,
    clear_all_watched_signals,
    get_active_watched_signals,
    get_active_strategy_rules,
    log_ai_interaction,
    get_recent_system_logs,
    prune_old_logs,
    place_binance_market_entry,
    place_binance_entry_limit,
    place_binance_stop_loss,
    place_binance_take_profit,
    place_binance_tp_sl_brackets,
    split_tp_quantities as _config_split_tp_quantities,
    fetch_live_binance_position,
    cancel_binance_order,
    emergency_binance_market_close,
    get_symbol_min_qty,
    safe_amount_to_precision,
    format_order_quantity,
    parse_database_timestamp,
    utc_now,
)

exchange = get_exchange_instance()
public_exchange = get_public_exchange_instance()

try:
    from config_db import get_symbol_min_notional
except ImportError:
    def get_symbol_min_notional(symbol: str) -> float:
        bridge = bridge_symbol_formats(symbol)
        target_sym = bridge["ccxt"]
        try:
            market = public_exchange.market(target_sym)
            min_cost = float(market.get("limits", {}).get("cost", {}).get("min") or 5.0)
            return max(min_cost, 5.0)
        except Exception:
            return 5.0

try:
    from config_db import trigger_circuit_breaker
except ImportError:
    def trigger_circuit_breaker(hours=4):
        cb_until = time.time() + (hours * 3600)
        with get_db_connection() as conn:
            conn.execute("INSERT OR REPLACE INTO bot_state (key, value) VALUES ('circuit_breaker_until', ?)", (str(cb_until),))
        log_event("WARN", "CIRCUIT_BREAKER", f"Drawdown floor hit ({MAX_24H_LOSS_THRESHOLD}%). Paused for {hours} hours.")

def split_tp_quantities(symbol: str, total_qty: float, ref_price: float = 0.0) -> tuple:
    try:
        return _config_split_tp_quantities(symbol, total_qty, ref_price=ref_price)
    except TypeError:
        return _config_split_tp_quantities(symbol, total_qty)

ROUND_TRIP_FEE_PCT = 0.10
ai_client = OpenAI(api_key=DEEPSEEK_API_KEY, base_url="https://api.deepseek.com") if DEEPSEEK_API_KEY else None

def get_ai_client():
    global ai_client
    if ai_client is not None:
        return ai_client
    key = re.sub(r"\s+", "", os.getenv("DEEPSEEK_API_KEY", "") or DEEPSEEK_API_KEY)
    if not key:
        return None
    ai_client = OpenAI(api_key=key, base_url="https://api.deepseek.com")
    return ai_client

def extract_clean_json(raw_text: str) -> dict:
    if not raw_text:
        return {}
    cleaned = re.sub(r"^```json\s*", "", raw_text.strip(), flags=re.MULTILINE)
    cleaned = re.sub(r"```$", "", cleaned.strip(), flags=re.MULTILINE)
    
    match = re.search(r"(\{.*\})", cleaned, re.DOTALL)
    if match:
        cleaned = match.group(1)
    
    try:
        return json.loads(cleaned)
    except Exception:
        try:
            sanitized = re.sub(r"[\x00-\x1f\x7f-\x9f]", "", cleaned)
            return json.loads(sanitized)
        except Exception:
            return {}

def fetch_real_perp_market_price(symbol: str) -> float:
    try:
        bridge = bridge_symbol_formats(symbol)
        ticker = public_exchange.fetch_ticker(bridge["ccxt"])
        last_price = ticker.get("last") or ticker.get("close")
        if last_price:
            return float(last_price)
        mark_price = ticker.get("info", {}).get("markPrice")
        return float(mark_price) if mark_price else 0.0
    except Exception as e:
        log_event("WARN", "SCANNER_PRICE", f"Price ticker fetch error on {symbol}: {e}")
        return 0.0

def fetch_candles(symbol: str, timeframe="1h", limit=100):
    try:
        bridge = bridge_symbol_formats(symbol)
        ohlcv = public_exchange.fetch_ohlcv(bridge["ccxt"], timeframe=timeframe, limit=limit)
        if not ohlcv or len(ohlcv) < 20:
            return []
        return [{"open": c[1], "high": c[2], "low": c[3], "close": c[4], "vol": c[5]} for c in ohlcv[:-1]]
    except Exception:
        return []

def calculate_rsi(prices: list, period=14) -> float:
    if len(prices) < period + 1:
        return 50.0
    gains, losses = [], []
    for i in range(1, len(prices)):
        change = prices[i] - prices[i - 1]
        if change >= 0:
            gains.append(change)
            losses.append(0.0)
        else:
            gains.append(0.0)
            losses.append(abs(change))
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for i in range(period, len(gains)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return round(100.0 - (100.0 / (1.0 + rs)), 1)

def calculate_atr(candles: list, period=14) -> float:
    if len(candles) < period + 1:
        return 0.0
    tr_list = []
    for i in range(1, len(candles)):
        h = candles[i]["high"]
        l = candles[i]["low"]
        cp = candles[i-1]["close"]
        tr_list.append(max(h - l, abs(h - cp), abs(l - cp)))
    return sum(tr_list[-period:]) / float(period)

def calculate_ema(prices: list, period: int) -> float:
    if len(prices) < period:
        return prices[-1] if prices else 0.0
    k = 2.0 / (period + 1)
    ema = sum(prices[:period]) / period
    for price in prices[period:]:
        ema = (price * k) + (ema * (1 - k))
    return ema

def calculate_adx_regime(candles: list, period=14) -> dict:
    if len(candles) < period * 2 + 2:
        return {"regime": "INSUFFICIENT_DATA", "adx": 0.0, "plus_di": 0.0, "minus_di": 0.0}

    plus_dm, minus_dm, tr_list = [], [], []
    for i in range(1, len(candles)):
        h_diff = candles[i]["high"] - candles[i - 1]["high"]
        l_diff = candles[i - 1]["low"] - candles[i]["low"]
        plus_dm.append(h_diff if (h_diff > l_diff and h_diff > 0) else 0.0)
        minus_dm.append(l_diff if (l_diff > h_diff and l_diff > 0) else 0.0)
        tr = max(
            candles[i]["high"] - candles[i]["low"],
            abs(candles[i]["high"] - candles[i - 1]["close"]),
            abs(candles[i]["low"] - candles[i - 1]["close"]),
        )
        tr_list.append(tr)

    def _wilder_smooth(values: list, p: int) -> list:
        smoothed = [sum(values[:p])]
        for v in values[p:]:
            smoothed.append(smoothed[-1] - (smoothed[-1] / p) + v)
        return smoothed

    tr_s = _wilder_smooth(tr_list, period)
    pdm_s = _wilder_smooth(plus_dm, period)
    mdm_s = _wilder_smooth(minus_dm, period)

    dx_list = []
    plus_di, minus_di = 0.0, 0.0
    for i in range(len(tr_s)):
        if tr_s[i] <= 0:
            continue
        pdi = (pdm_s[i] / tr_s[i]) * 100.0
        mdi = (mdm_s[i] / tr_s[i]) * 100.0
        plus_di, minus_di = pdi, mdi
        denom = pdi + mdi
        dx_list.append((abs(pdi - mdi) / denom * 100.0) if denom > 0 else 0.0)

    if len(dx_list) < period:
        adx_val = sum(dx_list) / len(dx_list) if dx_list else 0.0
    else:
        adx_val = sum(dx_list[:period]) / period
        for dx in dx_list[period:]:
            adx_val = ((adx_val * (period - 1)) + dx) / period

    return {
        "regime": "TRENDING" if adx_val >= 25.0 else "RANGING",
        "adx": round(adx_val, 1),
        "plus_di": round(plus_di, 1),
        "minus_di": round(minus_di, 1),
    }

def calculate_deterministic_trade_levels(price: float, atr_1h: float, direction: str, ema21_1h: float, strat_mode: str = "TREND_MOMENTUM", change_24h: float = 0.0, is_scalp: bool = False):
    is_weekend = is_weekend_regime()
    is_sweep = (strat_mode == "SWEEP_REVERSION" or is_weekend)

    if is_scalp or strat_mode == "SCALP":
        # High-Frequency Small-Win Scalp Sniper (Walk-Forward Calibrated on Live Binance 15m Data):
        # 0.75% min - 1.20% max ATR stop (pairs pre-filtered to atr_1h_pct <= 1.60%)
        raw_risk = atr_1h * 0.78
        risk_dist = max(raw_risk, price * 0.0075)
        risk_dist = min(risk_dist, price * 0.0120)

        # Empirically Proven Profit Targets (61.1%-61.5% WR, PF 1.64-1.65 on live Binance 15m data):
        # 70% fast bank at +1.05R (or 100% on small accounts), 30% quick runner at +1.80R
        tp1_mult = 1.05
        tp2_mult = 1.80
        tp3_mult = 1.80

        # Maker Pullback LIMIT entry (default): catches 15m retrace at 0.02% maker fee instead of chasing candle tops
        if SCALP_ENTRY_TYPE == "MARKET":
            entry = round(price, 6)
        elif direction == "LONG":
            pullback_dist = max(price * 0.0020, min(price * 0.0038, atr_1h * 0.24))
            entry = round(price - pullback_dist, 6)
        else:
            bounce_dist = max(price * 0.0020, min(price * 0.0038, atr_1h * 0.24))
            entry = round(price + bounce_dist, 6)

        if direction == "LONG":
            sl = round(entry - risk_dist, 6)
            t1 = round(entry + (tp1_mult * risk_dist), 6)
            t2 = round(entry + (tp2_mult * risk_dist), 6)
            t3 = t2
        else:
            sl = round(entry + risk_dist, 6)
            t1 = round(entry - (tp1_mult * risk_dist), 6)
            t2 = round(entry - (tp2_mult * risk_dist), 6)
            t3 = t2

        return {
            "entry": entry,
            "sl": sl,
            "t1": t1,
            "t2": t2,
            "t3": t3,
            "tp1_mult": tp1_mult,
            "tp2_mult": tp2_mult,
            "tp3_mult": tp3_mult,
            "risk_dist": risk_dist,
            "risk_pct": round((risk_dist / entry) * 100.0, 2) if entry > 0 else 0.90
        }

    # Dynamic risk distance for Fast/Swing trades: 1.00% - 1.50% (pairs pre-filtered to atr_1h_pct <= 2.00%)
    raw_risk = atr_1h * 0.95
    risk_dist = max(raw_risk, price * 0.0100)
    risk_dist = min(risk_dist, price * 0.0150)

    # Fast 2-Leg Bank: 70% at TP1 (+1.05R) (or 100% on small accounts), 30% quick runner at TP2 (+1.85R)
    if is_sweep:
        tp1_mult = 1.00
        tp2_mult = 1.75
        tp3_mult = 1.75
    else:
        tp1_mult = 1.05
        tp2_mult = 1.85
        tp3_mult = 1.85

    if TRADE_ENTRY_TYPE == "MARKET":
        entry = round(price, 6)
    elif not is_sweep:
        pullback_dist = max(price * 0.0025, min(price * 0.0050, atr_1h * 0.25))
        if direction == "SHORT":
            entry = round(price + pullback_dist, 6)
        else:
            entry = round(price - pullback_dist, 6)
    else:  # SWEEP_REVERSION / WEEKEND
        if direction == "LONG":
            entry = round(price * 0.9965, 6)
        else:
            entry = round(price * 1.0035, 6)

    if direction == "LONG":
        sl = round(entry - risk_dist, 6)
        t1 = round(entry + (tp1_mult * risk_dist), 6)
        t2 = round(entry + (tp2_mult * risk_dist), 6)
        t3 = t2
    else:
        sl = round(entry + risk_dist, 6)
        t1 = round(entry - (tp1_mult * risk_dist), 6)
        t2 = round(entry - (tp2_mult * risk_dist), 6)
        t3 = t2

    return {
        "entry": entry,
        "sl": sl,
        "t1": t1,
        "t2": t2,
        "t3": t3,
        "tp1_mult": tp1_mult,
        "tp2_mult": tp2_mult,
        "tp3_mult": tp3_mult,
        "risk_dist": risk_dist,
        "risk_pct": round((risk_dist / entry) * 100.0, 2) if entry > 0 else 1.20
    }

TRADFI_PERP_BASES = {
    "NVDA", "TSLA", "AAPL", "MSFT", "META", "AMZN", "GOOGL", "AMD", "INTC", "MU",
    "SNDK", "SPCX", "SKHY", "SKHYNIX", "SOXL", "SOXS", "COIN", "MSTR", "PLTR", "HOOD",
    "SPY", "QQQ", "TQQQ", "EWY", "EWJ", "NBIS", "BZ", "GIGADEV", "DRAM", "ANT",
    "XAU", "XAG", "XPT", "XPD", "CL", "WTI", "BRENT", "NG", "NATGAS", "COPPER",
    "EUR", "GBP", "JPY"
}

def is_tradfi_symbol(symbol: str) -> bool:
    """Detect Binance TradFi/Equity/ETF/Commodity/Index perpetuals via live exchangeInfo metadata + fallback list."""
    try:
        markets = getattr(public_exchange, "markets", None) or {}
        m = markets.get(symbol)
        if not m:
            ccxt_sym = bridge_symbol_formats(symbol).get("ccxt", "")
            m = markets.get(ccxt_sym)
        if isinstance(m, dict):
            info = m.get("info") or {}
            ut = str(info.get("underlyingType") or "").upper()
            ust = " ".join(str(x).upper() for x in (info.get("underlyingSubType") or []))
            if ut and ut != "COIN":
                return True
            if any(k in ust for k in ("TRADFI", "STOCK", "EQUITY", "COMMODITY", "INDEX", "ETF", "FOREX")):
                return True
    except Exception:
        pass
    base = bridge_symbol_formats(symbol).get("base", "").upper()
    return base in TRADFI_PERP_BASES

def calculate_objective_quant_score(
    direction: str, rsi_1h: float, rsi_4h: float, btc_regime: str, vol_m: float,
    funding_rate: float, change_24h: float, btc_24h_pct: float, book_ratio: float = 1.0,
    is_tradfi: bool = False, strat_mode: str = "TREND_MOMENTUM", is_scalp: bool = False,
    cand_telemetry: dict = None
) -> float:
    tel = cand_telemetry or {}
    cvd_bias = str(tel.get("cvd_bias", "UNAVAILABLE")).upper()
    rel_vol = float(tel.get("rel_vol", 0.0) or 0.0)
    chg_5m = float(tel.get("chg_5m_pct", 0.0) or 0.0)
    chg_15m = float(tel.get("chg_15m_pct", 0.0) or 0.0)
    spread_pct = float(tel.get("spread_pct", 0.0) or 0.0)
    atr_1h_pct = float(tel.get("atr_1h_pct", 0.0) or 0.0)
    whale_ls = float(tel.get("whale_ls_ratio", 1.0) or 1.0)
    curr_p = float(tel.get("p", 0.0) or 0.0)
    vwap_val = float(tel.get("vwap", 0.0) or 0.0)
    ema9_val = float(tel.get("ema9", 0.0) or 0.0)
    failed_bd = bool(tel.get("failed_breakdown", False))
    failed_bo = bool(tel.get("failed_breakout", False))
    fast_bull = bool(tel.get("fast_bull_rev", False))
    fast_bear = bool(tel.get("fast_bear_rev", False))
    comp_sig = str(tel.get("completed_candle_sig", "NEUTRAL")).upper()

    # Reject wide spread, dead volatility, or extreme ATR-vs-SL mismatch across all modes
    if spread_pct > (0.10 if is_scalp else 0.15):
        return 0.10
    if atr_1h_pct <= 0.0:
        return 0.10
    max_allowed_atr = MAX_SCALP_ATR_1H_PCT if (is_scalp or strat_mode == "SCALP") else MAX_SWING_ATR_1H_PCT
    min_allowed_atr = 0.45 if (is_scalp or strat_mode == "SCALP") else 0.40
    if atr_1h_pct < min_allowed_atr or atr_1h_pct > max_allowed_atr:
        return 0.10

    # 1. DEDICATED 5m/15m HIGH-FREQUENCY SMALL-WIN SCALP SCORER (BTC Trend + Relative Strength + Anti-Bottom Calibrated)
    if is_scalp or strat_mode == "SCALP":
        ema20_val = float(tel.get("ema20", 0.0) or 0.0)
        ema50_val = float(tel.get("ema50", 0.0) or 0.0)
        rs_vs_btc = change_24h - btc_24h_pct
        if rel_vol < 0.65 or atr_1h_pct < 0.45 or atr_1h_pct > MAX_SCALP_ATR_1H_PCT:
            return 0.10
        if direction == "LONG":
            if (not is_tradfi and btc_24h_pct < -1.5) or rsi_1h > 61.0 or rsi_1h < 42.0 or whale_ls > 2.6:
                return 0.10
            if not is_tradfi and btc_24h_pct >= 6.5 and (rsi_1h > 58.0 or chg_15m > 0.65):
                return 0.10
            if (not is_tradfi) and rs_vs_btc < -0.50 and not (fast_bull or failed_bd):
                return 0.10
            if change_24h >= 12.0 or chg_15m > 0.75 or cvd_bias in ("NEGATIVE", "UNAVAILABLE") or book_ratio < 0.70:
                return 0.10
            # Require healthy 15m trend alignment (EMA9 >= EMA20 or reclaiming above VWAP/EMA20)
            ema_stack_bull = (ema9_val > 0 and ema20_val > 0 and ema50_val > 0 and ema9_val > ema20_val > ema50_val)
            if ema20_val > 0 and curr_p < ema20_val * 0.996 and not (fast_bull or failed_bd):
                return 0.10
            score = 0.58
            if ema_stack_bull: score += 0.10
            if cvd_bias == "POSITIVE": score += 0.09
            if rs_vs_btc >= 0.50: score += 0.06
            elif rs_vs_btc >= 0.0: score += 0.03
            if vwap_val > 0 and curr_p >= vwap_val: score += 0.05
            if ema9_val > 0 and curr_p >= ema9_val: score += 0.04
            if fast_bull or failed_bd: score += 0.05
            if rel_vol >= 1.15: score += 0.04
            if book_ratio >= 1.15: score += 0.04
            elif book_ratio < 0.85: score -= 0.04
            if 0.05 <= chg_15m <= 0.60: score += 0.04
            if funding_rate <= 0.015: score += 0.03
            if vol_m >= 150.0: score += 0.05
            elif vol_m >= 50.0: score += 0.03
            elif vol_m < 25.0: score -= 0.05
        else:
            # Anti-Bottom SHORT guard: raise RSI floor to 42.0 (blocks shorting oversold 35-41 bottoms before bounces!)
            if (not is_tradfi and btc_24h_pct > 1.5) or rsi_1h < 42.0 or rsi_1h > 58.0 or whale_ls >= 2.5:
                return 0.10
            if not is_tradfi and btc_24h_pct < -10.0 and rsi_1h < 44.0:
                return 0.10
            if (not is_tradfi) and rs_vs_btc > 0.50 and not (fast_bear or failed_bo):
                return 0.10
            if change_24h <= -10.0 or chg_15m < -0.75 or cvd_bias in ("POSITIVE", "UNAVAILABLE") or book_ratio > 1.50:
                return 0.10
            ema_stack_bear = (ema9_val > 0 and ema20_val > 0 and ema50_val > 0 and ema9_val < ema20_val < ema50_val)
            if ema20_val > 0 and curr_p > ema20_val * 1.004 and not (fast_bear or failed_bo):
                return 0.10
            score = 0.58
            if ema_stack_bear: score += 0.10
            if cvd_bias == "NEGATIVE": score += 0.09
            if rs_vs_btc <= -0.50: score += 0.06
            elif rs_vs_btc <= 0.0: score += 0.03
            if vwap_val > 0 and curr_p <= vwap_val: score += 0.05
            if ema9_val > 0 and curr_p <= ema9_val: score += 0.04
            if fast_bear or failed_bo: score += 0.05
            if rel_vol >= 1.15: score += 0.04
            if book_ratio <= 0.88: score += 0.04
            elif book_ratio > 1.18: score -= 0.04
            if -0.60 <= chg_15m <= -0.05: score += 0.04
            if funding_rate >= -0.015: score += 0.03
            if vol_m >= 150.0: score += 0.05
            elif vol_m >= 50.0: score += 0.03
            elif vol_m < 25.0: score -= 0.05
        return round(max(0.10, min(0.95, score)), 2)

    # 2. SWEEP REVERSION / WEEKEND MEAN-REVERSION SCORER (Strictly synchronized with Alignment Gate)
    if strat_mode == "SWEEP_REVERSION":
        if direction == "LONG":
            if (not is_tradfi and btc_24h_pct < -3.0) or rsi_1h < 36.0 or rsi_1h > 52.0 or cvd_bias != "POSITIVE" or book_ratio < 0.70 or funding_rate >= 0.030 or whale_ls > 2.6:
                return 0.10
            if not (failed_bd or fast_bull or "BULLISH_REJECTION" in comp_sig):
                return 0.10
            score = 0.64
            if failed_bd or fast_bull: score += 0.10
            if "BULLISH_REJECTION" in comp_sig: score += 0.06
            if 38.0 <= rsi_1h <= 50.0: score += 0.08
            if funding_rate <= 0.005: score += 0.05
            if book_ratio >= 1.10: score += 0.06
            elif book_ratio < 0.90: score -= 0.05
            if cvd_bias == "POSITIVE": score += 0.05
        else:
            if (not is_tradfi and btc_24h_pct > 3.5) or rsi_1h < 48.0 or rsi_1h > 66.0 or cvd_bias != "NEGATIVE" or book_ratio > 1.45 or funding_rate <= -0.030 or whale_ls >= 2.5:
                return 0.10
            if not (failed_bo or fast_bear or "BEARISH_REJECTION" in comp_sig):
                return 0.10
            score = 0.64
            if failed_bo or fast_bear: score += 0.10
            if "BEARISH_REJECTION" in comp_sig: score += 0.06
            if 50.0 <= rsi_1h <= 64.0: score += 0.08
            if funding_rate >= 0.005: score += 0.05
            if book_ratio <= 0.90: score += 0.06
            elif book_ratio > 1.12: score -= 0.05
            if cvd_bias == "NEGATIVE": score += 0.05
        if vol_m >= 25.0: score += 0.04
        return round(max(0.10, min(0.95, score)), 2)

    # 3. TREND MOMENTUM SWING SCORER (Tightened RSI top/bottom & post-crash short protection)
    if direction == "LONG":
        if not is_tradfi and btc_24h_pct < -1.5:
            return 0.10
        if rsi_1h > 60.0 or rsi_1h < 45.0 or cvd_bias in ("NEGATIVE", "UNAVAILABLE") or whale_ls > 2.6:
            return 0.10
        if not is_tradfi and btc_24h_pct >= 6.5 and rsi_1h > 57.0:
            return 0.10
        if change_24h >= 11.0 or funding_rate >= 0.025 or book_ratio < 0.65:
            return 0.10
    else:  # SHORT
        if not is_tradfi and (btc_24h_pct > 2.0 or btc_24h_pct < -8.0):
            return 0.10
        if rsi_1h < 40.0 or rsi_1h > 58.0 or cvd_bias in ("POSITIVE", "UNAVAILABLE") or whale_ls >= 2.5:
            return 0.10
        if change_24h <= -9.5 or funding_rate <= -0.030 or book_ratio > 1.55:
            return 0.10

    score = 0.63

    if direction == "LONG":
        if is_tradfi or btc_24h_pct >= 0.2: score += 0.07
        if (0.2 <= change_24h <= 7.5) if is_tradfi else (0.2 <= (change_24h - btc_24h_pct) <= 7.5): score += 0.09
        if 46.0 <= rsi_1h <= 58.0: score += 0.09
        if 44.0 <= rsi_4h <= 62.0: score += 0.07
        if funding_rate <= 0.012: score += 0.05
        if book_ratio >= 1.12: score += 0.07
        elif book_ratio < 0.88: score -= 0.06
        if cvd_bias == "POSITIVE": score += 0.05
    else:  # SHORT
        if is_tradfi or btc_24h_pct <= -0.3: score += 0.08
        if (-7.5 <= change_24h <= -0.3) if is_tradfi else (-7.5 <= (change_24h - btc_24h_pct) <= -0.3): score += 0.09
        if 42.0 <= rsi_1h <= 56.0: score += 0.10
        if 40.0 <= rsi_4h <= 58.0: score += 0.07
        if -0.025 <= funding_rate <= 0.015: score += 0.05
        if book_ratio <= 0.88: score += 0.07
        elif book_ratio > 1.12: score -= 0.06
        if cvd_bias == "NEGATIVE": score += 0.05

    if vol_m >= 35.0: score += 0.05
    elif vol_m >= 10.0: score += 0.03

    score = min(0.92, score)

    if direction == "LONG":
        if rsi_1h > 59.0: score -= 0.10
        if change_24h >= 8.5: score -= 0.14
    else:
        if rsi_1h < 41.5: score -= 0.12
        if change_24h <= -8.0: score -= 0.14

    return round(max(0.10, min(0.95, score)), 2)

def calculate_dynamic_position_size(quant_score: float, risk_pct: float, balance=None, is_scalp: bool = False) -> float:
    bal = float(balance) if balance is not None else float(ACCOUNT_BALANCE_SIMULATED)
    if bal <= 0:
        return 0.0
    lev = SCALP_LEVERAGE if is_scalp else DEFAULT_LEVERAGE

    # Strict Capital-Preservation Sizing: Max 25% margin per slot (15% when daily profit lock >= +3.0%)
    # At 5x lev on $18 -> max notional ~$22.50, SL 1.0% risks only ~$0.22 (~1.2% of account). Zero wipeout risk!
    rolling_24h_pnl = check_rolling_24h_drawdown()
    slot_margin_fraction = 0.15 if rolling_24h_pnl >= 3.0 else 0.25

    max_slot_notional = bal * slot_margin_fraction * lev
    # Cap per-trade equity risk at ~1.0%-1.8% so 3 consecutive losses can never cause a big account drawdown
    risk_alloc = (0.008 if quant_score < 0.78 else (0.011 if quant_score < 0.85 else 0.014)) * min(POSITION_SIZE_MULTIPLIER, 1.5)
    risk_dollars = bal * risk_alloc
    pos_size = (risk_dollars / (risk_pct / 100.0)) if risk_pct > 0 else max_slot_notional
    sized = round(min(pos_size, max_slot_notional), 2)
    return sized if sized >= 5.5 else round(min(max_slot_notional, 6.5), 2)

def compute_realtime_candle_telemetry(klines_15m: list, klines_5m: list, book_ratio: float = 1.0) -> dict:
    """Deterministic real-time price, candle momentum, VWAP, EMA, CVD, and failed breakout/breakdown analysis."""
    default_out = {
        "vwap": 0.0, "ema9": 0.0, "ema20": 0.0, "ema50": 0.0,
        "chg_5m_pct": 0.0, "chg_15m_pct": 0.0, "chg_1h_pct": 0.0,
        "rel_vol": 1.0, "body_pct": 50.0, "u_wick_pct": 25.0, "l_wick_pct": 25.0,
        "swing_hi": 0.0, "swing_lo": 0.0, "cvd_bias": "NEUTRAL",
        "completed_candle_sig": "NEUTRAL", "live_candle_sig": "INCOMPLETE_NEUTRAL",
        "failed_breakdown": False, "failed_breakout": False,
        "fast_bull_rev": False, "fast_bear_rev": False
    }
    if not klines_15m or len(klines_15m) < 10:
        return default_out

    try:
        parsed_15m = []
        has_taker_delta = True
        for k in klines_15m:
            o, h, l, c, v = float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[5])
            if len(k) > 9:
                taker_buy = float(k[9])
                taker_sell = max(0.0, v - taker_buy)
                delta_val = taker_buy - taker_sell
            else:
                has_taker_delta = False
                delta_val = 0.0
            parsed_15m.append({"o": o, "h": h, "l": l, "c": c, "v": v, "delta": delta_val})

        completed = parsed_15m[:-1]
        live = parsed_15m[-1]
        c_last = completed[-1]
        curr_p = live["c"]

        closes = [x["c"] for x in completed]
        ema9 = round(calculate_ema(closes, 9), 6)
        ema20 = round(calculate_ema(closes, 20), 6)
        ema50 = round(calculate_ema(closes, min(len(closes), 50)), 6)

        tot_vol = sum(x["v"] for x in completed[-20:])
        vwap = round(sum(((x["h"] + x["l"] + x["c"]) / 3.0) * x["v"] for x in completed[-20:]) / tot_vol, 6) if tot_vol > 0 else curr_p

        vol_avg = (tot_vol / min(len(completed), 20)) if tot_vol > 0 else 1.0
        rel_vol = round(c_last["v"] / vol_avg, 2) if vol_avg > 0 else 1.0

        prior_window = completed[-15:-1] if len(completed) > 3 else completed
        swing_hi = round(max(x["h"] for x in prior_window), 6)
        swing_lo = round(min(x["l"] for x in prior_window), 6)

        chg_15m_pct = round(((c_last["c"] - c_last["o"]) / c_last["o"]) * 100.0, 2) if c_last["o"] > 0 else 0.0
        live_15m_pct = round(((curr_p - live["o"]) / live["o"]) * 100.0, 2) if live["o"] > 0 else 0.0
        ref_1h = completed[-4]["c"] if len(completed) >= 4 else completed[0]["o"]
        chg_1h_pct = round(((curr_p - ref_1h) / ref_1h) * 100.0, 2) if ref_1h > 0 else 0.0

        chg_5m_pct = live_15m_pct
        if klines_5m and len(klines_5m) >= 2:
            c5_prev = float(klines_5m[-2][1])
            c5_curr = float(klines_5m[-1][4])
            if c5_prev > 0:
                chg_5m_pct = round(((c5_curr - c5_prev) / c5_prev) * 100.0, 2)

        rng = max(c_last["h"] - c_last["l"], 1e-9)
        body_pct = round((abs(c_last["c"] - c_last["o"]) / rng) * 100.0, 1)
        u_wick_pct = round(((c_last["h"] - max(c_last["o"], c_last["c"])) / rng) * 100.0, 1)
        l_wick_pct = round(((min(c_last["o"], c_last["c"]) - c_last["l"]) / rng) * 100.0, 1)

        if not has_taker_delta:
            cvd_bias = "UNAVAILABLE"
        else:
            recent_delta = sum(x["delta"] for x in completed[-3:]) + live["delta"]
            cvd_bias = "POSITIVE" if recent_delta > 0 else ("NEGATIVE" if recent_delta < 0 else "NEUTRAL")

        # Failed Breakdown & Failed Breakout Detection
        failed_breakdown = bool(
            (c_last["l"] < swing_lo or live["l"] < swing_lo)
            and c_last["c"] >= swing_lo
            and curr_p >= swing_lo
            and (c_last["c"] > c_last["o"] or l_wick_pct >= 40.0)
        )
        failed_breakout = bool(
            (c_last["h"] > swing_hi or live["h"] > swing_hi)
            and c_last["c"] <= swing_hi
            and curr_p <= swing_hi
            and (c_last["c"] < c_last["o"] or u_wick_pct >= 40.0)
        )

        # Fast Reversal Detection (Multi-condition confluence)
        bull_conds = sum([
            curr_p > c_last["c"] and c_last["c"] > c_last["o"],
            len(completed) >= 3 and completed[-1]["l"] > completed[-2]["l"],
            body_pct >= 55.0 and c_last["c"] > c_last["o"],
            rel_vol >= 1.15 and c_last["c"] > c_last["o"],
            curr_p > vwap and c_last["o"] <= vwap,
            curr_p > ema9 and curr_p > ema20,
            failed_breakdown,
            book_ratio >= 1.20,
            cvd_bias == "POSITIVE"
        ])
        bear_conds = sum([
            curr_p < c_last["c"] and c_last["c"] < c_last["o"],
            len(completed) >= 3 and completed[-1]["h"] < completed[-2]["h"],
            body_pct >= 55.0 and c_last["c"] < c_last["o"],
            rel_vol >= 1.15 and c_last["c"] < c_last["o"],
            curr_p < vwap and c_last["o"] >= vwap,
            curr_p < ema9 and curr_p < ema20,
            failed_breakout,
            book_ratio <= 0.82,
            cvd_bias == "NEGATIVE"
        ])
        fast_bull_rev = bull_conds >= 5
        fast_bear_rev = bear_conds >= 5

        if failed_breakdown:
            comp_sig = "FAILED_BREAKDOWN"
        elif failed_breakout:
            comp_sig = "FAILED_BREAKOUT"
        elif l_wick_pct >= 45.0 and c_last["c"] >= c_last["o"]:
            comp_sig = "BULLISH_REJECTION"
        elif u_wick_pct >= 45.0 and c_last["c"] <= c_last["o"]:
            comp_sig = "BEARISH_REJECTION"
        elif c_last["c"] > c_last["o"] and body_pct >= 60.0 and rel_vol >= 1.25:
            comp_sig = "BULLISH_ACCELERATION"
        elif c_last["c"] < c_last["o"] and body_pct >= 60.0 and rel_vol >= 1.25:
            comp_sig = "BEARISH_ACCELERATION"
        elif fast_bull_rev:
            comp_sig = "POSSIBLE_BULLISH_REVERSAL"
        elif fast_bear_rev:
            comp_sig = "POSSIBLE_BEARISH_REVERSAL"
        elif c_last["c"] > c_last["o"] and curr_p > ema9:
            comp_sig = "BULLISH_CONTINUATION"
        elif c_last["c"] < c_last["o"] and curr_p < ema9:
            comp_sig = "BEARISH_CONTINUATION"
        elif body_pct <= 25.0 and rel_vol < 0.85:
            comp_sig = "COMPRESSION"
        else:
            comp_sig = "EXPANSION" if rel_vol >= 1.35 else "UNCERTAINTY"

        # Current forming candle caution (distinguish live incomplete vs completed)
        if live_15m_pct >= 0.45:
            live_sig = "LIVE_BULLISH_EXPANSION"
        elif live_15m_pct <= -0.45:
            live_sig = "LIVE_BEARISH_EXPANSION"
        elif live_15m_pct > 0.08:
            live_sig = "FORMING_BULLISH"
        elif live_15m_pct < -0.08:
            live_sig = "FORMING_BEARISH"
        else:
            live_sig = "INCOMPLETE_NEUTRAL"

        return {
            "vwap": vwap, "ema9": ema9, "ema20": ema20, "ema50": ema50,
            "chg_5m_pct": chg_5m_pct, "chg_15m_pct": chg_15m_pct, "chg_1h_pct": chg_1h_pct,
            "rel_vol": rel_vol, "body_pct": body_pct, "u_wick_pct": u_wick_pct, "l_wick_pct": l_wick_pct,
            "swing_hi": swing_hi, "swing_lo": swing_lo, "cvd_bias": cvd_bias,
            "completed_candle_sig": comp_sig, "live_candle_sig": live_sig,
            "failed_breakdown": failed_breakdown, "failed_breakout": failed_breakout,
            "fast_bull_rev": fast_bull_rev, "fast_bear_rev": fast_bear_rev
        }
    except Exception:
        return default_out

async def _fetch_json_safe(session: aiohttp.ClientSession, url: str, default=None):
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=3.0)) as resp:
            if resp.status == 200:
                return await resp.json()
    except Exception:
        pass
    return default

async def fetch_microstructure_data_async(session: aiohttp.ClientSession, symbol_clean: str) -> dict:
    oi_url = f"https://fapi.binance.com/fapi/v1/openInterest?symbol={symbol_clean}"
    depth_url = f"https://fapi.binance.com/fapi/v1/depth?symbol={symbol_clean}&limit=50"
    ls_ratio_url = f"https://fapi.binance.com/futures/data/topLongShortAccountRatio?symbol={symbol_clean}&period=5m&limit=1"
    k15m_url = f"https://fapi.binance.com/fapi/v1/klines?symbol={symbol_clean}&interval=15m&limit=40"
    k5m_url = f"https://fapi.binance.com/fapi/v1/klines?symbol={symbol_clean}&interval=5m&limit=8"
    k1h_url = f"https://fapi.binance.com/fapi/v1/klines?symbol={symbol_clean}&interval=1h&limit=100"
    k4h_url = f"https://fapi.binance.com/fapi/v1/klines?symbol={symbol_clean}&interval=4h&limit=60"

    oi_data, depth_data, ls_data, klines_15m, klines_5m, klines_1h, klines_4h = await asyncio.gather(
        _fetch_json_safe(session, oi_url, {}),
        _fetch_json_safe(session, depth_url, {}),
        _fetch_json_safe(session, ls_ratio_url, []),
        _fetch_json_safe(session, k15m_url, []),
        _fetch_json_safe(session, k5m_url, []),
        _fetch_json_safe(session, k1h_url, []),
        _fetch_json_safe(session, k4h_url, []),
    )

    has_oi = isinstance(oi_data, dict) and (oi_data.get("openInterest") is not None)
    oi_val = float(oi_data.get("openInterest") or 0.0) if has_oi else 0.0

    book_ratio = 1.0
    depth_spread_pct = None
    has_depth = isinstance(depth_data, dict) and bool(depth_data.get("bids")) and bool(depth_data.get("asks"))
    if has_depth:
        bids_list = depth_data.get("bids", [])
        asks_list = depth_data.get("asks", [])
        bids = sum(float(b[0]) * float(b[1]) for b in bids_list if len(b) >= 2)
        asks = sum(float(a[0]) * float(a[1]) for a in asks_list if len(a) >= 2)
        if asks > 0:
            book_ratio = round(bids / asks, 2)
        try:
            best_bid = float(bids_list[0][0])
            best_ask = float(asks_list[0][0])
            mid_px = (best_bid + best_ask) / 2.0
            if mid_px > 0 and best_ask >= best_bid:
                depth_spread_pct = round(((best_ask - best_bid) / mid_px) * 100.0, 4)
        except Exception:
            pass

    whale_ls_ratio = 1.0
    has_ls = isinstance(ls_data, list) and len(ls_data) > 0 and (ls_data[0].get("longShortRatio") is not None)
    if has_ls:
        whale_ls_ratio = round(float(ls_data[0].get("longShortRatio") or 1.0), 2)

    rsi_1h = 0.0
    ema21_1h = 0.0
    atr_1h_val = 0.0
    atr_1h_pct = 0.0
    adx_1h = 0.0
    has_1h = isinstance(klines_1h, list) and len(klines_1h) >= 35
    if has_1h:
        completed_1h = [
            {"open": float(k[1]), "high": float(k[2]), "low": float(k[3]), "close": float(k[4]), "vol": float(k[5])}
            for k in klines_1h[:-1]
        ]
        closes_1h = [c["close"] for c in completed_1h]
        rsi_1h = calculate_rsi(closes_1h)
        ema21_1h = round(calculate_ema(closes_1h, 21), 6)
        atr_1h_val = calculate_atr(completed_1h, 14)
        adx_1h = float(calculate_adx_regime(completed_1h, 14).get("adx") or 0.0)
        if closes_1h[-1] > 0 and atr_1h_val > 0:
            atr_1h_pct = round((atr_1h_val / closes_1h[-1]) * 100.0, 2)

    rsi_4h = 0.0
    chg_4h_pct = 0.0
    has_4h = isinstance(klines_4h, list) and len(klines_4h) >= 20
    if has_4h:
        closes_4h = [float(k[4]) for k in klines_4h[:-1]]
        rsi_4h = calculate_rsi(closes_4h)
        if len(closes_4h) >= 2 and closes_4h[-2] > 0:
            chg_4h_pct = round(((closes_4h[-1] - closes_4h[-2]) / closes_4h[-2]) * 100.0, 2)

    has_15m = isinstance(klines_15m, list) and len(klines_15m) >= 15
    candle_tel = compute_realtime_candle_telemetry(klines_15m or [], klines_5m or [], book_ratio=book_ratio)
    out = {
        "oi": oi_val,
        "has_oi": has_oi,
        "book_ratio": book_ratio,
        "has_depth": has_depth,
        "depth_spread_pct": depth_spread_pct,
        "whale_ls_ratio": whale_ls_ratio,
        "has_ls": has_ls,
        "rsi_1h": rsi_1h,
        "rsi_4h": rsi_4h,
        "ema21_1h": ema21_1h,
        "atr_1h_val": atr_1h_val,
        "atr_1h_pct": atr_1h_pct,
        "adx_1h": adx_1h,
        "chg_4h_pct": chg_4h_pct,
        "has_real_candles": bool(has_1h and has_4h and has_15m and atr_1h_val > 0 and ema21_1h > 0),
    }
    out.update(candle_tel)
    return out

ENABLE_NEWS_SHIELD = os.getenv("ENABLE_NEWS_SHIELD", "true").strip().lower() in ("1", "true", "yes", "on")
_NEWS_CACHE = {"ts": 0.0, "data": None}
_NEWS_CACHE_TTL_SEC = 240.0

_NEWS_RELEVANCE_RE = re.compile(
    r"\b(bitcoin|btc|ethereum|eth|solana|sol|xrp|ripple|binance|bnb|crypto|cryptocurrency|altcoin|stablecoin|tether|usdt|usdc|"
    r"federal\s+reserve|fomc|powell|fed\s+rate|fed\s+decision|interest\s+rate|rate\s+cut|rate\s+hike|cpi|pce|inflation|payroll|nonfarm|recession|"
    r"tariff|tariffs|trade\s+war|sanctions|u\.?s\.?\s+sec\b|sec\s+(chair|sues|charges|approv|rejects|etf|crypto|guid|lawsuit|rule|probe|filing|may\s+issue)|"
    r"etf|wall\s+street|nasdaq|s&p\s*500|dow\s+jones|stocks|stock\s+market|treasury|bond\s+yield|"
    r"oil\s+price|crude\s+oil|opec|middle\s+east|missile|airstrike|invasion|war\b|ceasefire|"
    r"hack|hacked|exploit|exploited|depeg|insolvent|insolvency|bankrupt|bankruptcy|liquidation|liquidations|withdrawals|delist|outage)\b",
    re.IGNORECASE,
)

_NEWS_NOISE_RE = re.compile(
    r"\b(premier\s+league|champions\s+league|nba|nfl|mlb|nhl|fifa|ncaa|usa\s+today\s+sports|sports|football|basketball|baseball|soccer|"
    r"goal|match|coach|striker|quarterback|playoff|touchdown|penn\s+state|powerhouse|commit\s+visits|"
    r"world\s+war\s+(one|two|i|ii)|christmas\s+bonus|strictly\s+come|box\s+office|movie|celebrity|weather\s+forecast|cnn\s+news\s+central|bbc\s+sport)\b",
    re.IGNORECASE,
)

_SHOCK_RE = re.compile(
    r"\b(hacked|hack\b|exploit|exploited|drained|stolen|depeg|depegged|insolvent|insolvency|bankrupt|bankruptcy|"
    r"halts?\s+withdrawals|pauses?\s+withdrawals|emergency\s+rate|flash\s+crash|market\s+crash|massive\s+liquidation|"
    r"missile\s+strike|airstrike|airstrikes|war\s+breaks\s+out|nuclear|sec\s+sues|sec\s+charges|exchange\s+collapse|delist|delisting)\b",
    re.IGNORECASE,
)

_CAUTION_RE = re.compile(
    r"\b(fomc|federal\s+reserve|fed\s+rate|fed\s+meets|fed\s+decision|powell|cpi\b|pce\b|inflation|rate\s+cut|rate\s+hike|"
    r"tariff|tariffs|trade\s+war|sanctions|jobs\s+report|nonfarm|recession|sell-?off|stocks\s+fall|stocks\s+tumble|stocks\s+plunge|"
    r"etf\s+outflow|etf\s+inflow|liquidation|crash|plunge|surge|war\b|middle\s+east|oil\s+spike|oil\s+surge)\b",
    re.IGNORECASE,
)

_BEARISH_NEWS_RE = re.compile(
    r"\b(crash|plunge|tumble|fall|falls|drop|drops|slump|sell-?off|hack|hacked|exploit|drained|stolen|depeg|bankrupt|insolvent|"
    r"lawsuit|sues|charges|tariff|tariffs|sanctions|missile|airstrike|war\b|recession|rate\s+hike|hawkish|outflow|outflows|empties|dumps|delist|outage|halt)\b",
    re.IGNORECASE,
)

_BULLISH_NEWS_RE = re.compile(
    r"\b(rate\s+cut|dovish|etf\s+approved|etf\s+inflow|inflows|flooding\s+back|ceasefire|peace\s+deal|tariff\s+pause|rally|surges|soars|adoption|strategic\s+reserve)\b",
    re.IGNORECASE,
)

_COIN_HAZARD_RE = re.compile(
    r"\b(hack|hacked|exploit|exploited|drained|stolen|depeg|outage|halted|halts|delist|delisting|bankrupt|insolvent|sues|lawsuit|charges|probe|rug|dumps|empties|breach)\b",
    re.IGNORECASE,
)

_COIN_ALIAS_MAP = {
    "BTC": r"\b(bitcoin|btc)\b",
    "ETH": r"\b(ethereum|eth)\b",
    "SOL": r"\b(solana|sol)\b",
    "XRP": r"\b(xrp|ripple)\b",
    "BNB": r"\b(binance|bnb)\b",
    "DOGE": r"\b(dogecoin|doge)\b",
    "SUI": r"\b(sui)\b",
    "LINK": r"\b(chainlink|link)\b",
    "AVAX": r"\b(avalanche|avax)\b",
    "ADA": r"\b(cardano|ada)\b",
    "LTC": r"\b(litecoin|ltc)\b",
    "AAVE": r"\b(aave)\b",
    "OP": r"\b(optimism)\b",
    "ARB": r"\b(arbitrum)\b",
    "NEAR": r"\b(near\s+protocol)\b",
    "DOT": r"\b(polkadot)\b",
    "UNI": r"\b(uniswap)\b",
    "ENA": r"\b(ethena)\b",
    "TON": r"\b(toncoin)\b",
    "APT": r"\b(aptos)\b",
    "HYPE": r"\b(hyperliquid)\b",
}


def _clean_news_text(raw: str) -> str:
    txt = html.unescape(re.sub(r"<[^>]+>", "", str(raw or "")))
    txt = re.sub(r"https?://\S+", "", txt)
    txt = re.sub(r"[\x00-\x1f\x7f-\x9f]+", " ", txt)
    txt = re.sub(r"\s+", " ", txt).strip()
    # Strip trailing Google News source suffix like " - CNN" or " - X" to save prompt tokens
    txt = re.sub(r"\s+-\s+(CNN|BBC|BBC News|X|Reuters|Bloomberg|CoinDesk|Cointelegraph)\s*$", "", txt, flags=re.IGNORECASE).strip()
    return txt[:180]


def _parse_pub_age_minutes(pub_str: str, now_utc: datetime.datetime) -> int:
    if not pub_str:
        return 9999
    try:
        dt = parsedate_to_datetime(pub_str)
    except Exception:
        try:
            dt = datetime.datetime.fromisoformat(pub_str.replace("Z", "+00:00"))
        except Exception:
            return 9999
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.timezone.utc)
    age_sec = (now_utc - dt.astimezone(datetime.timezone.utc)).total_seconds()
    return max(0, int(age_sec // 60))


def _default_news_intel() -> dict:
    return {
        "risk_level": "NORMAL",
        "macro_bias": "NEUTRAL",
        "shock_headlines": [],
        "caution_headlines": [],
        "coin_risk_map": {},
        "headlines": [],
        "source_counts": {"X": 0, "CNN": 0, "BBC": 0, "CRYPTO": 0},
        "summary_text": "No fresh (<12h) macro or crypto risk headlines detected across X, CNN, BBC, or crypto wires.",
        "fetched_at": utc_now().strftime("%H:%M UTC"),
    }


def format_news_intel_for_prompt(news_intel) -> str:
    if isinstance(news_intel, str):
        return news_intel.strip() or "No fresh macro/crypto risk headlines detected."
    if not isinstance(news_intel, dict):
        return "No fresh macro/crypto risk headlines detected."
    return str(news_intel.get("summary_text") or "No fresh macro/crypto risk headlines detected.")


async def fetch_live_world_and_crypto_news(force_refresh: bool = False) -> dict:
    """
    Live Online News Risk Shield reviewing X (Twitter), CNN, BBC & Crypto breaking wires.
    Strictly filtered to fresh (<=6h X/Crypto, <=12h CNN/BBC; <=3h for active shock triggers) market-relevant headlines only.
    Designed to PREVENT news-driven whipsaw & exploit losses — never to fabricate hype trades.
    """
    if not ENABLE_NEWS_SHIELD:
        return _default_news_intel()

    now_ts = time.time()
    if (not force_refresh) and _NEWS_CACHE["data"] is not None and (now_ts - _NEWS_CACHE["ts"]) < _NEWS_CACHE_TTL_SEC:
        return _NEWS_CACHE["data"]

    now_utc = datetime.datetime.now(datetime.timezone.utc)
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
    x_bearer = os.getenv("X_BEARER_TOKEN", "").strip()

    rss_sources = [
        ("X", "https://news.google.com/rss/search?q=site:x.com+(bitcoin+OR+crypto+OR+binance+OR+ethereum+OR+fed+OR+fomc+OR+cpi+OR+tariff+OR+hack)+when:6h&hl=en-US&gl=US&ceid=US:en"),
        ("CNN", "https://news.google.com/rss/search?q=site:cnn.com+(bitcoin+OR+crypto+OR+federal+reserve+OR+fed+OR+inflation+OR+cpi+OR+tariff+OR+recession+OR+war+OR+missile+OR+oil+OR+stocks+OR+markets)+when:12h&hl=en-US&gl=US&ceid=US:en"),
        ("BBC", "https://feeds.bbci.co.uk/news/business/rss.xml"),
        ("BBC", "https://feeds.bbci.co.uk/news/world/rss.xml"),
        ("BBC", "https://news.google.com/rss/search?q=site:bbc.com+(bitcoin+OR+crypto+OR+federal+reserve+OR+inflation+OR+tariff+OR+war+OR+oil+OR+markets)+when:12h&hl=en-US&gl=US&ceid=US:en"),
        ("CRYPTO", "https://cointelegraph.com/rss"),
        ("CRYPTO", "https://decrypt.co/feed"),
        ("CRYPTO", "https://news.google.com/rss/search?q=(bitcoin+OR+crypto+OR+binance+OR+ethereum+OR+solana)+(hack+OR+exploit+OR+sec+OR+etf+OR+fed+OR+fomc+OR+cpi+OR+tariff+OR+liquidation+OR+depeg+OR+lawsuit)+when:4h&hl=en-US&gl=US&ceid=US:en"),
    ]

    async def _fetch_rss(session, src_tag, url):
        try:
            async with session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=4.5)) as resp:
                if resp.status == 200:
                    return src_tag, await resp.text()
        except Exception:
            pass
        return src_tag, None

    async def _fetch_x_api(session):
        if not x_bearer:
            return []
        url = (
            "https://api.twitter.com/2/tweets/search/recent"
            "?query=(bitcoin OR crypto OR binance OR FOMC OR CPI OR tariff OR hack OR exploit) lang:en -is:retweet"
            "&max_results=10&tweet.fields=created_at"
        )
        try:
            async with session.get(
                url,
                headers={"Authorization": f"Bearer {x_bearer}", "User-Agent": headers["User-Agent"]},
                timeout=aiohttp.ClientTimeout(total=4.5),
            ) as resp:
                if resp.status == 200:
                    payload = await resp.json()
                    out = []
                    for tw in (payload.get("data") or []):
                        txt = _clean_news_text(tw.get("text", ""))
                        age_m = _parse_pub_age_minutes(tw.get("created_at", ""), now_utc)
                        if txt and age_m <= 360:
                            out.append(("X", age_m, txt))
                    return out
        except Exception:
            pass
        return []

    raw_items = []
    async with aiohttp.ClientSession() as session:
        rss_tasks = [_fetch_rss(session, tag, url) for tag, url in rss_sources]
        x_api_task = _fetch_x_api(session)
        results = await asyncio.gather(*rss_tasks, x_api_task)
        rss_results = results[:-1]
        x_api_items = results[-1]
        raw_items.extend(x_api_items)

    for src_tag, xml_txt in rss_results:
        if not xml_txt:
            continue
        max_age_m = 720 if src_tag in ("CNN", "BBC") else 360
        try:
            root = ET.fromstring(xml_txt)
            for item in root.findall("./channel/item")[:25]:
                title_txt = _clean_news_text(item.findtext("title") or "")
                pub_txt = (item.findtext("pubDate") or "").strip()
                if not title_txt or len(title_txt) < 18:
                    continue
                age_m = _parse_pub_age_minutes(pub_txt, now_utc)
                if age_m > max_age_m:
                    continue
                raw_items.append((src_tag, age_m, title_txt))
        except Exception:
            pass

    # Filter for strict market/macro/crypto relevance, deduplicate, and classify risk
    seen_keys = set()
    relevant_items = []
    for src_tag, age_m, txt in sorted(raw_items, key=lambda x: x[1]):
        if _NEWS_NOISE_RE.search(txt):
            continue
        if not _NEWS_RELEVANCE_RE.search(txt):
            continue
        dedup_key = re.sub(r"[^a-z0-9]+", "", txt.lower())[:48]
        if not dedup_key or dedup_key in seen_keys:
            continue
        seen_keys.add(dedup_key)
        relevant_items.append((src_tag, age_m, txt))

    shock_headlines = []
    caution_headlines = []
    coin_risk_map = {}
    source_counts = {"X": 0, "CNN": 0, "BBC": 0, "CRYPTO": 0}
    bearish_votes = 0
    bullish_votes = 0

    for src_tag, age_m, txt in relevant_items:
        source_counts[src_tag] = source_counts.get(src_tag, 0) + 1
        tag_str = f"[{src_tag} | {age_m}m ago] {txt}"
        if age_m <= 180:
            if _SHOCK_RE.search(txt):
                shock_headlines.append(tag_str)
            elif _CAUTION_RE.search(txt):
                caution_headlines.append(tag_str)

            if _BEARISH_NEWS_RE.search(txt):
                bearish_votes += 2 if _SHOCK_RE.search(txt) else 1
            if _BULLISH_NEWS_RE.search(txt):
                bullish_votes += 1

            # Coin-specific negative shock detection (e.g., hack/exploit/outage/delist/dump)
            if _COIN_HAZARD_RE.search(txt):
                for ticker, pat in _COIN_ALIAS_MAP.items():
                    if re.search(pat, txt, re.IGNORECASE):
                        coin_risk_map.setdefault(ticker, []).append(tag_str)

    # Pick balanced fresh headlines across X, CNN, BBC, CRYPTO (up to 8 total)
    picked_headlines = []
    picked_set = set()
    for src_priority in ("X", "CNN", "BBC", "CRYPTO"):
        cnt = 0
        for src_tag, age_m, txt in relevant_items:
            if src_tag != src_priority:
                continue
            tag_str = f"[{src_tag} | {age_m}m ago] {txt}"
            if tag_str not in picked_set:
                picked_headlines.append(tag_str)
                picked_set.add(tag_str)
                cnt += 1
            if cnt >= 2:
                break
    for src_tag, age_m, txt in relevant_items:
        if len(picked_headlines) >= 8:
            break
        tag_str = f"[{src_tag} | {age_m}m ago] {txt}"
        if tag_str not in picked_set:
            picked_headlines.append(tag_str)
            picked_set.add(tag_str)

    if shock_headlines:
        risk_level = "SYSTEMIC_SHOCK"
    elif caution_headlines:
        risk_level = "ELEVATED_CAUTION"
    else:
        risk_level = "NORMAL"

    if bearish_votes >= bullish_votes + 2:
        macro_bias = "BEARISH_RISK_OFF"
    elif bullish_votes >= bearish_votes + 2:
        macro_bias = "BULLISH_RISK_ON"
    else:
        macro_bias = "NEUTRAL"

    sections = [
        f"NEWS_SHIELD_STATUS: {risk_level} | MacroBias={macro_bias} | Fresh(<6h) Sources: X={source_counts['X']}, CNN={source_counts['CNN']}, BBC={source_counts['BBC']}, CRYPTO={source_counts['CRYPTO']}"
    ]
    if shock_headlines:
        sections.append("CRITICAL SHOCK ALERTS (<=3h — DEFENSIVE SHIELD ACTIVE):\n" + "\n".join(f"- {h}" for h in shock_headlines[:3]))
    if coin_risk_map:
        coin_lines = [f"- {t}: {alerts[0]}" for t, alerts in list(coin_risk_map.items())[:4]]
        sections.append("COIN-SPECIFIC HAZARD ALERTS (<=3h — AVOID BLIND LONGS):\n" + "\n".join(coin_lines))
    if caution_headlines:
        sections.append("MACRO VOLATILITY WATCH (<=3h — WHIPSAW RISK ON TIGHT SL):\n" + "\n".join(f"- {h}" for h in caution_headlines[:3]))
    if picked_headlines:
        sections.append("FRESH ONLINE HEADLINES (X / CNN / BBC / CRYPTO):\n" + "\n".join(f"- {h}" for h in picked_headlines[:6]))

    intel = {
        "risk_level": risk_level,
        "macro_bias": macro_bias,
        "shock_headlines": shock_headlines[:5],
        "caution_headlines": caution_headlines[:5],
        "coin_risk_map": coin_risk_map,
        "headlines": picked_headlines[:8],
        "source_counts": source_counts,
        "summary_text": "\n".join(sections),
        "fetched_at": utc_now().strftime("%H:%M UTC"),
    }
    _NEWS_CACHE["ts"] = now_ts
    _NEWS_CACHE["data"] = intel
    return intel

async def fetch_full_market_universe_tickers() -> list:
    try:
        if not getattr(public_exchange, "markets", None):
            await asyncio.to_thread(public_exchange.load_markets)
        tickers = await asyncio.to_thread(public_exchange.fetch_tickers)
    except Exception as e:
        log_event("ERROR", "SCANNER_TICKERS", f"Exchange fetch_tickers failure: {e}")
        return []

    funding_dict = {}
    mark_dict = {}
    try:
        premium_data = await asyncio.to_thread(public_exchange.fapiPublicGetPremiumIndex)
        for item in premium_data:
            s_raw = item.get("symbol")
            fr_raw = item.get("lastFundingRate")
            mp_raw = item.get("markPrice")
            if s_raw:
                if fr_raw is not None:
                    funding_dict[s_raw] = float(fr_raw) * 100.0
                if mp_raw is not None:
                    mark_dict[s_raw] = float(mp_raw)
    except Exception as e:
        log_event("WARN", "SCANNER_FUNDING", f"Premium index fetch exception: {e}")

    cooldown_list = get_cooldown_symbols()
    market_universe = []
    seen_bases = set()

    # Prefer :USDT perpetuals over duplicate :USDC pairs for deeper orderbook liquidity and wider coin diversity
    ordered_tickers = sorted(tickers.items(), key=lambda kv: 0 if ":USDT" in kv[0] else 1)

    for symbol, data in ordered_tickers:
        if not data or not (":USDT" in symbol or ":USDC" in symbol):
            continue
        if symbol in cooldown_list:
            continue
        if (not ALLOW_TRADFI_PERPS) and is_tradfi_symbol(symbol):
            continue
        base_asset = symbol.split("/")[0].upper()
        if base_asset in seen_bases:
            continue

        quote_vol = float(data.get("quoteVolume") or 0.0)
        pct_change = float(data.get("percentage") or 0.0)
        last_price = float(data.get("last") or data.get("close") or 0.0)
        high_24h = float(data.get("high") or last_price)
        low_24h = float(data.get("low") or last_price)
        bid_px = float(data.get("bid") or last_price)
        ask_px = float(data.get("ask") or last_price)
        prev_close = float(data.get("previousClose") or data.get("open") or last_price)
        spread_pct = round(abs(ask_px - bid_px) / last_price * 100.0, 4) if last_price > 0 else 0.0

        if last_price <= 0 or quote_vol < 5_000_000:
            continue
        seen_bases.add(base_asset)

        clean_pair = symbol.split(":")[0].replace("/", "")
        funding_rate = funding_dict.get(clean_pair, 0.0)
        mark_price = mark_dict.get(clean_pair, last_price)

        market_universe.append({
            "s": symbol,
            "p": last_price,
            "mark_price": round(mark_price, 6),
            "bid": round(bid_px, 6),
            "ask": round(ask_px, 6),
            "spread_pct": spread_pct,
            "prev_close": round(prev_close, 6),
            "c": round(pct_change, 2),
            "v_m": round(quote_vol / 1_000_000.0, 1),
            "fr": round(funding_rate, 4),
            "oi_m": 0.0,
            "book_ratio": 1.0,
            "whale_ls_ratio": 1.0,
            "hi": high_24h,
            "lo": low_24h
        })

    # Composite rank across all unique Binance USD-M perps: deep liquidity + healthy 1%–8% movers while penalizing >12% blow-off noise
    for item in market_universe:
        abs_chg = abs(item["c"])
        if abs_chg <= 8.0:
            mom_score = abs_chg * 3.0
        elif abs_chg <= 12.0:
            mom_score = 24.0 - ((abs_chg - 8.0) * 2.5)
        else:
            mom_score = max(0.0, 14.0 - ((abs_chg - 12.0) * 2.0))
        liq_score = min(item["v_m"], 600.0) * 0.08
        spread_penalty = item["spread_pct"] * 120.0
        item["_rank"] = liq_score + mom_score - spread_penalty
    market_universe.sort(key=lambda x: x["_rank"], reverse=True)

    scan_limit = min(len(market_universe), SCAN_UNIVERSE_SIZE)
    top_candidates = market_universe[:scan_limit]
    top_syms = {c["symbol"] if "symbol" in c else c["s"] for c in top_candidates}
    for anchor in (
        "BTC/USDT:USDT", "ETH/USDT:USDT", "SOL/USDT:USDT", "BNB/USDT:USDT",
        "XRP/USDT:USDT", "DOGE/USDT:USDT", "SUI/USDT:USDT", "AVAX/USDT:USDT", "LINK/USDT:USDT"
    ):
        if anchor not in top_syms:
            match_anchor = next((m for m in market_universe if m["s"] == anchor), None)
            if match_anchor:
                top_candidates.insert(0, match_anchor)
                top_candidates = top_candidates[:scan_limit]
                top_syms.add(anchor)

    sem = asyncio.Semaphore(20)
    async def _bounded_micro(session, symbol_clean):
        async with sem:
            return await fetch_microstructure_data_async(session, symbol_clean)

    async with aiohttp.ClientSession() as session:
        tasks = [
            _bounded_micro(session, cand["s"].split(":")[0].replace("/", ""))
            for cand in top_candidates
        ]
        micro_results = await asyncio.gather(*tasks)

    verified_candidates = []
    for cand, res in zip(top_candidates, micro_results):
        cand.pop("_rank", None)
        if not res.get("has_real_candles"):
            continue
        oi_contracts = res.get("oi", 0.0)
        cand["book_ratio"] = res.get("book_ratio", 1.0)
        cand["has_depth"] = bool(res.get("has_depth", False))
        if res.get("depth_spread_pct") is not None:
            cand["spread_pct"] = float(res["depth_spread_pct"])
        cand["whale_ls_ratio"] = res.get("whale_ls_ratio", 1.0)
        cand["has_ls"] = bool(res.get("has_ls", False))
        cand["has_oi"] = bool(res.get("has_oi", False))
        cand["oi_m"] = round((oi_contracts * cand["p"]) / 1_000_000.0, 1) if (res.get("has_oi") and oi_contracts > 0) else 0.0
        cand["rsi_1h"] = res["rsi_1h"]
        cand["rsi_4h"] = res["rsi_4h"]
        ema21_1h = float(res["ema21_1h"])
        cand["ema21_1h"] = ema21_1h
        cand["ema21_dist_pct"] = round(((cand["p"] - ema21_1h) / ema21_1h) * 100.0, 2) if ema21_1h > 0 else 0.0
        cand["atr_1h_val"] = res["atr_1h_val"]
        cand["atr_1h_pct"] = res["atr_1h_pct"]
        cand["adx_1h"] = res.get("adx_1h", 0.0)
        cand["chg_4h_pct"] = res.get("chg_4h_pct", 0.0)
        cand["has_real_candles"] = True
        cand["asset_class"] = "TRADFI" if is_tradfi_symbol(cand["s"]) else "CRYPTO"
        for k_tel in (
            "vwap", "ema9", "ema20", "ema50", "chg_5m_pct", "chg_15m_pct", "chg_1h_pct",
            "rel_vol", "body_pct", "u_wick_pct", "l_wick_pct", "swing_hi", "swing_lo",
            "cvd_bias", "completed_candle_sig", "live_candle_sig",
            "failed_breakdown", "failed_breakout", "fast_bull_rev", "fast_bear_rev"
        ):
            if k_tel in res:
                cand[k_tel] = res[k_tel]
        verified_candidates.append(cand)

    return verified_candidates

ANTI_FAKE_SYSTEM_PROMPT = (
    "You are a high-win-rate quantitative crypto futures PROFIT SELECTOR trading live Binance USD-M Perpetuals "
    "(candles, RSI, EMA9/20/50, VWAP, ATR, ADX, taker CVD, L2 book depth, funding, OI, top-trader ratios — ZERO TradingView), "
    "protected by a Live Online News Risk Shield (X, CNN, BBC & crypto wires). "
    "EXECUTION EDGE (PROVEN SMALL-WIN BANKING): Maker Pullback LIMIT entries (`0.02%` fee) with tight ATR Stop-Losses "
    "(`0.75%-1.20%` scalp, `1.00%-1.50%` swing) and high-probability profit banking: `70%` at TP1 (`+1.05R`; `100%` on small accounts) "
    "and `30%` at TP2 (`+1.80R` scalp / `+1.85R` swing) with immediate break-even lock. "
    "ZERO-WASTE PRE-FILTERING: Every candidate sent to you has ALREADY passed Python's hard safety gates (account affordability, "
    "not already open/pending, safe ATR/spread, BTC trend alignment, relative strength vs BTC, CVD, anti-top/anti-bottom RSI, and coin news hazard filter). "
    "PROFIT SELECTION MISSION: Compare the pre-qualified candidates and SELECT the top 1 to 2 highest-expectancy leaders with clean room to TP1. "
    "Do NOT sit in permanent HOLD out of fear or routine macro chatter (e.g. 'markets await Fed decision' or tariff debate is ALREADY priced into candles). "
    "Return HOLD ONLY if every candidate shows an unmistakable trap (slammed directly into 24h ceiling/floor, opposing live reversal candle, or a fresh <=3h SYSTEMIC_SHOCK actively spiking BTC against the setup). "
    "DATA GROUNDING: Cite ONLY exact numeric metrics from the JSON payload; never invent numbers."
)

def _extract_blocked_symbols(active_positions, pending_watchlist) -> set:
    blocked = set()
    for grp in (active_positions or [], pending_watchlist or []):
        if isinstance(grp, list):
            for item in grp:
                if isinstance(item, dict) and item.get("symbol"):
                    blocked.add(str(item["symbol"]))
                    blocked.add(bridge_symbol_formats(str(item["symbol"]))["ccxt"])
    return blocked

def analyze_macro_universe_with_ai(market_universe: list, live_news, btc_regime: dict, btc_24h_pct: float, capital_info: dict = None, active_positions: list = None, pending_watchlist: list = None, previous_regime: str = "UNCERTAIN") -> dict:
    user_rules = get_active_strategy_rules()
    lessons = get_contextual_trade_lessons()

    swing_fields = (
        "s", "p", "spread_pct", "c",
        "chg_15m_pct", "chg_1h_pct", "chg_4h_pct", "rsi_1h", "rsi_4h",
        "ema21_dist_pct", "atr_1h_pct", "adx_1h", "rel_vol", "v_m", "fr",
        "book_ratio", "whale_ls_ratio", "cvd_bias", "completed_candle_sig",
        "live_candle_sig", "failed_breakdown", "failed_breakout"
    )
    cap_total = float(capital_info.get("total", 0.0)) if capital_info else float(ACCOUNT_BALANCE_SIMULATED)
    cap_free = float(capital_info.get("free", 0.0)) if capital_info else cap_total
    cap_mode = capital_info.get("mode", TRADING_MODE) if capital_info else TRADING_MODE
    blocked_syms = _extract_blocked_symbols(active_positions, pending_watchlist)
    coin_risk_map = (live_news.get("coin_risk_map") or {}) if isinstance(live_news, dict) else {}

    # Zero-Waste Pre-Filter: Send ONLY affordable, non-duplicate, gate-passing top 6 swing leaders to the LLM
    scored_swings = []
    btc_reg_label = str(btc_regime.get("regime", "RANGING"))
    for m in market_universe:
        sym = m.get("s", "")
        if not sym or sym in blocked_syms:
            continue
        atr_p = float(m.get("atr_1h_pct", 0.0) or 0.0)
        sp_p = float(m.get("spread_pct", 0.0) or 0.0)
        vol_m = float(m.get("v_m", 0.0) or 0.0)
        if not (vol_m >= 20.0 and 0.40 <= atr_p <= MAX_SWING_ATR_1H_PCT and sp_p <= 0.12):
            continue
        # Affordability pre-check so small accounts never waste LLM picks on BTC/ETH
        sym_min_not = get_symbol_min_notional(sym)
        est_slot = calculate_dynamic_position_size(0.82, max(1.0, min(1.5, atr_p)), balance=cap_total, is_scalp=False)
        if est_slot <= 0 or (sym_min_not * 1.05) > (est_slot * 1.25):
            continue

        is_tf = (m.get("asset_class") == "TRADFI")
        base_coin = sym.split("/")[0].upper()
        has_coin_hazard = bool(coin_risk_map.get(base_coin))
        live_sig = str(m.get("live_candle_sig", ""))
        ema_dist = float(m.get("ema21_dist_pct", 0.0) or 0.0)
        rsi_4h_v = float(m.get("rsi_4h", 50.0) or 50.0)

        opts = []
        if not has_coin_hazard and not m.get("failed_breakout") and not m.get("fast_bear_rev") and live_sig != "LIVE_BEARISH_EXPANSION":
            if rsi_4h_v >= 44.0 and -1.5 <= ema_dist <= 2.5:
                opts.append((calculate_objective_quant_score("LONG", m["rsi_1h"], m["rsi_4h"], btc_reg_label, vol_m, m["fr"], m["c"], btc_24h_pct, m["book_ratio"], is_tradfi=is_tf, strat_mode="TREND_MOMENTUM", is_scalp=False, cand_telemetry=m), "LONG", "TREND_MOMENTUM"))
            opts.append((calculate_objective_quant_score("LONG", m["rsi_1h"], m["rsi_4h"], btc_reg_label, vol_m, m["fr"], m["c"], btc_24h_pct, m["book_ratio"], is_tradfi=is_tf, strat_mode="SWEEP_REVERSION", is_scalp=False, cand_telemetry=m), "LONG", "SWEEP_REVERSION"))
        if not m.get("failed_breakdown") and not m.get("fast_bull_rev") and live_sig != "LIVE_BULLISH_EXPANSION":
            if rsi_4h_v <= 58.0 and -2.5 <= ema_dist <= 1.5:
                opts.append((calculate_objective_quant_score("SHORT", m["rsi_1h"], m["rsi_4h"], btc_reg_label, vol_m, m["fr"], m["c"], btc_24h_pct, m["book_ratio"], is_tradfi=is_tf, strat_mode="TREND_MOMENTUM", is_scalp=False, cand_telemetry=m), "SHORT", "TREND_MOMENTUM"))
            opts.append((calculate_objective_quant_score("SHORT", m["rsi_1h"], m["rsi_4h"], btc_reg_label, vol_m, m["fr"], m["c"], btc_24h_pct, m["book_ratio"], is_tradfi=is_tf, strat_mode="SWEEP_REVERSION", is_scalp=False, cand_telemetry=m), "SHORT", "SWEEP_REVERSION"))
        if not opts:
            continue
        best_opt = max(opts, key=lambda t: t[0])
        if best_opt[0] >= 0.72:
            # Prefer deep-liquidity Tier-1/2 pairs over thin micro-caps
            liq_tier = 1 if vol_m >= 80.0 else 0
            scored_swings.append((best_opt[0], liq_tier, float(m.get("adx_1h", 0.0) or 0.0), vol_m, best_opt[1], best_opt[2], m))

    scored_swings.sort(key=lambda t: (t[0], t[1], t[2], t[3]), reverse=True)
    swing_pool = scored_swings[:6]

    top_candidates = []
    for best_q, _, _, _, best_side, best_mode, m in swing_pool:
        entry_d = {k: m[k] for k in swing_fields if k in m}
        px = float(m.get("p") or 0.0)
        hi24 = float(m.get("hi") or px)
        lo24 = float(m.get("lo") or px)
        entry_d["rs_vs_btc"] = round(float(m.get("c", 0.0)) - btc_24h_pct, 2)
        entry_d["room_to_24h_hi_pct"] = round(((hi24 - px) / px) * 100.0, 2) if px > 0 else 0.0
        entry_d["room_to_24h_lo_pct"] = round(((px - lo24) / px) * 100.0, 2) if px > 0 else 0.0
        entry_d["pre_quant"] = round(best_q, 2)
        entry_d["best_side"] = best_side
        entry_d["best_mode"] = best_mode
        top_candidates.append(entry_d)

    is_weekend = is_weekend_regime()
    active_pos_section = json.dumps(active_positions) if active_positions else "None"
    pending_watch_section = json.dumps(pending_watchlist) if pending_watchlist else "None"

    news_brief = format_news_intel_for_prompt(live_news)
    prompt = (
        f"You are the Macro Regime & SWING Profit Selector for {BOT_NAME}.\n\n"
        + "OBJECTIVE:\n"
        + "1. Classify current BTC/market regime from live Binance numbers (6 states: TREND_UP | TREND_DOWN | RANGE | REVERSAL_UP | REVERSAL_DOWN | MACRO_SHOCK).\n"
        + "   - Classify MACRO_SHOCK ONLY if BTC has a live shock candle (|chg_15m_pct| >= 1.5% or |chg_1h_pct| >= 2.5%) OR a fresh (<=3h) SYSTEMIC_SHOCK news alert is actively moving BTC (|chg_15m_pct| >= 0.85%).\n"
        + "   - Keep `new_long_allowed: true` / `new_short_allowed: true` in normal TREND/RANGE conditions; only set false if BTC is actively crashing/squeezing against that side.\n"
        + "2. Audit active positions (DEFAULT TO 'HOLD'; Sentinel manages hard SL & fast TP1/TP2 maker brackets every 8s. Issue EXIT only on clear price invalidation or a fresh coin/systemic shock directly hurting an underwater position).\n"
        + "3. Audit pending limit orders (KEEP unless structure flipped clearly against entry, then CANCEL).\n"
        + "4. PROFIT SELECTION (0 to 1 A+ SWING setup): Every candidate below ALREADY passed affordability, ATR, spread, RSI, CVD, EMA21 band, and coin-news filters.\n"
        + "   - Pick the #1 highest-profit-expectancy candidate (action MUST match `best_side`, strategy_mode MUST match `best_mode`) prioritizing: (a) strong `rs_vs_btc` leader, (b) clear room before `24h_hi`/`24h_lo`, (c) aligned `cvd_bias` + `book_ratio`.\n"
        + "   - Do NOT reject a clean setup for routine Fed/tariff chatter on X/CNN/BBC; only veto on active SYSTEMIC_SHOCK or unmistakable chart trap.\n"
        + "   - Cite at least 3 exact payload numbers including `atr_1h_pct`, `rsi_1h`, and `rs_vs_btc` in `strategic_thesis`.\n\n"
        + f"[ACCOUNT] Balance: ${cap_total:.2f} | Free Margin: ${cap_free:.2f} | Mode: {cap_mode} | Weekend: {is_weekend}\n"
        + f"[BTC LIVE TELEMETRY] PrevRegime={previous_regime} | BTC_24h={btc_24h_pct:+.2f}% | {json.dumps(btc_regime)}\n"
        + f"[ONLINE NEWS SHIELD (X, CNN, BBC & CRYPTO — VETO ONLY ON ACTIVE SHOCKS, IGNORE ROUTINE CHATTER)]\n{news_brief}\n"
        + f"[ACTIVE POSITIONS] {active_pos_section}\n"
        + f"[PENDING LIMIT ORDERS] {pending_watch_section}\n"
        + f"[EXECUTABLE PRE-QUALIFIED SWING LEADERS (Top {len(top_candidates)} affordable Binance Crypto Perps)]\n"
        + f"{json.dumps(top_candidates)}\n"
        + f"[USER DIRECTIVES] {user_rules}\n"
        + f"[RECENT LOSS LESSONS] {lessons}\n\n"
        + """Respond ONLY in strict JSON:
{
    "market_regime": {
        "classification": "TREND_UP" | "TREND_DOWN" | "RANGE" | "REVERSAL_UP" | "REVERSAL_DOWN" | "MACRO_SHOCK",
        "higher_timeframe_bias": "BULLISH" | "BEARISH" | "NEUTRAL",
        "immediate_momentum": "BULLISH" | "BEARISH" | "NEUTRAL" | "CONFLICTED",
        "new_long_allowed": true,
        "new_short_allowed": true,
        "confidence": 0.85,
        "evidence": "1-sentence citing exact BTC numbers from payload",
        "invalidation_conditions": "1-sentence numeric invalidation trigger"
    },
    "action": "TRADE" | "HOLD",
    "selected_setups": [
        {
            "symbol": "SYMBOL/USDT:USDT",
            "action": "LONG" | "SHORT",
            "strategy_mode": "TREND_MOMENTUM" | "SWEEP_REVERSION",
            "trade_speed": "FAST TRADE" | "SLOW TRADE",
            "coin_trend": "BULLISH UPTREND" | "BEARISH DOWNTREND" | "NEUTRAL CONSOLIDATION",
            "completed_candle_signal": "BULLISH_CONTINUATION" | "BEARISH_CONTINUATION" | "BULLISH_REJECTION" | "BEARISH_REJECTION" | "COMPRESSION",
            "live_candle_signal": "LIVE_BULLISH_EXPANSION" | "LIVE_BEARISH_EXPANSION" | "FORMING_NEUTRAL",
            "confluence_signals": "1-sentence citing exact 1H/4H and order-flow metrics",
            "contradictory_signals": "None or exact friction metric",
            "strategic_thesis": "1-sentence SWING thesis citing exact atr_1h_pct, rsi_1h, ema21_dist_pct, and cvd_bias/book_ratio"
        }
    ],
    "active_position_directives": [
        {
            "symbol": "SYMBOL/USDT:USDT",
            "verdict": "HOLD" | "EXIT",
            "reason": "1-sentence citing live price/candle metrics"
        }
    ],
    "watchlist_directives": [
        {
            "symbol": "SYMBOL/USDT:USDT",
            "verdict": "KEEP" | "CANCEL",
            "reason": "1-sentence citing current price/candle metrics"
        }
    ],
    "macro_verdict": "1-sentence summary of BTC regime and swing quality"
}"""
    )

    try:
        client = get_ai_client()
        if client is None:
            log_event("WARN", "AI_SCANNER", "DEEPSEEK_API_KEY is not configured; returning HOLD for swing scan.")
            return {"action": "HOLD", "selected_setups": [], "active_position_directives": [], "watchlist_directives": [], "macro_verdict": "DEEPSEEK_API_KEY not configured"}
        t0 = time.time()
        res = client.chat.completions.create(
            model="deepseek-chat",
            messages=[
                {"role": "system", "content": ANTI_FAKE_SYSTEM_PROMPT},
                {"role": "user", "content": prompt}
            ],
            response_format={"type": "json_object"},
            temperature=0.05,
            timeout=35.0
        )
        duration_ms = (time.time() - t0) * 1000.0
        raw_response = res.choices[0].message.content or "{}"
        parsed = extract_clean_json(raw_response)
        log_ai_interaction("GLOBAL_UNIVERSE", "SWING_MACRO_EVALUATION", prompt, raw_response, duration_ms)
        return parsed if isinstance(parsed, dict) and parsed else {"action": "HOLD", "selected_setups": [], "active_position_directives": [], "watchlist_directives": [], "macro_verdict": "Empty or invalid JSON returned"}
    except Exception as e:
        log_event("ERROR", "AI_SCANNER", f"AI Parse Error: {e}")
        return {"action": "HOLD", "selected_setups": [], "active_position_directives": [], "watchlist_directives": [], "macro_verdict": f"AI Error: {e}"}

def analyze_whale_microstructure_with_ai(market_universe: list, btc_regime: dict, btc_24h_pct: float, capital_info: dict = None, active_positions: list = None, pending_watchlist: list = None) -> dict:
    atr_safe_whales = [
        m for m in market_universe
        if 0.40 <= float(m.get("atr_1h_pct", 0.0) or 0.0) <= MAX_SWING_ATR_1H_PCT
        and float(m.get("spread_pct", 0.0) or 0.0) <= 0.15
    ]
    top_candidates = atr_safe_whales[:30] if atr_safe_whales else market_universe[:30]

    cap_total = capital_info.get("total", 0.0) if capital_info else 0.0
    cap_free = capital_info.get("free", 0.0) if capital_info else 0.0

    active_pos_section = json.dumps(active_positions) if active_positions else "No active positions currently."
    pending_watch_section = json.dumps(pending_watchlist) if pending_watchlist else "No pending limit orders on watchlist."

    prompt = (
        f"\n    You are the Senior Institutional Order Flow Specialist & Risk Defender for {BOT_NAME}.\n"
        + """    PRIMARY OBJECTIVES:
    1. Exploit whale positioning WITHOUT falling for spoofed bid walls or crowded liquidation traps.
    2. Protect active profits: Identify sudden institutional distribution or whale flips against open positions.
    3. Audit pending watchlist limit orders: Purge limit orders where order flow, depth ratio, or top trader ratios have flipped against the planned entry.

    [PORTFOLIO CAPITAL ANCHOR]
"""
        + f"    • Total Balance: ${cap_total:.2f} USD | Free Margin: ${cap_free:.2f} USD\n\n"
        + "    [BTC MACRO ANCHOR]\n"
        + f"    Regime: {btc_regime.get('regime')} | ADX: {btc_regime.get('adx')} | BTC 24h Change: {btc_24h_pct:+.2f}%\n\n"
        + f"    [ACTIVE POSITIONS - WHALE REVERSAL AUDIT]\n    {active_pos_section}\n\n"
        + "    [PENDING WATCHLIST & LIMIT ORDERS AUDIT (Stage 0 - Review for Invalidation)]\n"
        + "    Format: [id, symbol, action, planned_entry, curr_price, dist_to_entry_pct, thesis, pending_mins, order_id]\n"
        + f"    {pending_watch_section}\n\n"
        + "    [NATIVE BINANCE DERIVATIVES MICROSTRUCTURE]\n"
        + "    Format: [s: symbol, p: price, c: 24h %, atr_1h_pct: 1H ATR%, v_m: volume M$, fr: funding %, oi_m: Open Interest M$, book_ratio: bid/ask depth, whale_ls_ratio: top trader long/short ratio, hi: 24h high, lo: 24h low]\n"
        + f"    {json.dumps(top_candidates)}\n\n"
        + """    INSTITUTIONAL RULES & TRAP PREVENTION:
    1. WHALE LONG DEFENSE & TRAP RULE:
       - If whale_ls_ratio > 2.5, NEVER SHORT. Top institutional accounts are heavily defending support walls.
       - If BTC is red (< -0.5%) and whale_ls_ratio > 1.6, DO NOT LONG.
       - Only short when whale_ls_ratio is balanced (0.8 to 2.2) and 1H RSI is rolling off from swing highs (41.0 to 58.0). Never short the bottom of a drop!
    2. SPOOFING & EXTREME ATR NOISE FILTER:
       - STRICTLY DISQUALIFY any coin with `atr_1h_pct > 2.20` or `atr_1h_pct < 0.40` (extreme 4%-9% ATR coins stop out on candle noise under capped SL).
       - Book_ratio > 2.5 near 24h lows is often fake bid support. Require negative funding and relative strength vs BTC before considering any long.
    3. MOMENTUM SHORTS:
       - When BTC is dumping, identify high OI tokens with positive funding and dropping prices (whales distributing into retail exit liquidity).
    4. RUNNER PROTECTION:
       - Default to `"verdict": "HOLD"` on active positions; never recommend `EXIT`, `REDUCE`, or `MOVE_STOP` on healthy winners below `+1.40%` PnL.
    5. WATCHLIST APPLICABILITY AUDIT:
       - If a pending limit order has order flow or top trader ratios flipping adversely, recommend CANCEL to free the slot. Otherwise, recommend KEEP.
    6. BEARISH BTC PRESSURE RULE:
       - IF `-8.0% <= BTC 24h Change <= -0.8%`: Bearish pressure is active — target LIQUIDATION FLUSH SHORTS where retail/whale longs are trapped (while still obeying Rule 1 above). Never chase shorts if BTC already dumped < -8.0%.
"""
        + """    Respond ONLY in strict JSON:
    {
        "action": "TRADE" | "HOLD",
        "whale_setups": [
            {
                "symbol": "SYMBOL/USDT:USDT",
                "action": "LONG" | "SHORT",
                "movement_probability": 85,
                "whale_pattern": "LIQUIDATION_FLUSH" | "DISTRIBUTION_TRAP" | "GENUINE_ACCUMULATION",
                "orderflow_thesis": "1-sentence technical edge citing OI, funding, and top trader positioning"
            }
        ],
        "active_position_directives": [
            {
                "symbol": "SYMBOL/USDT:USDT",
                "verdict": "HOLD" | "REDUCE" | "EXIT" | "MOVE_STOP" | "TAKE_PARTIAL_PROFIT",
                "reason": "1-sentence explanation"
            }
        ],
        "watchlist_directives": [
            {
                "symbol": "SYMBOL/USDT:USDT",
                "verdict": "KEEP" | "MODIFY" | "CANCEL",
                "reason": "1-sentence explanation"
            }
        ],
        "whale_verdict": "1-sentence summary of institutional positioning"
    }
    """
    )

    try:
        client = get_ai_client()
        if client is None:
            log_event("WARN", "WHALE_SCANNER", "DEEPSEEK_API_KEY is not configured; returning HOLD for whale scan.")
            return {"action": "HOLD", "whale_setups": [], "active_position_directives": [], "watchlist_directives": [], "whale_verdict": "DEEPSEEK_API_KEY not configured"}
        t0 = time.time()
        res = client.chat.completions.create(
            model="deepseek-chat",
            messages=[
                {"role": "system", "content": ANTI_FAKE_SYSTEM_PROMPT},
                {"role": "user", "content": prompt}
            ],
            response_format={"type": "json_object"},
            temperature=0.10,
            timeout=35.0
        )
        duration_ms = (time.time() - t0) * 1000.0
        raw_response = res.choices[0].message.content or "{}"
        parsed = extract_clean_json(raw_response)
        log_ai_interaction("WHALE_RADAR", "BINANCE_MICROSTRUCTURE_WHALE_SCAN", prompt, raw_response, duration_ms)
        return parsed if isinstance(parsed, dict) and parsed else {"action": "HOLD", "whale_setups": [], "active_position_directives": [], "watchlist_directives": [], "whale_verdict": "Empty or invalid JSON"}
    except Exception as e:
        log_event("ERROR", "WHALE_SCANNER", f"AI Whale Scan Error: {e}")
        return {"action": "HOLD", "whale_setups": [], "active_position_directives": [], "watchlist_directives": [], "whale_verdict": f"AI Parsing Error: {e}"}

def analyze_scalp_opportunities_with_ai(market_universe: list, btc_regime: dict, btc_24h_pct: float, capital_info: dict = None, active_positions: list = None, pending_watchlist: list = None, live_news=None) -> dict:
    scalp_fields = (
        "s", "p", "spread_pct", "c",
        "chg_5m_pct", "chg_15m_pct", "vwap", "ema9", "ema20", "ema50",
        "v_m", "rel_vol", "body_pct", "cvd_bias", "completed_candle_sig", "live_candle_sig",
        "failed_breakdown", "failed_breakout", "fast_bull_rev", "fast_bear_rev",
        "book_ratio", "whale_ls_ratio", "rsi_1h", "atr_1h_pct", "fr"
    )
    cap_total = float(capital_info.get("total", 0.0)) if capital_info else float(ACCOUNT_BALANCE_SIMULATED)
    cap_free = float(capital_info.get("free", 0.0)) if capital_info else cap_total
    blocked_syms = _extract_blocked_symbols(active_positions, pending_watchlist)
    coin_risk_map = (live_news.get("coin_risk_map") or {}) if isinstance(live_news, dict) else {}
    btc_15m_trend = str(btc_regime.get("btc_15m_trend") or "NEUTRAL").upper()

    # Zero-Waste Pre-Filter: Send ONLY affordable, non-duplicate, BTC-15m-aligned, relative-strength leaders (pre_quant >= 0.72)
    scored_scalps = []
    btc_reg_label = str(btc_regime.get("regime", "RANGING"))
    for m in market_universe:
        sym = m.get("s", "")
        if not sym or sym in blocked_syms:
            continue
        atr_p = float(m.get("atr_1h_pct", 0.0) or 0.0)
        sp_p = float(m.get("spread_pct", 0.0) or 0.0)
        rv_p = float(m.get("rel_vol", 0.0) or 0.0)
        vol_m = float(m.get("v_m", 0.0) or 0.0)
        if not (vol_m >= 20.0 and rv_p >= 0.65 and 0.45 <= atr_p <= MAX_SCALP_ATR_1H_PCT and sp_p <= 0.08):
            continue
        # Affordability pre-check so small accounts never waste LLM picks on BTC/ETH
        sym_min_not = get_symbol_min_notional(sym)
        est_slot = calculate_dynamic_position_size(0.82, max(0.75, min(1.20, atr_p * 0.78)), balance=cap_total, is_scalp=True)
        if est_slot <= 0 or (sym_min_not * 1.05) > (est_slot * 1.25):
            continue

        is_tf = (m.get("asset_class") == "TRADFI")
        base_coin = sym.split("/")[0].upper()
        has_coin_hazard = bool(coin_risk_map.get(base_coin))
        live_sig = str(m.get("live_candle_sig", ""))
        fast_bull = bool(m.get("fast_bull_rev", False) or m.get("failed_breakdown", False))
        fast_bear = bool(m.get("fast_bear_rev", False) or m.get("failed_breakout", False))

        # Strict BTC 15m Trend Alignment (Walk-Forward Proven: flips -7.84% loser into +11.71% PF 1.65 winner!)
        long_btc_ok = (btc_15m_trend == "BULLISH") or (btc_15m_trend == "NEUTRAL" and fast_bull and btc_24h_pct >= -0.5)
        short_btc_ok = (btc_15m_trend == "BEARISH") or (btc_15m_trend == "NEUTRAL" and fast_bear and btc_24h_pct <= 0.5)

        q_l = 0.10
        if long_btc_ok and not has_coin_hazard and not m.get("failed_breakout") and not m.get("fast_bear_rev") and live_sig != "LIVE_BEARISH_EXPANSION":
            q_l = calculate_objective_quant_score("LONG", m["rsi_1h"], m["rsi_4h"], btc_reg_label, vol_m, m["fr"], m["c"], btc_24h_pct, m["book_ratio"], is_tradfi=is_tf, strat_mode="SCALP", is_scalp=True, cand_telemetry=m)
        q_s = 0.10
        if short_btc_ok and not m.get("failed_breakdown") and not m.get("fast_bull_rev") and live_sig != "LIVE_BULLISH_EXPANSION":
            q_s = calculate_objective_quant_score("SHORT", m["rsi_1h"], m["rsi_4h"], btc_reg_label, vol_m, m["fr"], m["c"], btc_24h_pct, m["book_ratio"], is_tradfi=is_tf, strat_mode="SCALP", is_scalp=True, cand_telemetry=m)

        best_q, best_side = (q_l, "LONG") if q_l >= q_s else (q_s, "SHORT")
        if best_q >= 0.72:
            liq_tier = 1 if vol_m >= 80.0 else 0
            scored_scalps.append((best_q, liq_tier, rv_p, vol_m, best_side, m))

    scored_scalps.sort(key=lambda t: (t[0], t[1], t[2], t[3]), reverse=True)
    scalp_pool = scored_scalps[:6]

    top_scalp_candidates = []
    for best_q, _, _, _, best_side, m in scalp_pool:
        entry_d = {k: m[k] for k in scalp_fields if k in m}
        px = float(m.get("p") or 0.0)
        e20 = float(m.get("ema20") or px)
        hi24 = float(m.get("hi") or px)
        lo24 = float(m.get("lo") or px)
        entry_d["rs_vs_btc"] = round(float(m.get("c", 0.0)) - btc_24h_pct, 2)
        entry_d["ema20_dist_pct"] = round(((px - e20) / e20) * 100.0, 2) if e20 > 0 else 0.0
        entry_d["room_to_24h_hi_pct"] = round(((hi24 - px) / px) * 100.0, 2) if px > 0 else 0.0
        entry_d["room_to_24h_lo_pct"] = round(((px - lo24) / px) * 100.0, 2) if px > 0 else 0.0
        entry_d["pre_quant"] = round(best_q, 2)
        entry_d["best_side"] = best_side
        top_scalp_candidates.append(entry_d)

    # Zero-Token Fast Hold: if zero affordable, BTC-aligned, relative-strength leaders qualified, skip LLM call entirely!
    if not top_scalp_candidates:
        return {"action": "HOLD", "scalp_setups": [], "scalp_verdict": f"No affordable Binance perps passed strict BTC-15m ({btc_15m_trend}) + Relative-Strength scalp qualification (pre_quant >= 0.72)."}

    scan_mins = max(1, int(SCAN_INTERVAL_SECONDS // 60))
    min_scalp_prob = int(max(SCALP_MIN_PROBABILITY, 75.0))
    news_brief = format_news_intel_for_prompt(live_news)

    prompt = (
        f"You are the High-Frequency Small-Win SCALP Profit Selector for {BOT_NAME} ({scan_mins}-minute pullback cycle).\n\n"
        + "PROVEN EXECUTION MODEL (+1.05R / +1.80R | ~61% WR | PF 1.65 on live Binance 15m data):\n"
        + "- Maker Pullback LIMIT entry (`0.20%-0.38%` retrace, `0.02%` maker fee, 30m TTL) -> SL `0.75%-1.20%` -> Fast TP1 `+1.05R` (`70%` or `100%` bank) -> TP2 `+1.80R` (`30%` runner at BE).\n"
        + "- ALL candidates below ALREADY passed Python's hard gates: account affordability (`min_notional`), BTC 15m trend alignment (`btc_15m_trend=" + btc_15m_trend + "`), Relative Strength vs BTC (`rs_vs_btc`), ATR (`0.45%-1.60%`), spread (`<=0.08%`), anti-bottom/anti-top RSI (`42-61` LONG / `42-58` SHORT), CVD, EMA alignment, and coin-news hazard filter.\n\n"
        + "3-PILLAR PROFIT SELECTION RULES (Select the top 1 to 2 highest-expectancy setups):\n"
        + "1. LEADER MOMENTUM (`rs_vs_btc`): Rank highest the coins clearly outperforming BTC on LONGs (`rs_vs_btc > 0`) or underperforming BTC on SHORTs (`rs_vs_btc < 0`) with deep liquidity (`v_m >= 50M`).\n"
        + "2. CLEAN PULLBACK ROOM: Prefer price near EMA9/EMA20/VWAP (`|ema20_dist_pct| <= 0.80%`) with clean room to TP1 (`room_to_24h_hi_pct >= 0.7%` for LONG, `room_to_24h_lo_pct >= 0.7%` for SHORT) and steady 15m drive (`0.05% <= |chg_15m_pct| <= 0.65%`).\n"
        + "3. ORDERFLOW & NEWS CHECK: Prefer aligned `cvd_bias` + supportive `book_ratio` + favorable funding (`fr`). IGNORE routine Fed/tariff anticipation chatter on X/CNN/BBC — ONLY veto for news on a fresh (<=3h) `SYSTEMIC_SHOCK` actively moving BTC against the trade.\n"
        + "4. OUTPUT DISCIPLINE: Action MUST match `best_side`. Assign honest `scalp_probability` (`76-92`, must be >= " + str(min_scalp_prob) + "). Only return `HOLD` if EVERY candidate is trapped right against 24h ceiling/floor or facing an active `SYSTEMIC_SHOCK`.\n"
        + "5. MANDATORY CITATIONS: `scalp_thesis` MUST cite exact `atr_1h_pct`, `rsi_1h`, `rs_vs_btc`, `chg_15m_pct`, and `cvd_bias`.\n\n"
        + f"[ACCOUNT] Balance: ${cap_total:.2f} | Free Margin: ${cap_free:.2f}\n"
        + f"[BTC LIVE ANCHOR] BTC_24h={btc_24h_pct:+.2f}% | BTC_15m_Trend={btc_15m_trend} | {json.dumps(btc_regime)}\n"
        + f"[ONLINE NEWS SHIELD (X, CNN, BBC & CRYPTO — VETO ONLY ON ACTIVE SHOCKS, IGNORE ROUTINE CHATTER)]\n{news_brief}\n"
        + f"[EXECUTABLE PRE-QUALIFIED SCALP LEADERS (Top {len(top_scalp_candidates)} affordable Binance Crypto Perps)]\n"
        + f"{json.dumps(top_scalp_candidates)}\n\n"
        + """Respond ONLY in strict JSON:
{
    "action": "TRADE" | "HOLD",
    "scalp_setups": [
        {
            "symbol": "SYMBOL/USDT:USDT",
            "action": "LONG" | "SHORT",
            "scalp_probability": 82,
            "expected_profit_potential": "VERY_HIGH" | "HIGH",
            "scalp_type": "EMA_PULLBACK" | "ORDERBOOK_IMBALANCE" | "LIQUIDITY_SWEEP",
            "trade_speed": "SCALP TRADE",
            "coin_trend": "SCALP_SNIPER",
            "scalp_thesis": "1-sentence SCALP thesis citing exact atr_1h_pct, rsi_1h, rs_vs_btc, chg_15m_pct, and cvd_bias"
        }
    ],
    "scalp_verdict": "1-sentence summary of current 5m-15m pullback profit leaders"
}"""
    )

    try:
        client = get_ai_client()
        if client is None:
            log_event("WARN", "SCALP_SCANNER", "DEEPSEEK_API_KEY is not configured; returning HOLD for scalp scan.")
            return {"action": "HOLD", "scalp_setups": [], "scalp_verdict": "DEEPSEEK_API_KEY not configured"}
        t0 = time.time()
        res = client.chat.completions.create(
            model="deepseek-chat",
            messages=[
                {"role": "system", "content": ANTI_FAKE_SYSTEM_PROMPT},
                {"role": "user", "content": prompt}
            ],
            response_format={"type": "json_object"},
            temperature=0.05,
            timeout=35.0
        )
        duration_ms = (time.time() - t0) * 1000.0
        raw_response = res.choices[0].message.content or "{}"
        parsed = extract_clean_json(raw_response)
        log_ai_interaction("SCALP_SNIPER", "HIGH_SPEED_SCALP_SCAN", prompt, raw_response, duration_ms)
        return parsed if isinstance(parsed, dict) and parsed else {"action": "HOLD", "scalp_setups": [], "scalp_verdict": "Empty or invalid JSON returned"}
    except Exception as e:
        log_event("ERROR", "SCALP_SCANNER", f"AI Scalp Scan Error: {e}")
        return {"action": "HOLD", "scalp_setups": [], "scalp_verdict": f"AI Parsing Error: {e}"}

# ==============================================================================
# PIPELINES
# ==============================================================================

async def execute_unified_hourly_discovery_pipeline(context: ContextTypes.DEFAULT_TYPE = None, is_manual_scan: bool = False, scan_type: str = "ALL"):
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if not is_scanning_enabled():
        return

    with get_db_connection() as conn:
        c = conn.cursor()
        c.execute("SELECT value FROM bot_state WHERE key = 'eval_running'")
        row = c.fetchone()
        if row and row["value"] == "1":
            log_event("INFO", "SCANNER", "Evaluation currently in progress. Skipping duplicate trigger.")
            return
        conn.execute("UPDATE bot_state SET value = '1' WHERE key = 'eval_running'")

    t_start = time.time()
    try:
        # 1. Reconcile & Auto-Sync Live Binance Positions BEFORE checking slot capacity
        if TRADING_MODE in ("LIVE", "TESTNET"):
            try:
                live_positions = await asyncio.to_thread(exchange.fetch_positions)
                open_live_symbols = set()
                for lp in live_positions:
                    contracts = abs(float(lp.get("contracts") or 0.0))
                    if contracts > 0:
                        raw_sym = lp.get("symbol", "")
                        open_live_symbols.add(raw_sym)
                        b_side = str(lp.get("side", "long")).upper()
                        entry_px = float(lp.get("entryPrice") or lp.get("markPrice") or 0.0)
                        pos_notional = float(lp.get("notional") or (contracts * entry_px))
                        
                        # Check if already present in database
                        with get_db_connection() as c_check:
                            c_cur = c_check.cursor()
                            c_cur.execute("SELECT id, status, stage FROM watched_signals WHERE symbol = ? AND status = 'WATCHING'", (raw_sym,))
                            existing_row = c_cur.fetchone()
                            if not existing_row:
                                # Auto-import manual or external Binance trade into bot tracking and attach protective SL/TP brackets
                                est_sl = round(entry_px * 0.990, 6) if b_side == "LONG" else round(entry_px * 1.010, 6)
                                est_t1 = round(entry_px * 1.011, 6) if b_side == "LONG" else round(entry_px * 0.989, 6)
                                est_t2 = round(entry_px * 1.020, 6) if b_side == "LONG" else round(entry_px * 0.980, 6)
                                est_t3 = round(entry_px * 1.030, 6) if b_side == "LONG" else round(entry_px * 0.970, 6)
                                sync_brackets = await asyncio.to_thread(
                                    place_binance_tp_sl_brackets, raw_sym, b_side, contracts, est_sl, est_t1, est_t2, est_t3
                                )
                                c_check.execute("""
                                    INSERT INTO watched_signals
                                    (symbol, action, entry_limit, initial_sl, current_sl, target_1, target_2, target_3,
                                     position_size_usd, stage, highest_favorable_price, status, remaining_ratio, partial_realized_pnl, confidence, trade_speed,
                                     coin_trend, strategic_thesis, movement_tag, binance_entry_order_id, binance_sl_order_id, binance_tp1_id, binance_tp2_id, binance_tp3_id,
                                     executed_qty, trading_mode, timestamp, last_updated)
                                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, 'WATCHING', 1.0, 0.0, 0.90, 'FAST TRADE', 'BINANCE_SYNC', 'Auto-synced from active Binance position', '🔄 BINANCE_SYNC', '', ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                                    ON CONFLICT(symbol) DO UPDATE SET
                                        action = excluded.action,
                                        status = 'WATCHING', stage = 1, executed_qty = excluded.executed_qty,
                                        entry_limit = excluded.entry_limit, initial_sl = excluded.initial_sl, current_sl = excluded.current_sl,
                                        target_1 = excluded.target_1, target_2 = excluded.target_2, target_3 = excluded.target_3,
                                        highest_favorable_price = excluded.entry_limit,
                                        binance_entry_order_id = '',
                                        binance_sl_order_id = excluded.binance_sl_order_id,
                                        binance_tp1_id = excluded.binance_tp1_id,
                                        binance_tp2_id = excluded.binance_tp2_id,
                                        binance_tp3_id = excluded.binance_tp3_id,
                                        remaining_ratio = 1.0, partial_realized_pnl = 0.0,
                                        movement_tag = '🔄 BINANCE_SYNC', timestamp = CURRENT_TIMESTAMP, last_updated = CURRENT_TIMESTAMP
                                """, (
                                    raw_sym, b_side, entry_px, est_sl, est_sl, est_t1, est_t2, est_t3,
                                    pos_notional, entry_px,
                                    sync_brackets["sl_id"], sync_brackets["tp1_id"], sync_brackets["tp2_id"], sync_brackets["tp3_id"],
                                    contracts, TRADING_MODE
                                ))
                                log_event("INFO", "BINANCE_SYNC", f"Auto-synced open Binance {b_side} position on {raw_sym}: {contracts} contracts (${pos_notional:.1f}) with SL/TP brackets.")

                # Reconcile any WATCHING rows whose positions are now closed (0 contracts) on Binance, or stale Stage 0 rows in MARKET mode
                with get_db_connection() as c_reconcile:
                    c_cur = c_reconcile.cursor()
                    c_cur.execute("SELECT id, symbol, stage, action, entry_limit, current_sl, partial_realized_pnl, remaining_ratio FROM watched_signals WHERE status = 'WATCHING'")
                    for db_pos in c_cur.fetchall():
                        b_sym = bridge_symbol_formats(db_pos["symbol"])["ccxt"]
                        if db_pos["symbol"] not in open_live_symbols and b_sym not in open_live_symbols:
                            if int(db_pos["stage"] or 0) >= 1 or (TRADE_ENTRY_TYPE == "MARKET" and SCALP_ENTRY_TYPE == "MARKET"):
                                c_reconcile.execute("""
                                    UPDATE watched_signals
                                    SET status = 'COMPLETED', remaining_ratio = 0.0, exit_reason = 'EXCHANGE_CLOSED_SYNC',
                                        binance_sl_order_id = '', binance_tp1_id = '', binance_tp2_id = '', binance_tp3_id = '',
                                        last_updated = CURRENT_TIMESTAMP
                                    WHERE id = ?
                                """, (db_pos["id"],))
                                log_event("INFO", "BINANCE_SYNC", f"Freed slot {db_pos['symbol']} (not open on Binance).")
            except Exception as e_pos:
                if "-2015" in str(e_pos):
                    ip_addr = await asyncio.to_thread(get_outbound_ip_sync)
                    log_event("ERROR", "BINANCE_AUTH", f"Binance -2015 Auth Error on fetch_positions: Whitelist Server IP [{ip_addr}] in Binance API Management & enable 'Enable Futures'.")
                else:
                    log_event("WARN", "BINANCE_SYNC", f"Live position sync warning: {e_pos}")

        watched_cnt, daily_cnt = count_active_and_daily_trades()
        
        if watched_cnt >= MAX_CONCURRENT_POSITIONS:
            log_event("INFO", "SCANNER", f"Watched slots full ({watched_cnt}/{MAX_CONCURRENT_POSITIONS}). Standing aside.")
            return

        if daily_cnt >= MAX_DAILY_TRADES:
            log_event("INFO", "SCANNER", f"Daily trade limit reached ({daily_cnt}/{MAX_DAILY_TRADES} in 24h). Standing aside.")
            return

        prune_old_logs()

        daily_loss = check_rolling_24h_drawdown()
        if daily_loss <= MAX_24H_LOSS_THRESHOLD:
            trigger_circuit_breaker(hours=4)
            log_event("WARN", "SCANNER", f"24h drawdown floor reached ({daily_loss:.2f}% <= {MAX_24H_LOSS_THRESHOLD}%). Circuit breaker engaged for 4 hours.")
            return

        # 2. Fetch Current Capital & Dynamic Balance (Never fabricate $10k fallback in LIVE/TESTNET)
        capital_info = fetch_current_account_capital()
        account_balance = float(capital_info.get("total") or 0.0)
        log_event("INFO", "CAPITAL", f"Current Capital Checked: ${account_balance:.2f} USD ({capital_info.get('mode', TRADING_MODE)})")
        if account_balance <= 0.0:
            log_event("ERROR", "CAPITAL", "Account balance is $0.00 or unavailable from exchange. Aborting scan rather than sizing from fake capital.")
            if is_manual_scan and chat_id and context:
                try:
                    await context.bot.send_message(chat_id=int(chat_id), text="⚠️ <b>Scan Aborted:</b> Account balance is $0.00 or unavailable from Binance.", parse_mode="HTML")
                except Exception:
                    pass
            return

        active_positions_payload = []
        pending_watchlist_payload = []
        with get_db_connection() as conn:
            c = conn.cursor()
            c.execute("SELECT * FROM watched_signals WHERE status = 'WATCHING'")
            all_watched_rows = c.fetchall()
            for r in all_watched_rows:
                sym = r["symbol"]
                act = r["action"]
                entry = float(r["entry_limit"] or 0.0)
                sl = float(r["current_sl"] or 0.0)
                stage_val = int(r["stage"] or 0)
                curr_price = await asyncio.to_thread(fetch_real_perp_market_price, sym)
                created_at = parse_database_timestamp(r["timestamp"])
                mins_elapsed = round((utc_now() - created_at).total_seconds() / 60.0, 1)

                if stage_val >= 1:
                    try:
                        high_fav = float(r["highest_favorable_price"] or entry)
                    except (ValueError, TypeError):
                        high_fav = entry
                    if curr_price > 0 and entry > 0:
                        pnl_pct = ((curr_price - entry) / entry * 100.0) if act == "LONG" else ((entry - curr_price) / entry * 100.0)
                        peak_gain = ((high_fav - entry) / entry * 100.0) if act == "LONG" else ((entry - high_fav) / entry * 100.0)
                        pullback = ((high_fav - curr_price) / high_fav * 100.0) if act == "LONG" else ((curr_price - high_fav) / high_fav * 100.0)
                        active_positions_payload.append({
                            "id": r["id"],
                            "symbol": sym,
                            "action": act,
                            "trade_speed": r["trade_speed"] or "FAST TRADE",
                            "entry": entry,
                            "current_sl": sl,
                            "curr_price": curr_price,
                            "pnl_pct": round(pnl_pct, 2),
                            "peak_gain_pct": round(peak_gain, 2),
                            "pullback_from_peak": round(pullback, 2),
                            "sl_order_id": str(r["binance_sl_order_id"] or ""),
                            "tp1_order_id": str(dict(r).get("binance_tp1_id", "") or ""),
                            "executed_qty": float(r["executed_qty"] or 0.0),
                            "remaining_ratio": float(dict(r).get("remaining_ratio", 1.0) or 1.0),
                            "partial_realized_pnl": float(dict(r).get("partial_realized_pnl", 0.0) or 0.0)
                        })
                else:
                    dist_pct = round(abs(curr_price - entry) / entry * 100.0, 2) if entry > 0 else 0.0
                    pending_watchlist_payload.append({
                        "id": r["id"],
                        "symbol": sym,
                        "action": act,
                        "trade_speed": r["trade_speed"] or "FAST TRADE",
                        "planned_entry": entry,
                        "curr_price": curr_price,
                        "dist_to_entry_pct": dist_pct,
                        "thesis": r["strategic_thesis"] or "",
                        "pending_mins": mins_elapsed,
                        "order_id": str(r["binance_entry_order_id"] or "")
                    })

        # 3. Market Data Ingestion
        def _safe_fetch_btc_ticker():
            try:
                return public_exchange.fetch_ticker("BTC/USDT:USDT")
            except Exception as e_t:
                log_event("WARN", "BTC_TICKER", f"BTC ticker fetch warning: {e_t}")
                return {"percentage": 0.0}

        btc_candles_task = asyncio.to_thread(fetch_candles, "BTC/USDT:USDT", "1h", 100)
        btc_4h_task = asyncio.to_thread(fetch_candles, "BTC/USDT:USDT", "4h", 60)
        btc_ticker_task = asyncio.to_thread(_safe_fetch_btc_ticker)
        news_task = fetch_live_world_and_crypto_news()
        tickers_task = fetch_full_market_universe_tickers()

        btc_candles, btc_4h_candles, btc_ticker, news_intel, market_universe = await asyncio.gather(
            btc_candles_task, btc_4h_task, btc_ticker_task, news_task, tickers_task
        )
        live_news = format_news_intel_for_prompt(news_intel)
        if isinstance(news_intel, dict) and (news_intel.get("risk_level") != "NORMAL" or news_intel.get("coin_risk_map")):
            sc = news_intel.get("source_counts") or {}
            log_event(
                "INFO", "NEWS_SHIELD",
                f"Risk={news_intel.get('risk_level')} | Bias={news_intel.get('macro_bias')} | "
                f"Sources(X={sc.get('X',0)}, CNN={sc.get('CNN',0)}, BBC={sc.get('BBC',0)}, CRYPTO={sc.get('CRYPTO',0)}) | "
                f"CoinHazards={list((news_intel.get('coin_risk_map') or {}).keys())}"
            )

        if not market_universe:
            log_event("WARN", "PROFIT_ENGINE", "No verified real-data market candidates returned from Binance. Standing aside.")
            if is_manual_scan and chat_id and context:
                try:
                    await context.bot.send_message(chat_id=int(chat_id), text="⚠️ <b>Scan Aborted:</b> No verified live market candidates returned from Binance.", parse_mode="HTML")
                except Exception:
                    pass
            return

        btc_regime = calculate_adx_regime(btc_candles) if btc_candles else {"regime": "INSUFFICIENT_DATA", "adx": 0.0}
        btc_24h_pct = float(btc_ticker.get("percentage") or 0.0)
        if btc_candles and len(btc_candles) >= 5:
            btc_1h_chg = round((btc_candles[-1]["close"] - btc_candles[-2]["close"]) / btc_candles[-2]["close"] * 100.0, 2) if btc_candles[-2]["close"] > 0 else 0.0
            btc_regime["chg_1h_pct"] = btc_1h_chg
        if btc_4h_candles and len(btc_4h_candles) >= 2:
            btc_4h_chg = round((btc_4h_candles[-1]["close"] - btc_4h_candles[-2]["close"]) / btc_4h_candles[-2]["close"] * 100.0, 2) if btc_4h_candles[-2]["close"] > 0 else 0.0
            btc_regime["chg_4h_pct"] = btc_4h_chg
            btc_regime["bias_4h"] = "BULLISH" if btc_4h_chg > 0.25 else ("BEARISH" if btc_4h_chg < -0.25 else "NEUTRAL")
        btc_cand_tel = next((m for m in market_universe if m["s"] == "BTC/USDT:USDT"), None)
        btc_15m_trend = "NEUTRAL"
        if btc_cand_tel:
            btc_regime["chg_15m_pct"] = btc_cand_tel.get("chg_15m_pct", 0.0)
            btc_regime["chg_5m_pct"] = btc_cand_tel.get("chg_5m_pct", 0.0)
            btc_regime["completed_candle_sig"] = btc_cand_tel.get("completed_candle_sig", "NEUTRAL")
            btc_regime["live_candle_sig"] = btc_cand_tel.get("live_candle_sig", "FORMING_NEUTRAL")
            bp = float(btc_cand_tel.get("p") or 0.0)
            be20 = float(btc_cand_tel.get("ema20") or 0.0)
            be50 = float(btc_cand_tel.get("ema50") or 0.0)
            if bp > 0 and be20 > 0 and be50 > 0:
                if bp >= be20 and be20 >= be50 * 0.999:
                    btc_15m_trend = "BULLISH"
                elif bp <= be20 and be20 <= be50 * 1.001:
                    btc_15m_trend = "BEARISH"
            btc_regime["btc_15m_trend"] = btc_15m_trend

        previous_regime = "UNCERTAIN"
        with get_db_connection() as conn:
            c = conn.cursor()
            c.execute("SELECT value FROM bot_state WHERE key = 'last_market_regime'")
            r_reg = c.fetchone()
            if r_reg and r_reg["value"]:
                previous_regime = str(r_reg["value"])

        # 4. Concurrently Run Required AI Prompts (Divided Swing/Macro vs Scalp; skip unused modes)
        async def _noop_ai(default_payload):
            return default_payload

        macro_task = (
            asyncio.to_thread(
                analyze_macro_universe_with_ai,
                market_universe, news_intel, btc_regime, btc_24h_pct, capital_info, active_positions_payload, pending_watchlist_payload, previous_regime
            )
            if scan_type in ("ALL", "MACRO")
            else _noop_ai({"action": "HOLD", "selected_setups": [], "active_position_directives": [], "watchlist_directives": [], "macro_verdict": "Skipped for targeted scan."})
        )
        whale_task = (
            asyncio.to_thread(
                analyze_whale_microstructure_with_ai,
                market_universe, btc_regime, btc_24h_pct, capital_info, active_positions_payload, pending_watchlist_payload
            )
            if (ENABLE_WHALE_SIGNALS or scan_type == "WHALE")
            else _noop_ai({"action": "HOLD", "whale_setups": [], "active_position_directives": [], "watchlist_directives": [], "whale_verdict": "Whale setups frozen."})
        )
        scalp_task = (
            asyncio.to_thread(
                analyze_scalp_opportunities_with_ai,
                market_universe, btc_regime, btc_24h_pct, capital_info, active_positions_payload, pending_watchlist_payload, news_intel
            )
            if scan_type in ("ALL", "SCALP")
            else _noop_ai({"action": "HOLD", "scalp_setups": [], "scalp_verdict": "Skipped for targeted scan."})
        )

        macro_decision, whale_decision, scalp_decision = await asyncio.gather(macro_task, whale_task, scalp_task)

        # 5. Market Regime Logging & Anti-Anchoring State Persistence
        regime_str = btc_regime.get("regime", "RANGING")
        raw_regime_info = macro_decision.get("market_regime")
        market_regime_info = raw_regime_info if isinstance(raw_regime_info, dict) else {}
        reg_name = regime_str
        new_long_allowed = True
        new_short_allowed = True
        if market_regime_info:
            reg_name = market_regime_info.get("classification") or regime_str
            reg_conf = float(market_regime_info.get("confidence") or 0.85)
            reg_ev = str(market_regime_info.get("evidence") or "")
            htf_bias = str(market_regime_info.get("higher_timeframe_bias") or "NEUTRAL")
            imm_mom = str(market_regime_info.get("immediate_momentum") or "NEUTRAL")
            if isinstance(market_regime_info.get("new_long_allowed"), bool):
                new_long_allowed = market_regime_info.get("new_long_allowed")
            if isinstance(market_regime_info.get("new_short_allowed"), bool):
                new_short_allowed = market_regime_info.get("new_short_allowed")
            with get_db_connection() as conn:
                conn.execute(
                    "INSERT INTO bot_state (key, value) VALUES ('last_market_regime', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (reg_name,)
                )
            log_event(
                "INFO", "AI_REGIME",
                f"Institutional Market Regime: {reg_name} (Prev: {previous_regime} | HTF: {htf_bias} | Immediate: {imm_mom} | Conf: {reg_conf:.2f}). Evidence: {reg_ev}"
            )

        # 6. Apply AI Watchlist Applicability Directives (Stage 0 Audit - Deduplicated by Symbol)
        all_watchlist_directives = (
            (macro_decision.get("watchlist_directives") or []) +
            (whale_decision.get("watchlist_directives") or [])
        )
        processed_watch_syms = set()

        for w_dir in all_watchlist_directives:
            if not isinstance(w_dir, dict):
                continue
            w_sym = w_dir.get("symbol")
            w_verdict = str(w_dir.get("verdict") or "KEEP").upper()
            w_reason = w_dir.get("reason", "")
            if not w_sym or w_sym in processed_watch_syms or w_verdict not in ("CANCEL", "CANCEL_INVALID"):
                continue
            processed_watch_syms.add(w_sym)

            match_pending = next((p for p in pending_watchlist_payload if p["symbol"] == w_sym), None)
            if not match_pending:
                continue

            # Cancel pending limit order on Binance
            if match_pending["order_id"]:
                await asyncio.to_thread(cancel_binance_order, match_pending["symbol"], match_pending["order_id"])

            with get_db_connection() as conn:
                conn.execute("""
                    UPDATE watched_signals 
                    SET status = 'INVALIDATED', realized_pnl = 0.0, movement_tag = '🚫 AI_PURGED_INVALID', last_updated = CURRENT_TIMESTAMP 
                    WHERE id = ?
                """, (match_pending["id"],))

            log_event("INFO", "AI_WATCHLIST", f"Pending setup {w_sym} cancelled by AI audit ({w_verdict}): {w_reason}")
            if chat_id and context:
                msg = (
                    f"🚫 <b>WATCHLIST AUDIT: SETUP CANCELLED</b>\n\n"
                    f"• <b>Contract:</b> <code>{match_pending['symbol']}</code> ({match_pending['action']})\n"
                    f"• <b>Planned Entry:</b> ${match_pending['planned_entry']:.6f} (Mark: ${match_pending['curr_price']:.6f})\n"
                    f"• <b>AI Verdict:</b> <i>{html.escape(w_reason)}</i>\n"
                    f"🤖 <b>Cancelled pending order on Binance. Slot freed for higher EV setups.</b>"
                )
                try:
                    await context.bot.send_message(chat_id=int(chat_id), text=msg, parse_mode="HTML")
                except Exception:
                    pass

        # 7. Apply Institutional Position Defense Directives (Deduplicated by Symbol)
        all_reversal_directives = (
            (macro_decision.get("active_position_directives") or []) +
            (whale_decision.get("active_position_directives") or [])
        )
        processed_pos_syms = set()

        for directive in all_reversal_directives:
            if not isinstance(directive, dict):
                continue
            d_sym = directive.get("symbol")
            d_verdict = str(directive.get("verdict") or "HOLD").upper()
            d_reason = directive.get("reason", "")
            if not d_sym or d_verdict == "HOLD" or d_sym in processed_pos_syms:
                continue

            match_pos = next((p for p in active_positions_payload if p["symbol"] == d_sym), None)
            if not match_pos:
                continue
            processed_pos_syms.add(d_sym)

            # EXIT / HARVEST_NOW: Never clip healthy green runners below +1.80% — only exit on real runner protection (>= +1.80%) or severe underwater thesis collapse
            if d_verdict in ("EXIT", "HARVEST_NOW"):
                is_runner_harvest = match_pos["pnl_pct"] >= 1.80
                is_severe_invalidation = (match_pos["pnl_pct"] <= -0.25 and any(k in d_reason.upper() for k in ["SHOCK", "INVALID", "COLLAPSE"]))
                if is_runner_harvest or is_severe_invalidation:
                    for oid in (match_pos.get("sl_order_id"), match_pos.get("tp1_order_id")):
                        if oid:
                            await asyncio.to_thread(cancel_binance_order, match_pos["symbol"], oid)
                    # Also cancel any tp2/tp3 orders stored in DB
                    with get_db_connection() as c_tp:
                        tp_row = c_tp.execute("SELECT binance_tp2_id, binance_tp3_id FROM watched_signals WHERE id = ?", (match_pos["id"],)).fetchone()
                    if tp_row:
                        for tp_oid in (tp_row["binance_tp2_id"], tp_row["binance_tp3_id"]):
                            if tp_oid:
                                await asyncio.to_thread(cancel_binance_order, match_pos["symbol"], tp_oid)
                    if TRADING_MODE in ("LIVE", "TESTNET"):
                        close_qty = float(match_pos["executed_qty"] or 0.0)
                        if close_qty > 0:
                            await asyncio.to_thread(emergency_binance_market_close, match_pos["symbol"], match_pos["action"], close_qty)

                    net_leg_pnl = match_pos["pnl_pct"] - ROUND_TRIP_FEE_PCT
                    final_pnl = round(match_pos["partial_realized_pnl"] + (match_pos["remaining_ratio"] * net_leg_pnl), 2)
                    with get_db_connection() as conn:
                        conn.execute("UPDATE watched_signals SET status = 'COMPLETED', realized_pnl = ?, remaining_ratio = 0.0, exit_reason = 'AI_DEFENSE_EXIT', movement_tag = '🎯 AI_DEFENSE_EXIT', binance_sl_order_id = '', binance_tp1_id = '', binance_tp2_id = '', binance_tp3_id = '', last_updated = CURRENT_TIMESTAMP WHERE id = ?", (final_pnl, match_pos["id"]))

                    log_event("INFO", "AI_DEFENSE", f"Position exited on {d_sym} ({d_verdict}): {final_pnl:+.2f}% net. Reason: {d_reason}")
                    if chat_id and context:
                        msg = (
                            f"🛡️ <b>AI DEFENSE: POSITION EXIT ({d_verdict})</b>\n\n"
                            f"• <b>Contract:</b> <code>{match_pos['symbol']}</code> ({match_pos['action']})\n"
                            f"• <b>Exit Mark:</b> ${match_pos['curr_price']:.6f} (<code>{net_leg_pnl:+.2f}% net</code>)\n"
                            f"• <b>Total Realized Trade PnL:</b> <code>{final_pnl:+.2f}%</code>\n"
                            f"• <b>AI Diagnostic:</b> <i>{html.escape(d_reason)}</i>\n"
                            f"🤖 <b>Closed immediately on Binance to defend capital.</b>"
                        )
                        try:
                            await context.bot.send_message(chat_id=int(chat_id), text=msg, parse_mode="HTML")
                        except Exception:
                            pass

            # REDUCE / TAKE_PARTIAL_PROFIT: Only bank 50% partial profits once trade reaches real TP1 territory (>= +1.50%), never at +0.45%
            elif d_verdict in ("REDUCE", "TAKE_PARTIAL_PROFIT") and match_pos["pnl_pct"] >= 1.50 and match_pos["remaining_ratio"] > 0.50:
                current_qty = float(match_pos["executed_qty"] or 0.0)
                min_lot = get_symbol_min_qty(match_pos["symbol"])
                reduce_qty = safe_amount_to_precision(match_pos["symbol"], current_qty * 0.50) if current_qty > 0 else 0.0
                rem_qty = max(0.0, round(current_qty - reduce_qty, 8))
                if TRADING_MODE in ("LIVE", "TESTNET") and (current_qty <= 0 or rem_qty < min_lot):
                    log_event("INFO", "AI_DEFENSE", f"Skipped partial reduce on {d_sym}: remaining qty {rem_qty} below min lot {min_lot}.")
                    continue
                if reduce_qty > 0 and TRADING_MODE in ("LIVE", "TESTNET"):
                    await asyncio.to_thread(emergency_binance_market_close, match_pos["symbol"], match_pos["action"], reduce_qty)

                closed_orig_fraction = round(match_pos["remaining_ratio"] * 0.50, 4)
                net_partial_pnl = match_pos["pnl_pct"] - ROUND_TRIP_FEE_PCT
                accrued_pnl = round(match_pos["partial_realized_pnl"] + (closed_orig_fraction * net_partial_pnl), 4)
                new_remaining = round(max(0.0, match_pos["remaining_ratio"] - closed_orig_fraction), 4)

                be_sl = round(match_pos["entry"] * 1.0020, 6) if match_pos["action"] == "LONG" else round(match_pos["entry"] * 0.9980, 6)
                with get_db_connection() as c_tp:
                    tp_row = c_tp.execute("SELECT target_1, target_2, target_3, binance_tp1_id, binance_tp2_id, binance_tp3_id FROM watched_signals WHERE id = ?", (match_pos["id"],)).fetchone()
                for oid in (match_pos["sl_order_id"], tp_row["binance_tp1_id"] if tp_row else "", tp_row["binance_tp2_id"] if tp_row else "", tp_row["binance_tp3_id"] if tp_row else ""):
                    if oid:
                        await asyncio.to_thread(cancel_binance_order, match_pos["symbol"], oid)

                new_sl_id = ""
                new_tp2_id = ""
                new_tp3_id = ""
                if rem_qty > 0 and TRADING_MODE in ("LIVE", "TESTNET"):
                    new_sl_id = await asyncio.to_thread(place_binance_stop_loss, match_pos["symbol"], match_pos["action"], rem_qty, be_sl)
                    if tp_row:
                        q_half = safe_amount_to_precision(match_pos["symbol"], rem_qty * 0.50)
                        q_tail = max(0.0, round(rem_qty - q_half, 8))
                        if float(tp_row["target_2"] or 0) > 0 and q_half >= min_lot:
                            new_tp2_id = await asyncio.to_thread(place_binance_take_profit, match_pos["symbol"], match_pos["action"], q_half, float(tp_row["target_2"]))
                        if float(tp_row["target_3"] or 0) > 0 and q_tail >= min_lot:
                            new_tp3_id = await asyncio.to_thread(place_binance_take_profit, match_pos["symbol"], match_pos["action"], q_tail, float(tp_row["target_3"]))

                with get_db_connection() as conn:
                    conn.execute("""
                        UPDATE watched_signals 
                        SET executed_qty = ?, remaining_ratio = ?, partial_realized_pnl = ?, current_sl = ?, binance_sl_order_id = ?,
                            binance_tp1_id = '', binance_tp2_id = ?, binance_tp3_id = ?,
                            movement_tag = '💰 AI_PARTIAL_HARVEST', last_updated = CURRENT_TIMESTAMP 
                        WHERE id = ? AND status = 'WATCHING'
                    """, (rem_qty, new_remaining, accrued_pnl, be_sl, new_sl_id, new_tp2_id, new_tp3_id, match_pos["id"]))

                log_event("INFO", "AI_DEFENSE", f"Partial 50% harvested on {d_sym} ({d_verdict}): {net_partial_pnl:+.2f}%. Remaining: {new_remaining*100:.0f}%. Reason: {d_reason}")
                if chat_id and context:
                    msg = (
                        f"💰 <b>AI PROFIT BANK: PARTIAL HARVEST ({d_verdict})</b>\n\n"
                        f"• <b>Contract:</b> <code>{match_pos['symbol']}</code> ({match_pos['action']})\n"
                        f"• <b>Harvest PnL:</b> <code>{net_partial_pnl:+.2f}%</code> (Secured: <code>{accrued_pnl:+.2f}%</code>)\n"
                        f"• <b>Remaining Size:</b> {new_remaining*100:.0f}% (SL moved to ${be_sl:.6f})\n"
                        f"• <b>Reason:</b> <i>{html.escape(d_reason)}</i>"
                    )
                    try:
                        await context.bot.send_message(chat_id=int(chat_id), text=msg, parse_mode="HTML")
                    except Exception:
                        pass

            # MOVE_STOP / TIGHTEN_SL: Only tighten to break-even + fee buffer once trade has cleared >= +1.35% (never choke +0.55% runners)
            elif d_verdict in ("MOVE_STOP", "TIGHTEN_SL") and match_pos["pnl_pct"] >= 1.35:
                tighter_sl = round(match_pos["entry"] * 1.0020, 6) if match_pos["action"] == "LONG" else round(match_pos["entry"] * 0.9980, 6)
                is_better = (tighter_sl > match_pos["current_sl"]) if match_pos["action"] == "LONG" else (tighter_sl < match_pos["current_sl"])
                is_safe_side = (match_pos["curr_price"] >= tighter_sl * 1.0020) if match_pos["action"] == "LONG" else (match_pos["curr_price"] <= tighter_sl * 0.9980)
                if is_better and is_safe_side:
                    if match_pos["sl_order_id"]:
                        await asyncio.to_thread(cancel_binance_order, match_pos["symbol"], match_pos["sl_order_id"])
                    new_sl_id = ""
                    rem_qty = safe_amount_to_precision(match_pos["symbol"], float(match_pos["executed_qty"] or 0.0)) if float(match_pos["executed_qty"] or 0.0) > 0 else 0.0
                    if rem_qty > 0 and TRADING_MODE in ("LIVE", "TESTNET"):
                        new_sl_id = await asyncio.to_thread(place_binance_stop_loss, match_pos["symbol"], match_pos["action"], rem_qty, tighter_sl)

                    with get_db_connection() as conn:
                        conn.execute("UPDATE watched_signals SET current_sl = ?, binance_sl_order_id = ?, movement_tag = '🛡️ AI_TIGHTENED_SL', last_updated = CURRENT_TIMESTAMP WHERE id = ? AND status = 'WATCHING'", (tighter_sl, new_sl_id, match_pos["id"]))

                    log_event("INFO", "AI_DEFENSE", f"Stop-Loss tightened on {d_sym} ({d_verdict}) to ${tighter_sl:.6f}. Reason: {d_reason}")

        # 7. Profit Prioritization & Candidate Ranking Engine
        raw_candidates = []

        # Ingest AI Swing/Macro Setups (Strictly SWING: FAST TRADE / SLOW TRADE)
        if macro_decision.get("action") == "TRADE":
            for setup in (macro_decision.get("selected_setups") or []):
                if not isinstance(setup, dict):
                    continue
                raw_speed = str(setup.get("trade_speed") or "FAST TRADE").upper()
                swing_speed = "SLOW TRADE" if "SLOW" in raw_speed else "FAST TRADE"
                raw_candidates.append({
                    "source": "AI_MACRO",
                    "symbol": setup.get("symbol"),
                    "action": setup.get("action"),
                    "strategy_mode": setup.get("strategy_mode", "TREND_MOMENTUM"),
                    "trade_speed": swing_speed,
                    "coin_trend": setup.get("coin_trend", "NEUTRAL"),
                    "thesis": setup.get("strategic_thesis", ""),
                    "confidence": 0.80
                })

        # Ingest Whale Order Flow Setups (FROZEN by default to eliminate counter-trend drag)
        if ENABLE_WHALE_SIGNALS and whale_decision.get("action") == "TRADE":
            for setup in (whale_decision.get("whale_setups") or []):
                if not isinstance(setup, dict):
                    continue
                prob = float(setup.get("movement_probability") or 75.0)
                if prob >= WHALE_MIN_PROBABILITY:
                    raw_candidates.append({
                        "source": "WHALE_FLOW",
                        "symbol": setup.get("symbol"),
                        "action": setup.get("action", "SHORT"),
                        "strategy_mode": "TREND_MOMENTUM",
                        "trade_speed": "FAST TRADE",
                        "coin_trend": "WHALE_FLOW",
                        "thesis": setup.get("orderflow_thesis", ""),
                        "confidence": prob / 100.0,
                        "whale_pattern": setup.get("whale_pattern", "DISTRIBUTION_TRAP")
                    })
        elif not ENABLE_WHALE_SIGNALS and whale_decision.get("action") == "TRADE":
            log_event("INFO", "PROFIT_ENGINE", "Whale setups frozen: Focusing exclusively on high-win-rate Scalp & Swing momentum.")

        # Ingest AI Scalp Sniper Setups (Strictly SCALP)
        min_scalp_prob = max(SCALP_MIN_PROBABILITY, 75.0)
        if scalp_decision.get("action") == "TRADE":
            for setup in (scalp_decision.get("scalp_setups") or []):
                if not isinstance(setup, dict):
                    continue
                prob = float(setup.get("scalp_probability") or setup.get("movement_probability") or 0.0)
                if prob >= min_scalp_prob:
                    raw_candidates.append({
                        "source": "AI_SCALP",
                        "symbol": setup.get("symbol"),
                        "action": setup.get("action"),
                        "strategy_mode": "SCALP",
                        "trade_speed": "SCALP TRADE",
                        "coin_trend": "SCALP_SNIPER",
                        "thesis": setup.get("scalp_thesis", ""),
                        "confidence": prob / 100.0,
                        "scalp_probability": prob,
                        "scalp_type": setup.get("scalp_type", "ORDERBOOK_IMBALANCE")
                    })

        # Filter candidates by scan_type when called specifically (e.g. /scalp or /whale)
        if scan_type == "SCALP":
            raw_candidates = [c for c in raw_candidates if c["source"] == "AI_SCALP"]
        elif scan_type == "WHALE":
            raw_candidates = [c for c in raw_candidates if c["source"] == "WHALE_FLOW"]
        elif scan_type == "MACRO":
            raw_candidates = [c for c in raw_candidates if c["source"] == "AI_MACRO"]

        # Calculate Expected Profit Index for every setup
        processed_candidates = []
        for cand in raw_candidates:
            sym = cand.get("symbol")
            act = cand.get("action")
            thesis_txt = str(cand.get("thesis") or "").strip()
            if not sym or act not in ["LONG", "SHORT"]:
                continue
            # Anti-Fake Guard: reject setups without concrete numeric thesis grounding or with concession phrasing
            if len(thesis_txt) < 15 or not re.search(r"\d", thesis_txt):
                log_event("INFO", "ANTI_FAKE_GATE", f"Rejected {act} on {sym} ({cand['source']}): Thesis lacked concrete numeric evidence.")
                continue

            # Anti-Fake Guard: reject explicit gate-bypass phrasing (allow normal English like 'despite minor news')
            concession_patterns = [
                r"\bbelow the\b.*\bgate\b", r"\babove the\b.*\bgate\b", r"\bfails?\b.*\bgate\b", r"\bbypass\w*\b.*\bgate\b"
            ]
            if any(re.search(pat, thesis_txt, re.IGNORECASE) for pat in concession_patterns):
                log_event("INFO", "ANTI_FAKE_GATE", f"Rejected {act} on {sym} ({cand['source']}): Thesis contained gate-bypass phrasing: '{thesis_txt}'")
                continue

            bridge = bridge_symbol_formats(sym)
            cand_info = next((m for m in market_universe if m["s"] == bridge["ccxt"] or m["s"] == sym), None)
            if not cand_info or not cand_info.get("has_real_candles"):
                log_event("INFO", "ANTI_FAKE_GATE", f"Rejected {act} on {sym}: Symbol lacks verified real candle/microstructure data in universe.")
                continue

            curr_price = float(cand_info.get("p") or 0.0)
            if curr_price <= 0:
                continue

            # Reuse already-fetched 100-bar 1H / 60-bar 4H telemetry (zero duplicate API calls, zero fake fallbacks)
            rsi_1h = float(cand_info["rsi_1h"])
            rsi_4h = float(cand_info["rsi_4h"])
            atr_1h = float(cand_info["atr_1h_val"])
            ema21_1h = float(cand_info["ema21_1h"])
            adx_1h = float(cand_info.get("adx_1h") or 0.0)
            if rsi_1h <= 0 or rsi_4h <= 0 or atr_1h <= 0 or ema21_1h <= 0:
                log_event("INFO", "ANTI_FAKE_GATE", f"Rejected {act} on {sym}: Incomplete real indicator values.")
                continue

            vol_m = float(cand_info["v_m"])
            funding = float(cand_info["fr"])
            chg = float(cand_info["c"])
            book_ratio = float(cand_info["book_ratio"])
            whale_ls = float(cand_info["whale_ls_ratio"])
            hi_24h = float(cand_info.get("hi") or 0.0)
            lo_24h = float(cand_info.get("lo") or 0.0)
            failed_breakdown = bool(cand_info.get("failed_breakdown", False))
            failed_breakout = bool(cand_info.get("failed_breakout", False))
            fast_bull_rev = bool(cand_info.get("fast_bull_rev", False))
            fast_bear_rev = bool(cand_info.get("fast_bear_rev", False))
            completed_candle_sig = str(cand_info.get("completed_candle_sig", "NEUTRAL"))
            live_candle_sig = str(cand_info.get("live_candle_sig", "FORMING_NEUTRAL"))
            cvd_bias = str(cand_info.get("cvd_bias", "UNAVAILABLE"))

            is_scalp = (cand["source"] == "AI_SCALP")
            strat_mode = "SCALP" if is_scalp else str(cand.get("strategy_mode") or "TREND_MOMENTUM").upper()
            tradfi_asset = is_tradfi_symbol(bridge["ccxt"])

            quant_score = calculate_objective_quant_score(
                act, rsi_1h, rsi_4h, btc_regime["regime"], vol_m, funding, chg,
                btc_24h_pct, book_ratio, is_tradfi=tradfi_asset,
                strat_mode=strat_mode, is_scalp=is_scalp, cand_telemetry=cand_info
            )
            # Hard Quantitative Safety Veto: Never allow AI confidence to override a failed quant safety check (< 0.50)
            if quant_score < 0.50:
                log_event("INFO", "QUANT_VETO", f"Rejected {act} on {sym} [{strat_mode}]: Quant score {quant_score:.2f} failed gate (RSI1H={rsi_1h:.1f}, CVD={cvd_bias}, Book={book_ratio}x).")
                continue

            if cand["source"] in ("WHALE_FLOW", "AI_SCALP"):
                quant_score = round((quant_score * 0.65) + (float(cand["confidence"]) * 0.35), 2)

            if quant_score < CONFIDENCE_THRESHOLD:
                continue

            rel_vol = float(cand_info.get("rel_vol") or 0.0)
            chg_15m = float(cand_info.get("chg_15m_pct") or 0.0)
            atr_pct = float(cand_info.get("atr_1h_pct") or 0.0)
            spread_pct = float(cand_info.get("spread_pct") or 0.0)
            vwap_val = float(cand_info.get("vwap") or curr_price)
            ema9_val = float(cand_info.get("ema9") or curr_price)

            # Hard ATR-vs-Stop-Loss Noise Gate: block extreme 1H ATR pairs whose candles exceed our capped Stop-Loss geometry
            max_atr_cap = MAX_SCALP_ATR_1H_PCT if is_scalp else MAX_SWING_ATR_1H_PCT
            min_atr_floor = 0.45 if is_scalp else 0.40
            if atr_pct < min_atr_floor or atr_pct > max_atr_cap:
                log_event("INFO", "ATR_NOISE_GATE", f"Filtered {act} on {sym} [{strat_mode}]: 1H ATR {atr_pct:.2f}% outside safe [{min_atr_floor:.2f}%-{max_atr_cap:.2f}%] SL band.")
                continue

            # Deterministic Online News Risk Shield (X, CNN, BBC & Crypto Breaking Wires)
            if isinstance(news_intel, dict) and ENABLE_NEWS_SHIELD:
                base_coin = bridge["ccxt"].split("/")[0].upper()
                coin_hazards = (news_intel.get("coin_risk_map") or {}).get(base_coin) or []
                n_risk = str(news_intel.get("risk_level") or "NORMAL")
                n_bias = str(news_intel.get("macro_bias") or "NEUTRAL")
                btc_15m_move = float(btc_regime.get("chg_15m_pct") or 0.0)
                btc_1h_move = float(btc_regime.get("chg_1h_pct") or 0.0)

                if act == "LONG" and coin_hazards:
                    log_event("INFO", "NEWS_RISK_GATE", f"Blocked LONG on {sym}: Breaking negative news hazard on {base_coin} — {coin_hazards[0][:110]}")
                    continue
                if n_risk == "SYSTEMIC_SHOCK" and (abs(btc_15m_move) >= 0.80 or abs(btc_1h_move) >= 1.40):
                    if act == "LONG" and (n_bias == "BEARISH_RISK_OFF" or btc_15m_move <= -0.80):
                        log_event("INFO", "NEWS_RISK_GATE", f"Blocked counter-shock LONG on {sym}: X/CNN/BBC SYSTEMIC_SHOCK + live BTC move ({btc_15m_move:+.2f}% 15m).")
                        continue
                    if act == "SHORT" and (n_bias == "BULLISH_RISK_ON" or btc_15m_move >= 0.80):
                        log_event("INFO", "NEWS_RISK_GATE", f"Blocked counter-shock SHORT on {sym}: X/CNN/BBC SYSTEMIC_SHOCK + live BTC move ({btc_15m_move:+.2f}% 15m).")
                        continue

            # Mode-Separated Alignment & Microstructure Gates (Real Data Only)
            is_sweep_mode = (strat_mode == "SWEEP_REVERSION")
            is_strong_trend = (adx_1h >= 25.0 and rel_vol >= 1.15)
            ema_low_band = min(1.5, max(0.8, atr_pct * 0.75)) / 100.0
            ema_high_band = min(2.8, max(1.8, atr_pct * 1.50)) / 100.0
            macro_shock_active = (str(reg_name).upper() == "MACRO_SHOCK")

            if act == "LONG":
                if (not ALLOW_TRADFI_PERPS) and tradfi_asset:
                    log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG on {sym}: TradFi perp disabled (ALLOW_TRADFI_PERPS=false).")
                    continue
                if cvd_bias in ("NEGATIVE", "UNAVAILABLE"):
                    log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG on {sym}: CVD {cvd_bias}.")
                    continue
                if spread_pct > (0.10 if is_scalp else 0.15):
                    log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG on {sym}: Spread {spread_pct:.3f}% too wide.")
                    continue
                if ((not new_long_allowed) and (not is_scalp or macro_shock_active)) or failed_breakout or fast_bear_rev or live_candle_sig == "LIVE_BEARISH_EXPANSION":
                    log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG on {sym}: Failed Breakout / Live Bearish Reversal / Regime Block.")
                    continue
                if not tradfi_asset and btc_24h_pct < (-1.50 if is_scalp else -1.20):
                    log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG on {sym}: Bearish BTC {btc_24h_pct:+.2f}%.")
                    continue
                if whale_ls > 2.6:
                    log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG on {sym}: Whale Long Crowding Trap ({whale_ls:.2f}x > 2.6x).")
                    continue

                if is_scalp:
                    if btc_15m_trend != "BULLISH" and not (btc_15m_trend == "NEUTRAL" and (fast_bull_rev or failed_breakdown) and btc_24h_pct >= -0.5):
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG scalp on {sym}: BTC 15m trend is {btc_15m_trend} (strict trend alignment required).")
                        continue
                    if (not tradfi_asset) and (chg - btc_24h_pct) < -0.50 and not (fast_bull_rev or failed_breakdown):
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG scalp on {sym}: Weak laggard vs BTC (RS={chg - btc_24h_pct:+.2f}%).")
                        continue
                    if rel_vol < 0.65 or atr_pct < 0.45:
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG scalp on {sym}: Dead Chop (RelVol={rel_vol:.2f}x, ATR={atr_pct:.2f}%).")
                        continue
                    if rsi_1h < 42.0 or rsi_1h > 61.0:
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG scalp on {sym}: RSI1H {rsi_1h:.1f} outside safe [42.0-61.0] anti-top band.")
                        continue
                    if chg_15m > 0.75:
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG scalp on {sym}: Chasing 15m spike ({chg_15m:+.2f}% > +0.75%).")
                        continue
                    if not tradfi_asset and btc_24h_pct >= 6.5 and (rsi_1h > 58.0 or chg_15m > 0.65):
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG scalp on {sym}: Late-pump BTC {btc_24h_pct:+.2f}% chase guard (RSI={rsi_1h:.1f}, 15m={chg_15m:+.2f}%).")
                        continue
                    if not (curr_price >= vwap_val or curr_price >= ema9_val or fast_bull_rev or failed_breakdown):
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG scalp on {sym}: Below VWAP/EMA9 without reversal.")
                        continue
                    if book_ratio < 0.70:
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG scalp on {sym}: Heavy ask wall ({book_ratio}x < 0.70x).")
                        continue
                elif is_sweep_mode:
                    if rsi_1h < 36.0 or rsi_1h > 52.0 or cvd_bias != "POSITIVE" or not (failed_breakdown or fast_bull_rev or "BULLISH_REJECTION" in completed_candle_sig):
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG sweep on {sym}: Missing sweep/rejection confirmation (RSI={rsi_1h:.1f}, CVD={cvd_bias}).")
                        continue
                    if not tradfi_asset and btc_24h_pct < -3.0:
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG sweep on {sym}: Knife-catching blocked during BTC {btc_24h_pct:+.2f}% selloff.")
                        continue
                    if book_ratio < 0.70:
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG sweep on {sym}: Heavy ask wall ({book_ratio}x).")
                        continue
                else:  # TREND_MOMENTUM Swing
                    near_24h_top = bool(hi_24h > 0 and curr_price >= hi_24h * 0.992)
                    if near_24h_top and not (is_strong_trend and cvd_bias == "POSITIVE"):
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG on {sym}: Near 24h Top (${hi_24h:.4f}) without ADX>=25 breakout volume.")
                        continue
                    if curr_price < (ema21_1h * (1.0 - ema_low_band)) or curr_price > (ema21_1h * (1.0 + ema_high_band)):
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG on {sym}: Price outside ATR-scaled EMA21 band ({(curr_price-ema21_1h)/ema21_1h*100:+.2f}%).")
                        continue
                    if rsi_1h < 45.0 or rsi_1h > 60.0 or rsi_4h < 44.0 or book_ratio < 0.65:
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG on {sym}: Trend RSI/Book gate (RSI1H={rsi_1h:.1f}, RSI4H={rsi_4h:.1f}, Book={book_ratio}x).")
                        continue
                    if not tradfi_asset and btc_24h_pct >= 6.5 and rsi_1h > 57.0:
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered LONG on {sym}: Late-pump BTC {btc_24h_pct:+.2f}% chase guard (RSI1H={rsi_1h:.1f}).")
                        continue

            elif act == "SHORT":
                if (not ALLOW_TRADFI_PERPS) and tradfi_asset:
                    log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT on {sym}: TradFi perp disabled (ALLOW_TRADFI_PERPS=false).")
                    continue
                if cvd_bias in ("POSITIVE", "UNAVAILABLE"):
                    log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT on {sym}: CVD {cvd_bias}.")
                    continue
                if spread_pct > (0.10 if is_scalp else 0.15):
                    log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT on {sym}: Spread {spread_pct:.3f}% too wide.")
                    continue
                if ((not new_short_allowed) and (not is_scalp or macro_shock_active)) or failed_breakdown or fast_bull_rev or live_candle_sig == "LIVE_BULLISH_EXPANSION":
                    log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT on {sym}: Failed Breakdown / Fast Bullish Reversal / Regime Block.")
                    continue
                if not tradfi_asset and btc_24h_pct > (1.80 if not is_scalp else 1.50):
                    log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT on {sym}: Strong Bullish BTC {btc_24h_pct:+.2f}%.")
                    continue
                if whale_ls >= 2.5:
                    log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT on {sym}: Whale Long Defense ({whale_ls:.2f}x >= 2.5x).")
                    continue

                if is_scalp:
                    if btc_15m_trend != "BEARISH" and not (btc_15m_trend == "NEUTRAL" and (fast_bear_rev or failed_breakout) and btc_24h_pct <= 0.5):
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT scalp on {sym}: BTC 15m trend is {btc_15m_trend} (strict trend alignment required).")
                        continue
                    if (not tradfi_asset) and (chg - btc_24h_pct) > 0.50 and not (fast_bear_rev or failed_breakout):
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT scalp on {sym}: Outperforming BTC (RS={chg - btc_24h_pct:+.2f}% — short squeeze risk).")
                        continue
                    if rel_vol < 0.65 or atr_pct < 0.45:
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT scalp on {sym}: Dead Chop (RelVol={rel_vol:.2f}x, ATR={atr_pct:.2f}%).")
                        continue
                    if rsi_1h < 42.0 or rsi_1h > 58.0:
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT scalp on {sym}: RSI1H {rsi_1h:.1f} outside safe [42.0-58.0] anti-bottom band.")
                        continue
                    if chg_15m < -0.75:
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT scalp on {sym}: Chasing 15m dump ({chg_15m:+.2f}%).")
                        continue
                    if not tradfi_asset and btc_24h_pct < -10.0 and rsi_1h < 44.0:
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT scalp on {sym}: Capitulation bottom short blocked (BTC {btc_24h_pct:+.2f}%, RSI={rsi_1h:.1f}).")
                        continue
                    if not (curr_price <= vwap_val or curr_price <= ema9_val or fast_bear_rev or failed_breakout):
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT scalp on {sym}: Above VWAP/EMA9 without bearish reversal.")
                        continue
                    if book_ratio > 1.50:
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT scalp on {sym}: Heavy bid wall ({book_ratio}x > 1.50x).")
                        continue
                elif is_sweep_mode:
                    if rsi_1h < 48.0 or rsi_1h > 66.0 or cvd_bias != "NEGATIVE" or not (failed_breakout or fast_bear_rev or "BEARISH_REJECTION" in completed_candle_sig):
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT sweep on {sym}: Missing sweep/rejection confirmation (RSI={rsi_1h:.1f}, CVD={cvd_bias}).")
                        continue
                    if not tradfi_asset and btc_24h_pct > 3.5:
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT sweep on {sym}: Counter-trend short blocked during BTC {btc_24h_pct:+.2f}% rally.")
                        continue
                    if book_ratio > 1.45:
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT sweep on {sym}: Heavy bid wall ({book_ratio}x).")
                        continue
                else:  # TREND_MOMENTUM Swing
                    if not tradfi_asset and btc_24h_pct < -8.0:
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT on {sym}: Post-crash BTC {btc_24h_pct:+.2f}% bottom-short guard.")
                        continue
                    near_24h_bottom = bool(lo_24h > 0 and curr_price <= lo_24h * 1.010)
                    if near_24h_bottom and not (is_strong_trend and cvd_bias == "NEGATIVE"):
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT on {sym}: Near 24h Low (${lo_24h:.4f}) without ADX>=25 breakdown volume.")
                        continue
                    if curr_price > (ema21_1h * (1.0 + ema_low_band)) or curr_price < (ema21_1h * (1.0 - ema_high_band)):
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT on {sym}: Price outside ATR-scaled EMA21 band ({(curr_price-ema21_1h)/ema21_1h*100:+.2f}%).")
                        continue
                    if rsi_1h < 40.0 or rsi_1h > 58.0 or rsi_4h > 58.0 or book_ratio > 1.55:
                        log_event("INFO", "ALIGNMENT_GATE", f"Filtered SHORT on {sym}: Trend RSI/Book gate (RSI1H={rsi_1h:.1f}, RSI4H={rsi_4h:.1f}, Book={book_ratio}x).")
                        continue

            levels = calculate_deterministic_trade_levels(curr_price, atr_1h, act, ema21_1h, strat_mode, change_24h=chg, is_scalp=is_scalp)
            pos_size_calc = calculate_dynamic_position_size(quant_score, levels["risk_pct"], balance=account_balance, is_scalp=is_scalp)

            # Small-Account Affordability Guard: Skip symbols whose Binance min notional exceeds our safe slot size (never over-leverage!)
            sym_min_notional = get_symbol_min_notional(bridge["ccxt"])
            if pos_size_calc <= 0 or (sym_min_notional * 1.05) > (pos_size_calc * 1.25):
                log_event("INFO", "SIZING_GATE", f"Skipped {sym}: Binance min notional ${sym_min_notional:.1f} exceeds safe account slot size ${pos_size_calc:.1f}.")
                continue

            # Fee & Spread-Adjusted Expected Value (%) for High-Frequency 2-Leg (70%/30%) or 1-Leg (100% TP1) Maker Banking:
            gain_tp1_pct = abs(levels["t1"] - levels["entry"]) / levels["entry"] * 100.0 if levels["entry"] > 0 else 0.0
            gain_tp2_pct = abs(levels["t2"] - levels["entry"]) / levels["entry"] * 100.0 if levels["entry"] > 0 else 0.0
            is_limit_entry = (SCALP_ENTRY_TYPE == "LIMIT" if is_scalp else TRADE_ENTRY_TYPE == "LIMIT")
            blended_win_pct = (0.70 * gain_tp1_pct) + (0.30 * gain_tp2_pct)
            win_fee_pct = (0.04 if is_limit_entry else 0.07) + (0.0 if is_limit_entry else spread_pct)
            loss_fee_pct = (0.07 if is_limit_entry else ROUND_TRIP_FEE_PCT) + spread_pct
            net_win_pct = blended_win_pct - win_fee_pct
            net_loss_pct = levels["risk_pct"] + loss_fee_pct
            # Conservative calibrated win probability (scaled ~0.58-0.66) so EV gate reflects realistic live hit rate
            cal_p_win = min(0.66, max(0.55, 0.48 + (quant_score - 0.65) * 0.65))
            ev_pct = (cal_p_win * net_win_pct) - ((1.0 - cal_p_win) * net_loss_pct)

            if ev_pct <= 0.04:
                log_event("INFO", "EV_GATE", f"Rejected {act} on {sym}: Net EV after fees/spread too low ({ev_pct:+.3f}%).")
                continue

            expected_cash_profit = pos_size_calc * (ev_pct / 100.0)

            # Normalized Profit Index (EV%-driven with proportional confluence bonuses, not raw $ mixed with +8 constants)
            profit_index = ev_pct * 10.0

            if any(other["symbol"] == sym and other["source"] != cand["source"] for other in raw_candidates):
                profit_index += 1.5
            if (act == "SHORT" and book_ratio < 0.75) or (act == "LONG" and book_ratio > 1.25):
                profit_index += 1.0
            if act == "LONG" and completed_candle_sig in ("BULLISH_ACCELERATION", "BULLISH_CONTINUATION", "FAILED_BREAKDOWN") and cvd_bias == "POSITIVE":
                profit_index += 1.2
            elif act == "SHORT" and completed_candle_sig in ("BEARISH_ACCELERATION", "BEARISH_CONTINUATION", "FAILED_BREAKOUT") and cvd_bias == "NEGATIVE":
                profit_index += 1.2
            if rel_vol >= 1.35:
                profit_index += 0.8

            processed_candidates.append({
                "cand": cand,
                "bridge": bridge,
                "levels": levels,
                "quant_score": quant_score,
                "profit_index": round(profit_index, 2),
                "expected_cash_profit": round(expected_cash_profit, 2),
                "pos_size_usd": pos_size_calc,
                "curr_price": curr_price,
                "ema21_1h": ema21_1h,
                "chg": chg,
                "rsi_1h": rsi_1h,
                "funding": funding,
                "book_ratio": book_ratio,
                "whale_ls": whale_ls,
                "atr_1h": atr_1h,
                "is_scalp": is_scalp
            })

        # 7. PRIORITIZE PROFIT & DEDUPLICATE BY SYMBOL:
        processed_candidates.sort(key=lambda x: x["profit_index"], reverse=True)
        deduped_candidates = []
        seen_cand_symbols = set()
        for item in processed_candidates:
            c_sym = item["bridge"]["ccxt"]
            if c_sym not in seen_cand_symbols:
                seen_cand_symbols.add(c_sym)
                deduped_candidates.append(item)
        processed_candidates = deduped_candidates

        watched_cnt, _ = count_active_and_daily_trades()
        active_scalp_cnt = sum(1 for p in (active_positions_payload + pending_watchlist_payload) if p.get("trade_speed") == "SCALP TRADE")
        active_swing_cnt = sum(1 for p in (active_positions_payload + pending_watchlist_payload) if p.get("trade_speed") != "SCALP TRADE")
        max_concurrent_scalps = MAX_CONCURRENT_POSITIONS
        max_concurrent_swings = max(1, MAX_CONCURRENT_POSITIONS - 1)

        emitted_count = 0
        emitted_scalps = 0
        emitted_swings = 0
        emitted_symbols = set()
        emitted_directions = []
        for item in processed_candidates:
            if watched_cnt + emitted_count >= MAX_CONCURRENT_POSITIONS:
                break

            cand = item["cand"]
            bridge = item["bridge"]
            act = cand["action"]
            sym = bridge["ccxt"]
            is_scalp = item.get("is_scalp", False)

            if is_scalp and (active_scalp_cnt + emitted_scalps) >= max_concurrent_scalps:
                log_event("INFO", "PROFIT_ENGINE", f"Scalp slot cap reached ({active_scalp_cnt + emitted_scalps}/{max_concurrent_scalps}). Skipping {sym}.")
                continue
            if not is_scalp and (active_swing_cnt + emitted_swings) >= max_concurrent_swings:
                log_event("INFO", "PROFIT_ENGINE", f"Swing slot cap reached ({active_swing_cnt + emitted_swings}/{max_concurrent_swings}). Skipping {sym}.")
                continue

            # Prevent Duplicate Orders: Never open a new setup on a symbol that is already active/watching
            active_symbols = [p["symbol"] for p in active_positions_payload] + [p["symbol"] for p in pending_watchlist_payload] + list(emitted_symbols)
            if sym in active_symbols:
                log_event("INFO", "PROFIT_ENGINE", f"Symbol {sym} already active on watchlist/position. Skipping duplicate emission.")
                continue

            # Enforce directional correlation limit (Scalps & Trades up to 4 concurrent slots in trend direction)
            dir_count = count_active_positions_by_direction(act)
            already_emitted_same_dir = emitted_directions.count(act)
            max_allowed_dir = MAX_CORRELATED_SCALPS_PER_SIDE if is_scalp else MAX_CORRELATED_POSITIONS_PER_SIDE
            if (dir_count + already_emitted_same_dir) >= max_allowed_dir:
                log_event("INFO", "PROFIT_ENGINE", f"Correlated {act} limit reached ({dir_count + already_emitted_same_dir}/{max_allowed_dir}). Skipping {sym}.")
                continue

            # Re-fetch fresh live price after AI evaluation so 20s LLM latency never causes stale fills
            fresh_price = await asyncio.to_thread(fetch_real_perp_market_price, sym)
            curr_price = fresh_price if fresh_price > 0 else item["curr_price"]
            levels = calculate_deterministic_trade_levels(
                curr_price, item["atr_1h"], act, item.get("ema21_1h", curr_price),
                cand["strategy_mode"], change_24h=item.get("chg", 0.0), is_scalp=is_scalp
            )
            quant_score = item["quant_score"]
            pos_size_usd = item.get("pos_size_usd") or calculate_dynamic_position_size(quant_score, levels["risk_pct"], balance=account_balance, is_scalp=is_scalp)

            # Execution Logic: Default MARKET entry so trade + Stop-Loss + TP1/TP2/TP3 brackets are placed together immediately
            is_market_entry = (SCALP_ENTRY_TYPE == "MARKET" if is_scalp else TRADE_ENTRY_TYPE == "MARKET")
            is_immediate_fill = is_market_entry or ((curr_price <= levels["entry"]) if act == "LONG" else (curr_price >= levels["entry"]))
            init_stage = 1 if is_immediate_fill else 0

            binance_order_id = ""
            binance_sl_id = ""
            binance_tp1_id = ""
            binance_tp2_id = ""
            binance_tp3_id = ""
            executed_qty = 0.0
            actual_fill_price = levels["entry"]
            target_leverage = SCALP_LEVERAGE if is_scalp else DEFAULT_LEVERAGE

            if is_immediate_fill:
                actual_fill_price = curr_price
                if TRADING_MODE in ("LIVE", "TESTNET"):
                    # Fire immediate Market Entry on Binance
                    market_res = await asyncio.to_thread(place_binance_market_entry, sym, act, pos_size_usd, target_leverage)
                    binance_order_id = market_res.get("id", "")
                    executed_qty = float(market_res.get("filled", 0.0))
                    if executed_qty <= 0:
                        log_event("WARN", "PROFIT_ENGINE", f"Market entry failed on {sym} (0 qty filled). Skipping watchlist insertion.")
                        continue
                    if market_res.get("price", 0.0) > 0:
                        actual_fill_price = float(market_res["price"])
                else:
                    executed_qty = format_order_quantity(sym, pos_size_usd, actual_fill_price)

                # Recalculate SL/TP brackets relative to actual_fill_price so slippage never distorts risk/reward
                fill_risk_dist = actual_fill_price * (levels["risk_pct"] / 100.0)
                tp1_m = levels.get("tp1_mult", 0.95 if is_scalp else 1.05)
                tp2_m = levels.get("tp2_mult", 1.65 if is_scalp else 1.85)
                if act == "LONG":
                    levels["sl"] = round(actual_fill_price - fill_risk_dist, 6)
                    levels["t1"] = round(actual_fill_price + (tp1_m * fill_risk_dist), 6)
                    levels["t2"] = round(actual_fill_price + (tp2_m * fill_risk_dist), 6)
                    levels["t3"] = levels["t2"]
                else:
                    levels["sl"] = round(actual_fill_price + fill_risk_dist, 6)
                    levels["t1"] = round(actual_fill_price - (tp1_m * fill_risk_dist), 6)
                    levels["t2"] = round(actual_fill_price - (tp2_m * fill_risk_dist), 6)
                    levels["t3"] = levels["t2"]

                # Immediately put up Hard Stop-Loss and TP1/TP2/TP3 orders on Binance while sending trade
                brackets = await asyncio.to_thread(
                    place_binance_tp_sl_brackets,
                    sym, act, executed_qty, levels["sl"], levels["t1"], levels["t2"], levels["t3"]
                )
                binance_sl_id = brackets["sl_id"]
                binance_tp1_id = brackets["tp1_id"]
                binance_tp2_id = brackets["tp2_id"]
                binance_tp3_id = brackets["tp3_id"]
            else:
                # Place Resting Limit Order on Binance; attach TP/SL brackets immediately ONLY if limit fills on matching engine
                # (Sentinel attaches brackets automatically the instant a pending Stage 0 limit order fills, preventing -2022 reduceOnly errors)
                executed_qty = format_order_quantity(sym, pos_size_usd, levels["entry"])
                if TRADING_MODE in ("LIVE", "TESTNET"):
                    binance_order_id = await asyncio.to_thread(place_binance_entry_limit, sym, act, pos_size_usd, levels["entry"], target_leverage)
                    if not binance_order_id:
                        log_event("WARN", "PROFIT_ENGINE", f"Limit entry failed on {sym}. Skipping watchlist insertion.")
                        continue
                    pos_check = await asyncio.to_thread(fetch_live_binance_position, sym)
                    if pos_check.get("ok") and float(pos_check.get("contracts") or 0.0) > 0:
                        init_stage = 1
                        executed_qty = float(pos_check["contracts"])
                        if float(pos_check.get("entryPrice") or 0.0) > 0:
                            actual_fill_price = float(pos_check["entryPrice"])
                        brackets = await asyncio.to_thread(
                            place_binance_tp_sl_brackets,
                            sym, act, executed_qty, levels["sl"], levels["t1"], levels["t2"], levels["t3"]
                        )
                        binance_sl_id = brackets["sl_id"]
                        binance_tp1_id = brackets["tp1_id"]
                        binance_tp2_id = brackets["tp2_id"]
                        binance_tp3_id = brackets["tp3_id"]

            upsert_watched_signal(
                sym, act, actual_fill_price, levels["sl"],
                levels["t1"], levels["t2"], levels["t3"],
                item["atr_1h"], pos_size_usd, cand["trade_speed"], cand["coin_trend"], cand["thesis"],
                confidence=quant_score, stage_init=init_stage,
                binance_entry_order_id=binance_order_id,
                executed_qty=executed_qty,
                leverage=target_leverage,
                rsi_1h=float(item.get("rsi_1h") or 50.0),
                funding_rate=float(item.get("funding") or 0.0),
                book_ratio=float(item.get("book_ratio") or 1.0),
                whale_ls_ratio=float(item.get("whale_ls") or 1.0),
                btc_24h_pct=float(btc_24h_pct),
                profit_index=float(item.get("profit_index") or 0.0),
                binance_sl_order_id=binance_sl_id,
                binance_tp1_id=binance_tp1_id,
                binance_tp2_id=binance_tp2_id,
                binance_tp3_id=binance_tp3_id
            )
            emitted_count += 1
            if is_scalp:
                emitted_scalps += 1
            else:
                emitted_swings += 1
            emitted_symbols.add(sym)
            emitted_directions.append(act)

            side_badge = "🟢 BUY / LONG" if act == "LONG" else "🔴 SELL / SHORT"
            if cand["source"] == "WHALE_FLOW":
                source_badge = "🐋 WHALE FLOW"
            elif cand["source"] == "AI_SCALP":
                source_badge = "⚡ SCALP SNIPER"
            else:
                source_badge = "🌐 SWING FLOW"
            exec_badge = f"🤖 [AUTO-{TRADING_MODE}]" if TRADING_MODE in ("LIVE", "TESTNET") else "📋 [SIMULATION]"

            tp1_q_chk, tp2_q_chk, _ = split_tp_quantities(sym, executed_qty, ref_price=levels["t1"])
            if tp2_q_chk <= 0.0:
                tp_desc = f"• TP1 (100% Full Bank): <code>${levels['t1']:.6f}</code> (+{levels.get('tp1_mult', 0.95)}R) {'✅' if binance_tp1_id else ''}"
            else:
                tp_desc = (
                    f"• TP1 (70% Fast Bank): <code>${levels['t1']:.6f}</code> (+{levels.get('tp1_mult', 0.95)}R) {'✅' if binance_tp1_id else ''}\n"
                    f"• TP2 (30% Runner @ BE): <code>${levels['t2']:.6f}</code> (+{levels.get('tp2_mult', 1.65)}R) {'✅' if binance_tp2_id else ''}"
                )

            prob_line = f" | Scalp Prob: <b>{cand.get('scalp_probability', 80):.0f}%</b>" if is_scalp else ""
            cash_ev_line = f" (${item.get('expected_cash_profit', 0):+.2f} Cash EV)"

            if is_immediate_fill:
                msg = (
                    f"⚡ <b>IMMEDIATE AGGRESSIVE ENTRY EXECUTED ({source_badge}) {exec_badge}</b>\n"
                    f"📊 <b>Profit Priority Index:</b> <b>+{item['profit_index']:.2f} EV</b>{cash_ev_line} | Score: <b>{quant_score*100:.0f}%</b>{prob_line}\n\n"
                    f"• <b>Contract:</b> <code>{sym}</code> ({side_badge})\n"
                    f"• <b>Filled Entry Mark:</b> <code>${actual_fill_price:.6f}</code> ({target_leverage}x Leverage)\n"
                    f"• <b>Position Size:</b> <b>${pos_size_usd:.0f} USD</b>\n"
                    f"• <b>Hard SL on Binance:</b> <code>${levels['sl']:.6f}</code> (<code>-{levels['risk_pct']}%</code>)\n"
                    f"• <b>Edge Thesis:</b> <i>{html.escape(cand['thesis'])}</i>\n\n"
                    f"🎯 <b>PROFIT TARGETS:</b>\n"
                    f"{tp_desc}\n\n"
                    f"🛡️ <i>Sentinel 8s radar is actively managing early cash milestones and micro-floors.</i>"
                )
            else:
                msg = (
                    f"🏆 <b>HIGH +EV SETUP DISCOVERED ({source_badge}) {exec_badge}</b>\n"
                    f"📊 <b>Profit Priority Index:</b> <b>+{item['profit_index']:.2f} EV</b>{cash_ev_line} | Score: <b>{quant_score*100:.0f}%</b>{prob_line}\n\n"
                    f"• <b>Contract:</b> <code>{sym}</code> ({side_badge})\n"
                    f"• <b>Allocated Capital:</b> <b>${pos_size_usd:.0f} USD</b> ({target_leverage}x Leverage)\n"
                    f"• <b>Metrics:</b> RSI 1H: <code>{item['rsi_1h']}</code> | FR: <code>{item['funding']:+.4f}%</code> | Depth: <code>{item['book_ratio']}x</code>\n"
                    f"• <b>Edge Thesis:</b> <i>{html.escape(cand['thesis'])}</i>\n\n"
                    f"📍 <b>BINANCE LIMIT BRACKETS:</b>\n"
                    f"1. <b>Entry Price:</b> <code>${levels['entry']:.6f}</code>\n"
                    f"2. <b>Stop-Loss:</b> <code>${levels['sl']:.6f}</code> (<code>-{levels['risk_pct']}%</code>)\n\n"
                    f"🎯 <b>PROFIT TARGETS:</b>\n"
                    f"{tp_desc}"
                )

            if chat_id and context:
                try:
                    await context.bot.send_message(chat_id=int(chat_id), text=msg, parse_mode="HTML")
                except Exception:
                    pass
            await asyncio.sleep(0.5)

        if is_manual_scan and emitted_count == 0 and chat_id and context:
            stand_msg = (
                f"📊 <b>UNIFIED EVALUATION REPORT</b>\n\n"
                f"• <b>Account Balance:</b> <code>${account_balance:.2f} USD</code> ({capital_info.get('mode', TRADING_MODE)})\n"
                f"• <b>BTC Context:</b> <code>{btc_regime['regime']}</code> (ADX: {btc_regime['adx']}, 24h: {btc_24h_pct:+.2f}%)\n"
                f"• <b>Macro Verdict:</b> <i>{html.escape(str(macro_decision.get('macro_verdict') or 'Stand aside'))}</i>\n"
                f"• <b>Whale Verdict:</b> <i>{html.escape(str(whale_decision.get('whale_verdict') or 'No anomalies'))}</i>\n"
                f"• <b>Scalp Verdict:</b> <i>{html.escape(str(scalp_decision.get('scalp_verdict') or 'No scalp triggers'))}</i>\n"
                f"• <b>Action:</b> ⚪ No setups passed the profit expectancy gate."
            )
            try:
                await context.bot.send_message(chat_id=int(chat_id), text=stand_msg, parse_mode="HTML")
            except Exception:
                pass

        total_duration = round(time.time() - t_start, 2)
        log_event("INFO", "PROFIT_ENGINE", f"Unified Hourly Scan completed in {total_duration}s. Emitted: {emitted_count}")

    except Exception as e_pipe:
        log_event("ERROR", "PROFIT_ENGINE", f"Discovery pipeline error: {e_pipe}")
    finally:
        with get_db_connection() as conn:
            conn.execute("UPDATE bot_state SET value = '0' WHERE key = 'eval_running'")

async def execute_hourly_discovery_pipeline(context: ContextTypes.DEFAULT_TYPE = None, is_manual_scan: bool = False):
    await execute_unified_hourly_discovery_pipeline(context, is_manual_scan=is_manual_scan, scan_type="ALL")

async def execute_whale_discovery_pipeline(context: ContextTypes.DEFAULT_TYPE = None):
    await execute_unified_hourly_discovery_pipeline(context, is_manual_scan=True, scan_type="WHALE")

async def execute_scalp_discovery_pipeline(context: ContextTypes.DEFAULT_TYPE = None):
    await execute_unified_hourly_discovery_pipeline(context, is_manual_scan=True, scan_type="SCALP")

def auth_guard(update: Update) -> bool:
    if not TELEGRAM_CHAT_ID:
        return True
    clean_target_id = str(TELEGRAM_CHAT_ID).strip()
    user_id = str(update.effective_user.id).strip() if update.effective_user else ""
    chat_id = str(update.effective_chat.id).strip() if update.effective_chat else ""

    if user_id == clean_target_id or chat_id == clean_target_id:
        return True

    print(f"[AUTH_GUARD] ⛔ Blocked command from unauthorized User ID: '{user_id}' (Chat ID: '{chat_id}'). Expected TELEGRAM_CHAT_ID: '{clean_target_id}'")
    return False

async def set_bot_menu_commands(application):
    commands = [
        BotCommand("scan", "Run regular CEX technical scan"),
        BotCommand("whale", "Scan Whale & Institutional Order Flow on Binance"),
        BotCommand("scalp", "Scan High-Speed Scalp Sniper Setups"),
        BotCommand("report", "View & download monthly performance CSV audit"),
        BotCommand("watchlist", "View active orders & positions with speed tag"),
        BotCommand("addwatch", "Add manual pair: /addwatch BTC LONG [entry] [sl] [tp1]"),
        BotCommand("unwatch", "Remove pair: /unwatch <coin>"),
        BotCommand("clearwatch", "Clear all items from watchlist"),
        BotCommand("enter", "Promote pending coin to active position"),
        BotCommand("start", "System status & resume"),
        BotCommand("stop", "Pause market scans"),
        BotCommand("ip", "Show current server Outbound IP for Binance whitelist"),
        BotCommand("news", "Review live X, CNN, BBC & Crypto risk headlines"),
        BotCommand("logs", "View recent logs"),
    ]
    try:
        await application.bot.set_my_commands(commands)
    except Exception:
        pass

async def start_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not auth_guard(update):
        user_id = update.effective_user.id if update.effective_user else "unknown"
        chat_id = update.effective_chat.id if update.effective_chat else "unknown"
        await update.message.reply_text(
            f"🔒 <b>Unauthorized Access</b>\n\n"
            f"• <b>Your Telegram User ID:</b> <code>{user_id}</code>\n"
            f"• <b>Your Chat ID:</b> <code>{chat_id}</code>\n\n"
            f"👉 Set <code>TELEGRAM_CHAT_ID={user_id}</code> in your Helipod Environment Variables to authorize your account.",
            parse_mode="HTML"
        )
        return

    with get_db_connection() as conn:
        conn.execute("INSERT OR REPLACE INTO bot_state (key, value) VALUES ('system_shutdown', '0')")
        conn.execute("INSERT OR REPLACE INTO bot_state (key, value) VALUES ('scanning_active', '1')")
        conn.execute("INSERT OR REPLACE INTO bot_state (key, value) VALUES ('eval_running', '0')")
    ip_addr = await asyncio.to_thread(get_outbound_ip_sync)
    cap = await asyncio.to_thread(fetch_current_account_capital)
    await update.message.reply_text(
        f"🟢 <b>System Active.</b> Hourly AI discovery and silent 8s Sentinel running.\n"
        f"• <b>Mode / Balance:</b> <code>{cap.get('mode')}</code> (<code>${cap.get('total', 0.0):.2f} USD</code>)\n"
        f"• <b>Server Outbound IP:</b> <code>{ip_addr}</code>",
        parse_mode="HTML"
    )

async def stop_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not auth_guard(update): return
    with get_db_connection() as conn:
        conn.execute("INSERT OR REPLACE INTO bot_state (key, value) VALUES ('scanning_active', '0')")
    await update.message.reply_text("🟡 <b>Scanning Paused.</b> Sentinel remains active to manage open positions.", parse_mode="HTML")

async def scan_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not auth_guard(update): return
    status_msg = await update.message.reply_text("🔍 <b>Evaluating Real-Time Microstructure...</b>", parse_mode="HTML")
    await execute_hourly_discovery_pipeline(context, is_manual_scan=True)
    try:
        await status_msg.delete()
    except Exception:
        pass

async def whale_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not auth_guard(update): return
    status_msg = await update.message.reply_text("🐋 <b>Scanning Binance Derivatives Whale Footprints...</b>", parse_mode="HTML")
    await execute_whale_discovery_pipeline(context)
    try:
        await status_msg.delete()
    except Exception:
        pass

async def scalp_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not auth_guard(update): return
    status_msg = await update.message.reply_text("⚡ <b>Scanning High-Speed Scalp Sniper Opportunities...</b>", parse_mode="HTML")
    await execute_scalp_discovery_pipeline(context)
    try:
        await status_msg.delete()
    except Exception:
        pass

async def report_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not auth_guard(update): return
    
    rep = generate_monthly_performance_report()
    pnl_color = "🟢" if rep["net_pnl"] >= 0 else "🔴"
    
    summary_text = (
        f"📊 <b>MONTHLY PERFORMANCE AUDIT ({rep['month'].upper()})</b>\n"
        f"<i>Cycle Baseline: {rep['start_date']} (Resets monthly)</i>\n\n"
        f"💰 <b>ACCOUNT CAPITAL & TELEMETRY:</b>\n"
        f"• <b>Total Balance:</b> <code>${rep['capital_usd']:.2f} USD</code> ({rep['mode']})\n"
        f"• <b>Free Margin:</b> <code>${rep['free_margin_usd']:.2f} USD</code>\n"
        f"• <b>Market Regime:</b> <code>{rep['regime']}</code>\n\n"
        f"🔍 <b>DISCOVERY METRICS:</b>\n"
        f"• <b>Total AI Scans:</b> <code>{rep['total_scans']}</code> cycles\n"
        f"• <b>Signals Produced:</b> <code>{rep['total_signals']}</code> setups\n"
        f"• <b>Active Positions:</b> <code>{rep['active_positions']}</code> live | <b>Pending:</b> <code>{rep['pending_orders']}</code>\n\n"
        f"📈 <b>EXECUTION OUTCOMES:</b>\n"
        f"• <b>Closed Trades:</b> <code>{rep['total_closed']}</code> (Wins: <code>{rep['wins']}</code> | Losses: <code>{rep['losses']}</code>)\n"
        f"• <b>Win Rate:</b> <b>{rep['win_rate']}%</b>\n"
        f"• <b>Avg Win:</b> <code>+{rep['avg_win']:.2f}%</code> | <b>Avg Loss:</b> <code>{rep['avg_loss']:.2f}%</code>\n"
        f"• <b>Net Realized PnL:</b> {pnl_color} <b>{rep['net_pnl']:+.2f}%</b>\n\n"
        f"📥 <i>Attached CSV contains full debug variables (RSI, Funding, Depth Ratio, Whale L/S, Leverage, EV).</i>"
    )
    await update.message.reply_text(summary_text, parse_mode="HTML")

    try:
        csv_bytes, filename = export_monthly_report_csv()
        await update.message.reply_document(
            document=io.BytesIO(csv_bytes),
            filename=filename,
            caption=f"📄 Complete Trade Audit Ledger for {rep['month']}."
        )
    except Exception as e:
        await update.message.reply_text(f"⚠️ Could not generate CSV file: {e}")

async def watchlist_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not auth_guard(update): return
    watched = get_active_watched_signals()
    if not watched:
        await update.message.reply_text("📋 <b>Watchlist Empty.</b> No active pending orders or live positions.", parse_mode="HTML")
        return

    cards = []
    for item in watched:
        sym = item["symbol"]
        act = item["action"]
        entry = float(item["entry_limit"] or 0.0)
        current_sl = float(item["current_sl"] or 0.0)
        t1 = float(item["target_1"] or 0.0)
        t2 = float(item["target_2"] or 0.0)
        t3 = float(item["target_3"] or 0.0)
        stage = int(item["stage"] or 0)
        speed = item["trade_speed"] or "FAST TRADE"
        trend = item["coin_trend"] or "NEUTRAL"
        tag = item["movement_tag"] or ""

        if speed == "SCALP TRADE":
            speed_badge = "⚡ <b>[SCALP TRADE]</b>"
        elif speed == "FAST TRADE":
            speed_badge = "🚀 <b>[FAST TRADE]</b>"
        else:
            speed_badge = "⏳ <b>[SLOW TRADE]</b>"

        stage_desc = "⏳ Pending Limit Order" if stage == 0 else f"🟢 Active Position (Stage {stage})"

        if trend == "WHALE_FLOW":
            mode_badge = "🐋 WHALE"
        elif "SCALP" in trend:
            mode_badge = "🎯 SCALP SNIPER"
        else:
            mode_badge = "📈 REGULAR"

        card = (
            f"<b>{sym}</b> (<code>{act}</code>) — {speed_badge} | {mode_badge}\n"
            f"• <b>Status:</b> {stage_desc} {tag}\n"
            f"• <b>Entry:</b> <code>${entry:.6f}</code> | <b>SL:</b> <code>${current_sl:.6f}</code>\n"
            f"• <b>Targets:</b> TP1: <code>${t1:.6f}</code> | TP2: <code>${t2:.6f}</code> | TP3: <code>${t3:.6f}</code>"
        )
        cards.append(card)

    await update.message.reply_text("\n\n".join(cards), parse_mode="HTML")

async def addwatch_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not auth_guard(update) or not context.args or len(context.args) < 2:
        await update.message.reply_text(
            "ℹ️ <b>Usage:</b> <code>/addwatch &lt;COIN&gt; &lt;LONG|SHORT&gt; [ENTRY] [SL] [TP1] [FAST|SLOW]</code>\n"
            "• Example: <code>/addwatch SOL LONG</code> (Auto-computes brackets as FAST TRADE)\n"
            "• Example: <code>/addwatch ETH SHORT 2500 2560 2420 SLOW</code>",
            parse_mode="HTML"
        )
        return

    raw_coin = context.args[0]
    direction = context.args[1].upper()
    if direction not in ["LONG", "SHORT"]:
        await update.message.reply_text("❌ Direction must be LONG or SHORT.", parse_mode="HTML")
        return

    bridge = bridge_symbol_formats(raw_coin)
    sym = bridge["ccxt"]

    curr_price = await asyncio.to_thread(fetch_real_perp_market_price, sym)
    if curr_price <= 0:
        await update.message.reply_text(f"❌ Could not fetch market price for <code>{sym}</code>.", parse_mode="HTML")
        return

    c1h = await asyncio.to_thread(fetch_candles, sym, "1h", 25)
    atr_1h = calculate_atr(c1h, 14) if c1h else (curr_price * 0.02)

    speed_choice = "FAST TRADE"
    if len(context.args) >= 6:
        if context.args[5].upper() == "SLOW":
            speed_choice = "SLOW TRADE"

    if len(context.args) >= 5:
        try:
            entry = float(context.args[2])
            sl = float(context.args[3])
            t1 = float(context.args[4])
            risk_dist = abs(entry - sl)
            t2 = round(entry + (1.8 * risk_dist), 6) if direction == "LONG" else round(entry - (1.8 * risk_dist), 6)
            t3 = round(entry + (2.8 * risk_dist), 6) if direction == "LONG" else round(entry - (2.8 * risk_dist), 6)
        except ValueError:
            await update.message.reply_text("❌ Invalid numeric prices provided.", parse_mode="HTML")
            return
    else:
        levels = calculate_deterministic_trade_levels(curr_price, atr_1h, direction, curr_price, "SWEEP_REVERSION")
        entry = levels["entry"]
        sl = levels["sl"]
        t1 = levels["t1"]
        t2 = levels["t2"]
        t3 = levels["t3"]

    cap_info = fetch_current_account_capital()
    pos_size_usd = calculate_dynamic_position_size(0.85, abs(entry - sl) / entry * 100.0 if entry > 0 else 1.2, balance=float(cap_info.get("total") or 0.0))
    exec_qty = format_order_quantity(sym, pos_size_usd, entry)
    entry_oid = ""
    sl_id = ""
    tp1_id = ""
    tp2_id = ""
    tp3_id = ""
    init_stage = 0

    if TRADING_MODE in ("LIVE", "TESTNET"):
        is_imm = ((curr_price <= entry) if direction == "LONG" else (curr_price >= entry)) or TRADE_ENTRY_TYPE == "MARKET"
        if is_imm:
            init_stage = 1
            m_res = await asyncio.to_thread(place_binance_market_entry, sym, direction, pos_size_usd, DEFAULT_LEVERAGE)
            entry_oid = m_res.get("id", "")
            if float(m_res.get("filled", 0.0)) <= 0:
                await update.message.reply_text(f"❌ Market entry failed on <code>{sym}</code>. Watchlist not modified.", parse_mode="HTML")
                return
            exec_qty = float(m_res["filled"])
            if float(m_res.get("price", 0.0)) > 0:
                entry = float(m_res["price"])
            brackets = await asyncio.to_thread(place_binance_tp_sl_brackets, sym, direction, exec_qty, sl, t1, t2, t3)
            sl_id = brackets["sl_id"]
            tp1_id = brackets["tp1_id"]
            tp2_id = brackets["tp2_id"]
            tp3_id = brackets["tp3_id"]
        else:
            entry_oid = await asyncio.to_thread(place_binance_entry_limit, sym, direction, pos_size_usd, entry, DEFAULT_LEVERAGE)
            if not entry_oid:
                await update.message.reply_text(f"❌ Limit entry placement failed on <code>{sym}</code>.", parse_mode="HTML")
                return
            pos_check = await asyncio.to_thread(fetch_live_binance_position, sym)
            if pos_check.get("ok") and float(pos_check.get("contracts") or 0.0) > 0:
                init_stage = 1
                exec_qty = float(pos_check["contracts"])
                if float(pos_check.get("entryPrice") or 0.0) > 0:
                    entry = float(pos_check["entryPrice"])
                brackets = await asyncio.to_thread(place_binance_tp_sl_brackets, sym, direction, exec_qty, sl, t1, t2, t3)
                sl_id = brackets["sl_id"]
                tp1_id = brackets["tp1_id"]
                tp2_id = brackets["tp2_id"]
                tp3_id = brackets["tp3_id"]

    upsert_watched_signal(
        sym, direction, entry, sl, t1, t2, t3, atr_1h, pos_size_usd,
        speed_choice, "MANUAL", "Manual Telegram Watchlist Insertion", confidence=0.85,
        stage_init=init_stage, binance_entry_order_id=entry_oid, executed_qty=exec_qty,
        leverage=DEFAULT_LEVERAGE, binance_sl_order_id=sl_id,
        binance_tp1_id=tp1_id, binance_tp2_id=tp2_id, binance_tp3_id=tp3_id
    )

    speed_icon = "⚡" if speed_choice == "FAST TRADE" else "⏳"
    await update.message.reply_text(
        f"✅ <b>Added to Watchlist:</b> <code>{sym}</code> ({direction}) | {speed_icon} <b>[{speed_choice}]</b>\n\n"
        f"• <b>Entry:</b> ${entry:.6f} {'(Filled)' if init_stage == 1 else '(Limit)'}\n"
        f"• <b>Stop-Loss:</b> ${sl:.6f} {'✅' if sl_id else ''}\n"
        f"• <b>TP1:</b> ${t1:.6f} {'✅' if tp1_id else ''} | <b>TP2:</b> ${t2:.6f} {'✅' if tp2_id else ''} | <b>TP3:</b> ${t3:.6f} {'✅' if tp3_id else ''}\n"
        f"👉 Sentinel will defend this trade on every 8s tick.",
        parse_mode="HTML"
    )

async def enter_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not auth_guard(update) or not context.args: return
    raw_coin = context.args[0]
    bridge = bridge_symbol_formats(raw_coin)
    target_sym = bridge["ccxt"]

    with get_db_connection() as conn:
        c = conn.cursor()
        c.execute("SELECT * FROM watched_signals WHERE (symbol = ? OR symbol LIKE ?) AND status = 'WATCHING'", (target_sym, f"%{bridge['base']}%"))
        row = c.fetchone()
        if not row:
            await update.message.reply_text(f"❌ <code>{raw_coin.upper()}</code> not on watchlist.", parse_mode="HTML")
            return

        curr_price = await asyncio.to_thread(fetch_real_perp_market_price, row["symbol"])
        c1h = await asyncio.to_thread(fetch_candles, row["symbol"], "1h", 25)
        atr_1h = calculate_atr(c1h, 14) if c1h else (curr_price * 0.018)
        levels = calculate_deterministic_trade_levels(curr_price, atr_1h, row["action"], curr_price, "TREND_MOMENTUM")

        sl_id = ""
        tp1_id = ""
        tp2_id = ""
        tp3_id = ""
        exec_qty = float(row["executed_qty"] or 0.0)
        pos_size = float(row["position_size_usd"] or 500.0)
        if TRADING_MODE in ("LIVE", "TESTNET"):
            old_entry_id = str(row["binance_entry_order_id"] or "")
            if old_entry_id:
                await asyncio.to_thread(cancel_binance_order, row["symbol"], old_entry_id)
            lev = int(row["leverage"] or DEFAULT_LEVERAGE)
            m_res = await asyncio.to_thread(place_binance_market_entry, row["symbol"], row["action"], pos_size, lev)
            if float(m_res.get("filled", 0.0)) <= 0:
                await update.message.reply_text(f"❌ Market entry failed on <code>{row['symbol']}</code>. Position not activated.", parse_mode="HTML")
                return
            exec_qty = float(m_res["filled"])
            curr_price = float(m_res.get("price") or curr_price)
            levels = calculate_deterministic_trade_levels(curr_price, atr_1h, row["action"], curr_price, "TREND_MOMENTUM")
            brackets = await asyncio.to_thread(
                place_binance_tp_sl_brackets,
                row["symbol"], row["action"], exec_qty, levels["sl"], levels["t1"], levels["t2"], levels["t3"]
            )
            sl_id = brackets["sl_id"]
            tp1_id = brackets["tp1_id"]
            tp2_id = brackets["tp2_id"]
            tp3_id = brackets["tp3_id"]

        conn.execute("""
            UPDATE watched_signals 
            SET stage = 1, entry_limit = ?, initial_sl = ?, current_sl = ?, target_1 = ?, target_2 = ?, target_3 = ?, highest_favorable_price = ?, executed_qty = ?, binance_sl_order_id = ?, binance_tp1_id = ?, binance_tp2_id = ?, binance_tp3_id = ?, last_updated = CURRENT_TIMESTAMP 
            WHERE id = ?
        """, (curr_price, levels["sl"], levels["sl"], levels["t1"], levels["t2"], levels["t3"], curr_price, exec_qty, sl_id, tp1_id, tp2_id, tp3_id, row["id"]))

    sl_note = f" (Placed on Binance: {sl_id})" if sl_id else ""
    await update.message.reply_text(
        f"🟢 <b>ACTIVATED ON BOT — {row['symbol']}</b> (⚡ FAST TRADE)\n\n"
        f"• <b>Fill Mark:</b> ${curr_price:.6f}\n"
        f"• <b>Hard SL:</b> ${levels['sl']:.6f}{sl_note}\n"
        f"• <b>Set TPs:</b> TP1: ${levels['t1']:.6f} {'✅' if tp1_id else ''} | TP2: ${levels['t2']:.6f} {'✅' if tp2_id else ''} | TP3: ${levels['t3']:.6f} {'✅' if tp3_id else ''}",
        parse_mode="HTML"
    )

async def unwatch_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not auth_guard(update) or not context.args: return
    removed = remove_watched_signal_by_symbol(context.args[0])
    if removed > 0:
        await update.message.reply_text(f"🗑️ <b>Removed {context.args[0].upper()} from tracking.</b> Cancel orders on Binance if needed.", parse_mode="HTML")
    else:
        await update.message.reply_text("ℹ️ Coin not found on watchlist.", parse_mode="HTML")

async def clearwatch_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not auth_guard(update): return
    count = clear_all_watched_signals()
    await update.message.reply_text(f"🧹 <b>Cleared {count} item(s) from watchlist.</b> Slots are now completely open.", parse_mode="HTML")

async def logs_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not auth_guard(update): return
    log_rows = get_recent_system_logs(limit=10)
    lines = [f"<code>[{r['timestamp'].split(' ')[1]}]</code> <b>{r['component']}:</b> {html.escape(r['message'])}" for r in reversed(log_rows)]
    await update.message.reply_text("\n".join(lines) if lines else "No logs recorded.", parse_mode="HTML")

async def ip_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not auth_guard(update): return
    outbound_ip = "Unknown"
    async with aiohttp.ClientSession() as session:
        for url in ("https://api.ipify.org", "https://ifconfig.me/ip", "https://icanhazip.com"):
            try:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=4.0)) as resp:
                    if resp.status == 200:
                        txt = (await resp.text()).strip()
                        if txt:
                            outbound_ip = txt
                            break
            except Exception:
                continue
    await update.message.reply_text(
        f"🌐 <b>Server Outbound IP:</b> <code>{outbound_ip}</code>\n\n"
        f"👉 Copy this IP into <b>Binance API Management → Restrict access to trusted IPs only</b> and ensure <b>Enable Futures</b> is checked.",
        parse_mode="HTML"
    )

async def news_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not auth_guard(update): return
    await update.message.reply_text("🗞️ Scanning live online news across <b>X, CNN, BBC &amp; Crypto wires</b>...", parse_mode="HTML")
    intel = await fetch_live_world_and_crypto_news(force_refresh=True)
    sc = intel.get("source_counts") or {}
    risk = intel.get("risk_level", "NORMAL")
    bias = intel.get("macro_bias", "NEUTRAL")
    badge = "🔴" if risk == "SYSTEMIC_SHOCK" else ("🟡" if risk == "ELEVATED_CAUTION" else "🟢")
    lines = [
        f"{badge} <b>ONLINE NEWS RISK SHIELD</b> ({intel.get('fetched_at', '')})",
        f"• <b>Risk Level:</b> <code>{risk}</code> | <b>Macro Bias:</b> <code>{bias}</code>",
        f"• <b>Fresh (&lt;6h) Matches:</b> X={sc.get('X',0)} | CNN={sc.get('CNN',0)} | BBC={sc.get('BBC',0)} | Crypto={sc.get('CRYPTO',0)}",
    ]
    if intel.get("shock_headlines"):
        lines.append("\n⚠️ <b>Critical Shocks (&lt;=3h):</b>")
        for h in intel["shock_headlines"][:3]:
            lines.append(f"• {html.escape(h)}")
    if intel.get("coin_risk_map"):
        lines.append("\n🚫 <b>Coin-Specific Hazards (LONGs Blocked):</b>")
        for tk, alerts in list(intel["coin_risk_map"].items())[:4]:
            lines.append(f"• <b>{tk}:</b> {html.escape(alerts[0])}")
    if intel.get("headlines"):
        lines.append("\n📰 <b>Top Relevant Headlines:</b>")
        for h in intel["headlines"][:6]:
            lines.append(f"• {html.escape(h)}")
    else:
        lines.append("\n✅ No high-impact macro or crypto risk headlines in the last 6 hours.")
    await update.message.reply_text("\n".join(lines), parse_mode="HTML")

async def scheduled_hourly_scan_job(context: ContextTypes.DEFAULT_TYPE):
    try:
        await execute_hourly_discovery_pipeline(context, is_manual_scan=False)
    except Exception as e:
        log_event("ERROR", "JOB_QUEUE", f"Error in scheduled hourly scan: {e}")

def main():
    if not TELEGRAM_BOT_TOKEN:
        log_event("WARN", "AI_SCANNER", "TELEGRAM_BOT_TOKEN is not set. Standing by until credentials are configured.")
        while True:
            time.sleep(60)
    if not DEEPSEEK_API_KEY:
        log_event("WARN", "AI_SCANNER", "DEEPSEEK_API_KEY is not set. AI evaluations will return HOLD until configured.")

    app = ApplicationBuilder().token(TELEGRAM_BOT_TOKEN).post_init(set_bot_menu_commands).build()
    app.add_handler(CommandHandler("start", start_cmd))
    app.add_handler(CommandHandler("stop", stop_cmd))
    app.add_handler(CommandHandler("scan", scan_cmd))
    app.add_handler(CommandHandler("whale", whale_cmd))
    app.add_handler(CommandHandler("scalp", scalp_cmd))
    app.add_handler(CommandHandler("report", report_cmd))
    app.add_handler(CommandHandler("watchlist", watchlist_cmd))
    app.add_handler(CommandHandler("addwatch", addwatch_cmd))
    app.add_handler(CommandHandler("unwatch", unwatch_cmd))
    app.add_handler(CommandHandler("clearwatch", clearwatch_cmd))
    app.add_handler(CommandHandler("enter", enter_cmd))
    app.add_handler(CommandHandler("logs", logs_cmd))
    app.add_handler(CommandHandler("ip", ip_cmd))
    app.add_handler(CommandHandler("news", news_cmd))

    if app.job_queue:
        app.job_queue.run_repeating(
            scheduled_hourly_scan_job,
            interval=SCAN_INTERVAL_SECONDS,
            first=20
        )

    log_event("INFO", "AI_SCANNER", f"🚀 [{BOT_NAME}] Hourly AI Scanner Active.")
    app.run_polling(drop_pending_updates=True)

if __name__ == "__main__":
    main()
