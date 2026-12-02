import os
import json
import time
import csv
from datetime import datetime, timezone
from pathlib import Path
from signal_logger import log_new_signal, evaluate_signal
from feature_logger import append_features_row
from candidate_logger import append_candidate_row

import websocket
from dotenv import load_dotenv

from analysis import analyze_candle
from patterns import (
    bullish_engulfing,
    bearish_engulfing,
    is_doji,
    is_hammer,
    is_shooting_star,
)

from decision_engine import make_decision
from trend import detect_trend

# 🔍 DEBUG: confirm correct logger file
import signal_logger
print("📂 USING LOGGER:", signal_logger.__file__)

load_dotenv()

TOKEN = os.getenv("DERIV_TOKEN", "").strip()
APP_ID = os.getenv("APP_ID", "1089").strip()
SYMBOL = os.getenv("SYMBOL", "R_100").strip()

if not TOKEN:
    raise SystemExit("DERIV_TOKEN missing. Put it in .env")

WS_URL = f"wss://ws.derivws.com/websockets/v3?app_id={APP_ID}"

BASE_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = BASE_DIR / "data"
LOGS_DIR = BASE_DIR / "logs"

LOGS_DIR.mkdir(parents=True, exist_ok=True)

LOG_FILE = LOGS_DIR / "collector_log.txt"


def log(msg):
    ts = datetime.now(timezone.utc).isoformat()
    with LOG_FILE.open("a", encoding="utf-8") as f:
        f.write(f"[{ts}] {msg}\n")


def utc_day():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def ticks_path(symbol):
    symbol_dir = DATA_DIR / symbol / "ticks"
    symbol_dir.mkdir(parents=True, exist_ok=True)

    return symbol_dir / f"{utc_day()}_ticks.csv"


def candles_path(symbol):
    symbol_dir = DATA_DIR / symbol / "candles_1m"
    symbol_dir.mkdir(parents=True, exist_ok=True)

    return symbol_dir / f"{utc_day()}_candles_1m.csv"


def append_csv(path, header, row):
    new_file = not path.exists()
    with path.open("a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if new_file:
            w.writerow(header)
        w.writerow(row)


# Assets we want to collect
SYMBOLS = [
    "R_100",
    "frxEURUSD",
    "frxGBPUSD",
    "frxUSDJPY",
]

# Per-asset state
asset_state = {
    symbol: {
        "current_minute": None,
        "ohlc": None,
        "last_print_epoch": None,
        "last_tick_epoch": None,
        "recent_candles": [],

        #NEW
        "previous_analysis": None,
    }
    for symbol in SYMBOLS
}

# Health state
last_tick_time = time.time()


def minute_bucket(epoch):
    return epoch - (epoch % 60)


def on_open(ws):
    print("WebSocket opened. Authorizing...")
    log("WebSocket opened.")
    ws.send(json.dumps({"authorize": TOKEN}))


def on_message(ws, message):
    global last_tick_time

    data = json.loads(message)
    msg_type = data.get("msg_type")

    if msg_type == "error":
        print("API ERROR:", data.get("error"))
        log(f"API ERROR: {data.get('error')}")
        return

    if msg_type == "authorize":
        print("Authorized.")
        log("Authorized.")

        for symbol in SYMBOLS:
            print("Subscribing:", symbol)
            ws.send(json.dumps({
                "ticks": symbol,
                "subscribe": 1
            }))

        return

    if msg_type != "tick":
        return

    if "tick" not in data:
        return

    last_tick_time = time.time()

    tick = data["tick"]

    symbol = tick["symbol"]
    state = asset_state[symbol]

    epoch = int(tick["epoch"])

    quote = float(tick.get("quote", 0))
    if quote == 0:
        return

    bid = float(tick.get("bid", 0))
    ask = float(tick.get("ask", 0))
    pip_size = int(tick.get("pip_size", 0))

    spread = round(ask - bid, pip_size)

    # ----------- GAP PROTECTION (FIXED) -----------
    if state["last_tick_epoch"] is not None:
        gap = epoch - state["last_tick_epoch"]
        if gap > 5:
            print(f"⚠️ GAP DETECTED ({gap}s) — skipping candle")
            log(f"GAP DETECTED: {gap}s")

            state["current_minute"] = minute_bucket(epoch)
            state["ohlc"] = {
                "open": quote,
                "high": quote,
                "low": quote,
                "close": quote,

                "tick_count": 1,

                "spread_open": spread,
                "spread_close": spread,
                "spread_min": spread,
                "spread_max": spread,
                "spread_sum": spread,
            }
            state["last_tick_epoch"] = epoch
            return

    state["last_tick_epoch"] = epoch
    # ---------------------------------------------

    append_csv(
        ticks_path(symbol),
        header=[
            "epoch",
            "iso_time_utc",
            "symbol",
            "bid",
            "ask",
            "quote",
            "spread",
            "pip_size",
        ],
        row=[
            epoch,
            datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat(),
            symbol,
            bid,
            ask,
            quote,
            spread,
            pip_size,
        ],
    )

    if state["last_print_epoch"] != epoch:
        print(f"[{symbol}] tick:", epoch, quote)
        state["last_print_epoch"] = epoch

    m = minute_bucket(epoch)

    if state["current_minute"] is None:
        state["current_minute"] = m
        state["ohlc"] = {
            "open": quote,
            "high": quote,
            "low": quote,
            "close": quote,

            "tick_count": 1,

            "spread_open": spread,
            "spread_close": spread,
            "spread_min": spread,
            "spread_max": spread,
            "spread_sum": spread,
        }
        return
    
    if m == state["current_minute"]:
        state["ohlc"]["high"] = max(state["ohlc"]["high"], quote)
        state["ohlc"]["low"] = min(state["ohlc"]["low"], quote)
        state["ohlc"]["close"] = quote
        state["ohlc"]["tick_count"] += 1

        state["ohlc"]["spread_close"] = spread
        state["ohlc"]["spread_min"] = min(state["ohlc"]["spread_min"], spread)
        state["ohlc"]["spread_max"] = max(state["ohlc"]["spread_max"], spread)
        state["ohlc"]["spread_sum"] += spread
        return
    
    if state["ohlc"] is None:
        return
    
    open_time = state["current_minute"]
    
    open_time_utc = datetime.fromtimestamp(
        open_time,
        tz=timezone.utc
    ).isoformat()

    candle_close = state["ohlc"]["close"]
    evaluate_signal(symbol, candle_close)

    append_csv(
        candles_path(symbol),
        header=["open_time_epoch", "open_time_utc", "symbol", "open", "high", "low", "close", "tick_count"],
        row=[
            open_time,
            open_time_utc,
            symbol,
            state["ohlc"]["open"],
            state["ohlc"]["high"],
            state["ohlc"]["low"],
            state["ohlc"]["close"],
            state["ohlc"]["tick_count"],
        ],
    )

    state["recent_candles"].append(
        {
            "open": state["ohlc"]["open"],
            "high": state["ohlc"]["high"],
            "low": state["ohlc"]["low"],
            "close": state["ohlc"]["close"],
        }
    )

    if len(state["recent_candles"]) > 30:
        state["recent_candles"].pop(0)

    analysis = analyze_candle(state["ohlc"])

    print(
        f"[{symbol}] "
        f"CANDLE | {analysis['color']} | "
        f"Strength: {analysis['strength']} | "
        f"BodyRatio: {analysis['body_ratio']}"
    )

    trend = detect_trend(state["recent_candles"], lookback=5)
    print(f"[{symbol}] 📈 TREND:", trend)

    patterns = []

    if len(state["recent_candles"]) >= 2:
        prev = state["recent_candles"][-2]
        curr = state["recent_candles"][-1]

        if bullish_engulfing(prev, curr):
            patterns.append("🟢 Bullish Engulfing")
        if bearish_engulfing(prev, curr):
            patterns.append("🔴 Bearish Engulfing")

    curr_closed = state["recent_candles"][-1]

    if is_doji(curr_closed):
        patterns.append("⚪ Doji")
    if is_hammer(curr_closed):
        patterns.append("🟢 Hammer")
    if is_shooting_star(curr_closed):
        patterns.append("🔴 Shooting Star")

    patterns_text = " | ".join(patterns)

    if patterns_text:
        print(f"[{symbol}] PATTERNS:", patterns_text)

    decision = make_decision(patterns, analysis, trend)
    print(f"[{symbol}] 🧠 DECISION:", decision)

    if decision in ("CALL", "PUT"):
        log_new_signal(
            symbol=symbol,
            trend=trend,
            patterns=patterns,
            strength=analysis["strength"],
            decision=decision,
            entry_price=quote,
        )
        print(f"[{symbol}] 📝 SIGNAL LOGGED:", decision, "| entry =", quote)

    spread_mean = (
        state["ohlc"]["spread_sum"]
        / state["ohlc"]["tick_count"]
    )

    previous = state["previous_analysis"]

    previous_trend = previous["trend"] if previous else ""
    previous_patterns = previous["patterns"] if previous else ""
    previous_color = previous["color"] if previous else ""
    previous_strength = previous["strength"] if previous else ""

    append_features_row(symbol, {
        "candle_open_time_utc": open_time_utc,
        "candle_open_time_epoch": open_time,
        "symbol": symbol,
        "open": state["ohlc"]["open"],
        "high": state["ohlc"]["high"],
        "low": state["ohlc"]["low"],
        "close": state["ohlc"]["close"],
        "tick_count": state["ohlc"]["tick_count"],
        "trend": trend,
        "patterns": patterns_text,
        "color": analysis["color"],
        "strength": analysis["strength"],
        "body": analysis["body"],
        "range": analysis["range"],
        "upper_wick": analysis["upper_wick"],
        "lower_wick": analysis["lower_wick"],
        "body_ratio": analysis.get("body_ratio", ""),

        "spread_open": state["ohlc"]["spread_open"],
        "spread_close": state["ohlc"]["spread_close"],
        "spread_min": state["ohlc"]["spread_min"],
        "spread_max": state["ohlc"]["spread_max"],
        "spread_mean": spread_mean,

        "previous_trend": previous_trend,
        "previous_patterns": previous_patterns,
        "previous_color": previous_color,
        "previous_strength": previous_strength,

        "score_total": "",
        "score_breakdown": "",
        "decision": decision,
    })

    append_candidate_row(symbol, {
        "candle_open_time_utc": open_time_utc,
        "candle_open_time_epoch": open_time,
        "symbol": symbol,
        "open": state["ohlc"]["open"],
        "high": state["ohlc"]["high"],
        "low": state["ohlc"]["low"],
        "close": state["ohlc"]["close"],
        "tick_count": state["ohlc"]["tick_count"],
        "trend": trend,
        "patterns": patterns_text,
        "color": analysis["color"],
        "strength": analysis["strength"],
        "body": analysis.get("body", ""),
        "range": analysis.get("range", ""),
        "upper_wick": analysis.get("upper_wick", ""),
        "lower_wick": analysis.get("lower_wick", ""),
        "body_ratio": analysis.get("body_ratio", ""),
        "decision": decision,
    })

# Save this candle's analysis for the next candle
    state["previous_analysis"] = {
        "trend": trend,
        "patterns": patterns_text,
        "color": analysis["color"],
        "strength": analysis["strength"],
    }

    state["current_minute"] = m
    state["ohlc"] = {
        "open": quote,
        "high": quote,
        "low": quote,
        "close": quote,

        "tick_count": 1,

        "spread_open": spread,
        "spread_close": spread,
        "spread_min": spread,
        "spread_max": spread,
        "spread_sum": spread,
    }


def on_error(ws, error):
    print("WS error:", error)
    log(f"WS error: {error}")


def on_close(ws, code, msg):
    print(f"WS closed ({code}): {msg}")
    log(f"WS closed ({code}): {msg}")


def run_forever():
    backoff = 1
    while True:
        print("Connecting:", WS_URL, "| Symbols:", SYMBOLS)
        log("Connecting...")
        try:
            ws = websocket.WebSocketApp(
                WS_URL,
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
            )

            ws.run_forever(ping_interval=30, ping_timeout=10)

        except Exception as e:
            print("Reconnect exception:", e)
            log(f"Reconnect exception: {e}")

        if time.time() - last_tick_time > 30:
            print("⚠️ No ticks for 30s — connection may be stale.")
            log("No ticks for 30s — connection may be stale.")

        print(f"Reconnecting in {backoff}s...")
        time.sleep(backoff)
        backoff = min(backoff * 2, 30)


if __name__ == "__main__":
    run_forever()