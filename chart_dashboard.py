"""
Auto-refreshing Candlestick Chart Dashboard for dbo.BybitKlineOHLCV.

Key design goals:
1. Subset-only data loading:
   - Initial load queries only a bounded time window (default: last 1 day, up to 7 days max).
   - Each auto-refresh cycle queries ONLY delta rows (OpenTimeUtc >= last_seen_time),
     typically returning just 1-2 rows (the active forming candle + any newly opened bar).
2. Partial UI refresh:
   - The page shell, controls, zoom/pan state, and notes stay untouched.
   - Only the live KPI numbers and the latest candle/volume bars update in place
     via Lightweight Charts `series.update(...)`.

Usage:
    python chart_dashboard.py
    Then open http://127.0.0.1:8050 in your browser.
"""

from __future__ import annotations

import argparse
import json
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import pyodbc

import order_db
import reports_page

try:
    import delta_service
    _DELTA_IMPORT_ERROR: str | None = None
except Exception as _exc:
    delta_service = None
    _DELTA_IMPORT_ERROR = str(_exc)

# --- Configuration (matches app.py) ---
HOST = os.getenv("DASHBOARD_HOST", "127.0.0.1")
PORT = int(os.getenv("DASHBOARD_PORT", "8050"))

DEFAULT_SYMBOLS = ["BTCUSDT", "ETHUSDT"]
DEFAULT_INTERVALS = ["1", "3", "5", "15", "60", "D"]
MIN_DAYS = 1
DEFAULT_DAYS = 1
MAX_DAYS = 7
SIGNAL_STORED_PROC = "dbo.prGenerateSignal"
SIGNAL_REFRESH_MS = 5000  # Refresh stored-proc signals every 5s without blocking 1s candle ticks

SQL_CONN_STR = (
    "DRIVER={ODBC Driver 17 for SQL Server};"
    "SERVER=localhost;"
    "DATABASE=Crypto;"
    "Trusted_Connection=yes;"
)

_thread_local = threading.local()

# --- Delta Exchange Order & Auto-Trade State (Thread-Safe) ---
_trade_lock = threading.RLock()
_auto_trade_config: dict = {
    "enabled": False,       # Always OFF by default for safety
    "size": 1,
    "order_type": "market", # "market" or "limit"
    "leverage": None,       # None = use configured symbol leverage
    "armed_since_ts": None,
    "auto_sell_after_buy": False,         # OFF by default: single-order mode
    "auto_sell_enabled_since_ts": None,
    "balance_divisor": 1.0,             # Divide available margin across N trades (1 = full)
}
_auto_trade_seq: int = 0
_active_symbol_ctx: dict = {
    "chart_symbol": "ETHUSDT",
    "delta_symbol": "ETHUSD",
}
_incoming_alerts: list[dict] = []
_alert_seq: int = 0
_seen_signal_keys: set[tuple[str, int, str]] = set()
_executed_signal_keys: set[tuple[str, int, str]] = set()
_pending_auto_sell_first_seen: dict[tuple[str, int, str], float] = {}
_last_auto_buy_ts_by_symbol: dict[str, float] = {}
AUTO_SELL_RETRY_WINDOW_SEC = 45.0
_execution_log: list[dict] = []


def _load_persisted_auto_trade_settings() -> None:
    """Sync persisted AutoSellAfterBuy setting from dbo.AutoTradeSettings into memory."""
    try:
        settings = order_db.get_auto_trade_settings(default_auto_sell=False)
        enabled_flag = bool(settings.get("auto_sell_after_buy", False))
        enabled_dt = _parse_utc_datetime(settings.get("auto_sell_enabled_at_utc"))
        with _trade_lock:
            _auto_trade_config["auto_sell_after_buy"] = enabled_flag
            _auto_trade_config["auto_sell_enabled_since_ts"] = (
                dt_to_unix_sec(enabled_dt) if (enabled_flag and enabled_dt is not None) else None
            )
    except Exception as exc:
        print(f"[SQL Warning] Could not load dbo.AutoTradeSettings: {exc}")


def _set_active_symbol_ctx(chart_symbol: str | None = None, delta_symbol: str | None = None) -> None:
    """Keep track of the currently selected chart/Delta symbol for alerts omitting symbol."""
    with _trade_lock:
        if chart_symbol and str(chart_symbol).strip():
            cs = str(chart_symbol).strip().upper()
            _active_symbol_ctx["chart_symbol"] = cs
            _active_symbol_ctx["delta_symbol"] = _normalize_delta_symbol(cs)
        if delta_symbol and str(delta_symbol).strip():
            ds = _normalize_delta_symbol(str(delta_symbol))
            _active_symbol_ctx["delta_symbol"] = ds


def _parse_bool_flag(val, default: bool = False) -> bool:
    if val is None:
        return default
    if isinstance(val, bool):
        return val
    s = str(val).strip().lower()
    if s in ("true", "1", "yes", "on"):
        return True
    if s in ("false", "0", "no", "off", ""):
        return False
    return bool(val)


def _normalize_delta_symbol(symbol: str) -> str:
    if delta_service is not None and hasattr(delta_service, "normalize_symbol"):
        return delta_service.normalize_symbol(symbol)
    sym = str(symbol or "").strip().upper()
    return sym[:-1] if sym.endswith("USDT") and len(sym) > 4 else sym


def _record_execution(entry: dict) -> dict:
    with _trade_lock:
        _execution_log.insert(0, entry)
        del _execution_log[50:]
    return entry


def get_delta_status() -> dict:
    with _trade_lock:
        cfg = dict(_auto_trade_config)
        log_copy = list(_execution_log[:25])
        alerts_copy = [dict(a) for a in _incoming_alerts[:15]]
        alert_seq_val = _alert_seq
        active_sym = dict(_active_symbol_ctx)
    info = delta_service.get_client_info() if delta_service is not None else {
        "base_url": "",
        "is_testnet": True,
    }
    target_sym = active_sym.get("delta_symbol") or "ETHUSD"
    lev_cfg = delta_service.get_configured_leverage(symbol=target_sym) if delta_service is not None else {
        "leverage": 1.0,
        "default_leverage": 1.0,
        "by_symbol": {},
        "min_leverage": 1.0,
        "max_leverage": 200.0,
    }
    if cfg.get("leverage") and target_sym not in (lev_cfg.get("by_symbol") or {}):
        lev_cfg["leverage"] = cfg["leverage"]
    return {
        "available": delta_service is not None,
        "error": _DELTA_IMPORT_ERROR,
        "base_url": info.get("base_url", ""),
        "is_testnet": bool(info.get("is_testnet", True)),
        "auto_trade": cfg,
        "leverage_config": lev_cfg,
        "execution_log": log_copy,
        "alerts": alerts_copy,
        "alert_seq": alert_seq_val,
        "active_symbol": active_sym,
    }


def _fetch_latest_db_close_price(symbol: str) -> float | None:
    """Return latest ClosePrice from dbo.BybitKlineOHLCV for fallback pricing if Delta ticker times out."""
    sym = str(symbol or "").strip().upper()
    candidates = [sym]
    if sym.endswith("USD") and not sym.endswith("USDT"):
        candidates.append(sym + "T")
    elif sym.endswith("USDT"):
        candidates.append(sym[:-1])
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        for cand in candidates:
            row = cursor.execute(
                """
                SELECT TOP (1) ClosePrice
                FROM dbo.BybitKlineOHLCV WITH (NOLOCK)
                WHERE Symbol = ?
                ORDER BY OpenTimeUtc DESC;
                """,
                (cand,),
            ).fetchone()
            if row and row[0] is not None:
                val = float(row[0])
                if val > 0:
                    return val
    except Exception:
        pass
    return None


def _validate_balance_divisor(val) -> float:
    """Validate trade-split margin divisor (1..100). Default 1.0 = full available margin."""
    if val is None or str(val).strip() == "":
        return 1.0
    try:
        d = float(val)
    except (TypeError, ValueError) as exc:
        raise ValueError("balance_divisor must be a number >= 1") from exc
    if d < 1.0 or d > 100.0:
        raise ValueError("balance_divisor must be between 1 and 100")
    return d


def preview_buy_order(
    symbol: str,
    order_type: str = "market",
    limit_price: str | None = None,
    leverage: float | None = None,
    force_refresh_balance: bool = False,
    balance_divisor: float | None = None,
) -> dict:
    """
    Check live Delta Exchange account balance, divide available margin by `balance_divisor`
    (1 = full balance, 2/3/4 = split equally across N trades), apply configurable leverage,
    compute lot price & margin/lot, and calculate maximum integer lots possible before buying.
    """
    if delta_service is None:
        raise RuntimeError(f"delta_service unavailable: {_DELTA_IMPORT_ERROR}")

    with _trade_lock:
        cfg_divisor = float(_auto_trade_config.get("balance_divisor") or 1.0)
    eff_divisor = _validate_balance_divisor(balance_divisor) if balance_divisor is not None else cfg_divisor

    fallback_price = _fetch_latest_db_close_price(symbol)
    sizing = delta_service.calculate_buy_order_sizing(
        symbol=symbol,
        order_type=order_type,
        limit_price=limit_price,
        balance_divisor=eff_divisor,
        leverage=leverage,
        fallback_price=fallback_price,
        force_refresh_balance=force_refresh_balance,
    )
    return {"status": "success", "preview": sizing}


def _persist_order_detail_safe(record: dict) -> tuple[int | None, str | None]:
    """Persist order execution record into SQL Server dbo.OrderDetails without losing the exchange response."""
    try:
        conn = get_db_connection()
        detail_id = order_db.insert_order_detail(record, conn=conn)
        return detail_id, None
    except Exception as exc:
        return None, str(exc)


def place_delta_order(
    symbol: str,
    side: str,
    size: int | None = None,
    order_type: str = "market",
    limit_price: str | None = None,
    client_order_id: str | None = None,
    source: str = "manual",
    chart_symbol: str | None = None,
    signal_time_utc: datetime | int | str | None = None,
    signal_price: float | None = None,
    leverage: float | None = None,
    allow_short: bool = False,
    close_full_position: bool = False,
    wait_for_position_sec: float = 0.0,
    balance_divisor: float | None = None,
) -> dict:
    """
    Place an order via delta_service with configurable leverage, append to session execution log,
    and persist full order details + balance/leverage/lot-sizing variables into SQL Server dbo.OrderDetails.
    """
    if delta_service is None:
        raise RuntimeError(f"delta_service unavailable: {_DELTA_IMPORT_ERROR}")

    side_clean = str(side or "").strip().lower()
    if side_clean not in ("buy", "sell"):
        raise ValueError("side must be 'buy' or 'sell'")

    order_type_clean = str(order_type or "market").strip().lower()
    if order_type_clean not in ("market", "limit"):
        raise ValueError("order_type must be 'market' or 'limit'")

    delta_sym = _normalize_delta_symbol(symbol)
    lp_str = str(limit_price).strip() if limit_price is not None and str(limit_price).strip() else None
    if order_type_clean == "limit" and not lp_str:
        raise ValueError("limit_price is required for limit orders")

    eff_leverage = (
        delta_service._validate_leverage(leverage)
        if leverage is not None
        else delta_service.get_configured_leverage(delta_sym)["leverage"]
    )
    with _trade_lock:
        cfg_divisor = float(_auto_trade_config.get("balance_divisor") or 1.0)
    eff_divisor = _validate_balance_divisor(balance_divisor) if balance_divisor is not None else cfg_divisor

    requested_lots = int(size) if size is not None and str(size).strip() != "" else None
    fallback_price = _fetch_latest_db_close_price(chart_symbol or delta_sym)
    client_info = delta_service.get_client_info()
    env_label = "TESTNET" if client_info.get("is_testnet", True) else "LIVE"
    ts_utc = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")

    sizing: dict | None = None
    if side_clean == "buy":
        sizing = delta_service.calculate_buy_order_sizing(
            symbol=delta_sym,
            order_type=order_type_clean,
            limit_price=lp_str,
            balance_divisor=eff_divisor,
            leverage=eff_leverage,
            fallback_price=fallback_price,
            force_refresh_balance=True,
        )
        size_int = int(sizing["calculated_lots"])
        order_price_val = float(sizing["order_price"])
        if order_type_clean == "limit":
            lp_str = str(order_price_val)
        if size_int < 1:
            err_msg = sizing.get("reason") or (
                f"Calculated lots is 0 for {delta_sym} at {eff_leverage:g}x leverage "
                f"(margin/lot {sizing['margin_per_lot']})."
            )
            _record_execution({
                "time_utc": ts_utc,
                "source": source,
                "symbol": delta_sym,
                "side": "BUY",
                "size": 0,
                "order_type": order_type_clean,
                "limit_price": lp_str,
                "order_price": order_price_val,
                "leverage": eff_leverage,
                "lot_price": sizing["lot_price"],
                "margin_per_lot": sizing["margin_per_lot"],
                "total_balance": sizing["total_balance"],
                "allocated_balance": sizing["allocated_balance"],
                "client_order_id": client_order_id,
                "order_id": None,
                "order_detail_id": None,
                "status": "error",
                "error": err_msg,
            })
            raise ValueError(err_msg)
    else:
        if close_full_position:
            size_int = requested_lots if (requested_lots is not None and requested_lots >= 1) else 0
        else:
            if requested_lots is None or requested_lots < 1:
                raise ValueError("size must be >= 1")
            size_int = requested_lots
        try:
            sizing = delta_service.calculate_buy_order_sizing(
                symbol=delta_sym,
                order_type=order_type_clean,
                limit_price=lp_str,
                balance_divisor=eff_divisor,
                leverage=eff_leverage,
                fallback_price=fallback_price,
            )
        except Exception:
            sizing = None
        order_price_val = (
            float(lp_str)
            if lp_str is not None
            else (float(sizing["order_price"]) if sizing else fallback_price)
        )

    base_sql_record = {
        "source": source,
        "environment": env_label,
        "base_url": client_info.get("base_url"),
        "chart_symbol": chart_symbol or symbol,
        "delta_symbol": delta_sym,
        "product_id": sizing.get("product_id") if sizing else None,
        "side": side_clean.upper(),
        "order_type": order_type_clean,
        "client_order_id": client_order_id,
        "balance_asset": sizing.get("asset_symbol") if sizing else None,
        "total_balance": sizing.get("total_balance") if sizing else None,
        "available_balance": sizing.get("available_balance") if sizing else None,
        "balance_divisor": sizing.get("balance_divisor") if sizing else (1.0 if side_clean == "buy" else None),
        "allocated_balance": sizing.get("allocated_balance") if sizing else None,
        "leverage": sizing.get("leverage") if sizing else eff_leverage,
        "market_price": sizing.get("market_price") if sizing else fallback_price,
        "price_source": sizing.get("price_source") if sizing else ("limit_input" if lp_str else None),
        "contract_value": sizing.get("contract_value") if sizing else None,
        "lot_price": sizing.get("lot_price") if sizing else None,
        "margin_per_lot": sizing.get("margin_per_lot") if sizing else None,
        "requested_lots": requested_lots,
        "calculated_lots": sizing.get("calculated_lots") if sizing else None,
        "order_lots": size_int,
        "order_price": order_price_val,
        "estimated_order_value": (
            round(size_int * float(sizing["lot_price"]), 8)
            if sizing and sizing.get("lot_price") is not None
            else None
        ),
        "estimated_margin_required": (
            round(size_int * float(sizing["margin_per_lot"]), 8)
            if sizing and sizing.get("margin_per_lot") is not None
            else None
        ),
        "limit_price": float(lp_str) if lp_str is not None else None,
        "signal_time_utc": signal_time_utc,
        "signal_price": signal_price,
        "raw_balance_snapshot": sizing.get("balances") if sizing else None,
    }

    try:
        if side_clean == "sell" and not allow_short:
            pid = base_sql_record["product_id"] or delta_service.get_product_id(delta_sym)
            resp = delta_service.close_or_reduce_long(
                product_id=pid,
                requested_sell_qty=(None if close_full_position else size_int),
                client_order_id=client_order_id,
                order_type=order_type_clean,
                limit_price=lp_str,
                leverage=eff_leverage,
                symbol=delta_sym,
                close_full_position=close_full_position,
                wait_for_position_sec=wait_for_position_sec,
            )
            if isinstance(resp, dict) and resp.get("status") == "skipped":
                skip_reason = str(resp.get("reason") or "No open long position")
                pending_buy_order = bool(resp.get("pending_buy_order", False))
                skip_record = dict(base_sql_record)
                skip_record.update({
                    "product_id": pid,
                    "order_status": "skipped",
                    "order_lots": 0,
                    "error_message": skip_reason,
                    "raw_order_response": resp,
                })
                order_detail_id, sql_error = _persist_order_detail_safe(skip_record)
                entry = _record_execution({
                    "time_utc": ts_utc,
                    "source": source,
                    "symbol": delta_sym,
                    "side": "SELL",
                    "size": 0,
                    "order_type": order_type_clean,
                    "limit_price": lp_str,
                    "order_price": order_price_val,
                    "leverage": base_sql_record["leverage"],
                    "lot_price": base_sql_record["lot_price"],
                    "margin_per_lot": base_sql_record["margin_per_lot"],
                    "total_balance": base_sql_record["total_balance"],
                    "allocated_balance": base_sql_record["allocated_balance"],
                    "client_order_id": client_order_id,
                    "order_id": None,
                    "order_detail_id": order_detail_id,
                    "sql_error": sql_error,
                    "status": "skipped",
                    "error": skip_reason,
                    "pending_buy_order": pending_buy_order,
                })
                return {
                    "status": "skipped",
                    "reason": skip_reason,
                    "pending_buy_order": pending_buy_order,
                    "order_detail_id": order_detail_id,
                    "sql_error": sql_error,
                    "sizing": sizing,
                    "execution": entry,
                    "order_response": resp,
                }
        else:
            if side_clean == "buy":
                resp, placed_size = delta_service.place_sized_buy_order(
                    symbol=delta_sym,
                    size=size_int,
                    order_type=order_type_clean,
                    limit_price=lp_str,
                    client_order_id=client_order_id,
                    leverage=eff_leverage,
                )
                if placed_size != size_int:
                    size_int = placed_size
                    base_sql_record["order_lots"] = size_int
                    if sizing and sizing.get("lot_price") is not None:
                        base_sql_record["estimated_order_value"] = round(size_int * float(sizing["lot_price"]), 8)
                    if sizing and sizing.get("margin_per_lot") is not None:
                        base_sql_record["estimated_margin_required"] = round(size_int * float(sizing["margin_per_lot"]), 8)
            else:
                resp = delta_service.place_new_order(
                    symbol=delta_sym,
                    side=side_clean,
                    size=size_int,
                    order_type=order_type_clean,
                    limit_price=lp_str,
                    client_order_id=client_order_id,
                    leverage=eff_leverage,
                )
        ex_fields = delta_service.extract_order_response_fields(resp)
        order_id = ex_fields.get("exchange_order_id")
        if ex_fields.get("exchange_size") is not None:
            size_int = int(ex_fields["exchange_size"])
            base_sql_record["order_lots"] = size_int
            if sizing and sizing.get("lot_price") is not None:
                base_sql_record["estimated_order_value"] = round(size_int * float(sizing["lot_price"]), 8)
            if sizing and sizing.get("margin_per_lot") is not None:
                base_sql_record["estimated_margin_required"] = round(size_int * float(sizing["margin_per_lot"]), 8)

        sql_record = dict(base_sql_record)
        sql_record.update({
            "order_status": "placed",
            "product_id": ex_fields.get("product_id") or base_sql_record["product_id"],
            "exchange_order_id": order_id,
            "exchange_state": ex_fields.get("exchange_state"),
            "client_order_id": ex_fields.get("client_order_id") or client_order_id,
            "limit_price": ex_fields.get("limit_price") if ex_fields.get("limit_price") is not None else base_sql_record["limit_price"],
            "average_fill_price": ex_fields.get("average_fill_price"),
            "unfilled_size": ex_fields.get("unfilled_size"),
            "paid_commission": ex_fields.get("paid_commission"),
            "time_in_force": ex_fields.get("time_in_force"),
            "exchange_created_at": ex_fields.get("exchange_created_at"),
            "raw_order_response": resp,
        })
        if ex_fields.get("average_fill_price") is not None:
            sql_record["order_price"] = ex_fields["average_fill_price"]

        order_detail_id, sql_error = _persist_order_detail_safe(sql_record)

        entry = _record_execution({
            "time_utc": ts_utc,
            "source": source,
            "symbol": delta_sym,
            "side": side_clean.upper(),
            "size": size_int,
            "order_type": order_type_clean,
            "limit_price": lp_str,
            "order_price": sql_record["order_price"],
            "leverage": base_sql_record["leverage"],
            "lot_price": base_sql_record["lot_price"],
            "margin_per_lot": base_sql_record["margin_per_lot"],
            "total_balance": base_sql_record["total_balance"],
            "allocated_balance": base_sql_record["allocated_balance"],
            "client_order_id": sql_record["client_order_id"],
            "order_id": order_id,
            "order_detail_id": order_detail_id,
            "sql_error": sql_error,
            "status": "placed",
            "error": None,
        })
        return {
            "status": "success",
            "order_detail_id": order_detail_id,
            "sql_error": sql_error,
            "sizing": sizing,
            "execution": entry,
            "order_response": resp,
        }
    except Exception as exc:
        err_record = dict(base_sql_record)
        err_record.update({
            "order_status": "error",
            "error_message": str(exc),
        })
        order_detail_id, _ = _persist_order_detail_safe(err_record)
        _record_execution({
            "time_utc": ts_utc,
            "source": source,
            "symbol": delta_sym,
            "side": side_clean.upper(),
            "size": size_int,
            "order_type": order_type_clean,
            "limit_price": lp_str,
            "order_price": order_price_val,
            "leverage": base_sql_record["leverage"],
            "lot_price": base_sql_record["lot_price"],
            "margin_per_lot": base_sql_record["margin_per_lot"],
            "total_balance": base_sql_record["total_balance"],
            "allocated_balance": base_sql_record["allocated_balance"],
            "client_order_id": client_order_id,
            "order_id": None,
            "order_detail_id": order_detail_id,
            "status": "error",
            "error": str(exc),
        })
        raise


def _process_auto_trade_signals(symbol: str, window_signals: list[dict]) -> list[dict]:
    """
    Execute Delta Exchange orders ONLY for brand-new live signals produced after Auto-Trade was armed.
    Historical signals are never executed.
    """
    if delta_service is None:
        return []

    to_execute: list[tuple[tuple[str, int, str], dict, int, str, float | None]] = []
    with _trade_lock:
        if not _auto_trade_config["enabled"]:
            return []
        armed_since = _auto_trade_config.get("armed_since_ts") or int(time.time())
        size_int = int(_auto_trade_config["size"])
        order_type = str(_auto_trade_config["order_type"])
        auto_leverage = _auto_trade_config.get("leverage")
        auto_sell_after_buy = bool(_auto_trade_config.get("auto_sell_after_buy", False))
        auto_sell_enabled_since_ts = _auto_trade_config.get("auto_sell_enabled_since_ts")

        for s in window_signals:
            side_upper = str(s["side"]).upper()
            key = (symbol, int(s["time"]), side_upper)
            if key in _seen_signal_keys or key in _executed_signal_keys:
                continue
            _seen_signal_keys.add(key)
            signal_ts = int(s.get("signal_ts") or s["time"])
            if signal_ts < armed_since:
                continue
            stage1_lower = str(s.get("stage1") or "").strip().lower()
            is_sell_after_buy_exit = (side_upper == "SELL" and stage1_lower == "exit")
            if is_sell_after_buy_exit:
                if not auto_sell_after_buy:
                    continue
                if auto_sell_enabled_since_ts is not None and signal_ts < auto_sell_enabled_since_ts:
                    continue
            _executed_signal_keys.add(key)
            to_execute.append((key, s, size_int, order_type, auto_leverage))

    results: list[dict] = []
    delta_sym = _normalize_delta_symbol(symbol)
    for key, sig, size_int, order_type, auto_leverage in to_execute:
        side = str(sig["side"]).lower()
        cid = f"sig_{delta_sym}_{side}_{sig['time']}"[:32]
        lp = str(sig["close"]) if order_type == "limit" else None
        recent_buy = False
        wait_pos_sec = 0.0
        if side == "sell":
            with _trade_lock:
                last_buy_ts = _last_auto_buy_ts_by_symbol.get(delta_sym)
            recent_buy = (last_buy_ts is not None) and ((time.monotonic() - last_buy_ts) <= 15.0)
            wait_pos_sec = 6.0 if recent_buy else 2.5
        try:
            res = place_delta_order(
                symbol=delta_sym,
                side=side,
                size=size_int,
                order_type=order_type,
                limit_price=lp,
                client_order_id=cid,
                source="auto_signal",
                chart_symbol=symbol,
                signal_time_utc=sig["time"],
                signal_price=sig.get("close"),
                leverage=auto_leverage,
                close_full_position=(side == "sell"),
                wait_for_position_sec=wait_pos_sec,
            )
            exec_entry = dict(res["execution"])
            if side == "buy" and res.get("status") != "skipped":
                with _trade_lock:
                    _last_auto_buy_ts_by_symbol[delta_sym] = time.monotonic()
            elif side == "sell":
                if res.get("status") == "skipped":
                    with _trade_lock:
                        now_m = time.monotonic()
                        first_seen = _pending_auto_sell_first_seen.setdefault(key, now_m)
                        can_retry = (
                            bool(res.get("pending_buy_order")) or recent_buy
                        ) and ((now_m - first_seen) < AUTO_SELL_RETRY_WINDOW_SEC)
                        if can_retry:
                            _seen_signal_keys.discard(key)
                            _executed_signal_keys.discard(key)
                            exec_entry["will_retry"] = True
                        else:
                            _pending_auto_sell_first_seen.pop(key, None)
                else:
                    with _trade_lock:
                        _pending_auto_sell_first_seen.pop(key, None)
            results.append(exec_entry)
        except Exception as exc:
            results.append({
                "time_utc": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
                "source": "auto_signal",
                "symbol": delta_sym,
                "side": side.upper(),
                "size": size_int,
                "order_type": order_type,
                "leverage": auto_leverage,
                "status": "error",
                "error": str(exc),
            })
    return results


def _snapshot_recent_signal_keys(days: int = MAX_DAYS) -> set[tuple[str, int, str]]:
    """Fast indexed-window snapshot of recent signals across all symbols in dbo.Orders."""
    lookback = max(1, min(MAX_DAYS, int(days)))
    conn = get_db_connection()
    rows = conn.cursor().execute(
        """
        SELECT DISTINCT Symbol, Side, OpenTimeUtc
        FROM dbo.Orders WITH (NOLOCK)
        WHERE OpenTimeUtc >= DATEADD(DAY, ?, GETUTCDATE());
        """,
        (-lookback,),
    ).fetchall()
    keys: set[tuple[str, int, str]] = set()
    for row_sym, row_side, open_dt in rows:
        sym_str = str(row_sym or "").strip().upper()
        dt = _parse_utc_datetime(open_dt)
        if not sym_str or dt is None:
            continue
        side_str = "SELL" if "SELL" in str(row_side or "").upper() else "BUY"
        keys.add((sym_str, dt_to_unix_sec(dt), side_str))
    return keys


def configure_auto_trade(
    enabled: bool,
    size: int,
    order_type: str,
    symbol: str,
    interval: str,
    days: int,
    leverage: float | None = None,
    auto_sell_after_buy: bool | None = None,
    balance_divisor: float | None = None,
) -> dict:
    """Arm or disarm Auto-Trade and configure Auto Sell After Buy. Snapshots existing signals when arming or re-enabling."""
    global _auto_trade_seq
    size_int = max(1, int(size))
    order_type_clean = "limit" if str(order_type).lower() == "limit" else "market"
    lev_val = (
        delta_service._validate_leverage(leverage)
        if (leverage is not None and str(leverage).strip() != "" and delta_service is not None)
        else None
    )

    with _trade_lock:
        _auto_trade_seq += 1
        my_seq = _auto_trade_seq
        prev_auto_sell = bool(_auto_trade_config.get("auto_sell_after_buy", False))

    auto_sell_turning_on = (auto_sell_after_buy is not None) and bool(auto_sell_after_buy) and not prev_auto_sell
    persisted_auto_sell_ts: int | None = None
    if auto_sell_after_buy is not None:
        saved = order_db.set_auto_trade_settings(bool(auto_sell_after_buy))
        saved_dt = _parse_utc_datetime(saved.get("auto_sell_enabled_at_utc"))
        if bool(auto_sell_after_buy):
            persisted_auto_sell_ts = dt_to_unix_sec(saved_dt) if saved_dt is not None else int(time.time())

    snap_keys: set[tuple[str, int, str]] = set()
    if enabled:
        if delta_service is None:
            raise RuntimeError(f"delta_service unavailable: {_DELTA_IMPORT_ERROR}")
    if enabled or auto_sell_turning_on:
        # Fast snapshot across all symbols (<60ms) so arming or enabling Auto Sell doesn't hang or fire history
        try:
            snap_keys = _snapshot_recent_signal_keys(days=MAX_DAYS)
        except Exception:
            try:
                snap = fetch_signals_from_proc(symbol=symbol, interval=interval, days=days, run_auto_trade=False)
                for s in snap.get("history_signals", []):
                    snap_keys.add((symbol, int(s["time"]), str(s["side"]).upper()))
            except Exception:
                pass

    _set_active_symbol_ctx(chart_symbol=symbol)
    with _trade_lock:
        if _auto_trade_seq != my_seq:
            return get_delta_status()
        if snap_keys:
            _seen_signal_keys.update(snap_keys)
        _pending_auto_sell_first_seen.clear()
        _auto_trade_config["enabled"] = bool(enabled)
        _auto_trade_config["size"] = size_int
        _auto_trade_config["order_type"] = order_type_clean
        if lev_val is not None:
            _auto_trade_config["leverage"] = lev_val
        if balance_divisor is not None:
            _auto_trade_config["balance_divisor"] = _validate_balance_divisor(balance_divisor)
        _auto_trade_config["armed_since_ts"] = (int(time.time()) - 120) if enabled else None
        if auto_sell_after_buy is not None:
            _auto_trade_config["auto_sell_after_buy"] = bool(auto_sell_after_buy)
            if bool(auto_sell_after_buy):
                if not prev_auto_sell or _auto_trade_config.get("auto_sell_enabled_since_ts") is None:
                    _auto_trade_config["auto_sell_enabled_since_ts"] = persisted_auto_sell_ts or int(time.time())
            else:
                _auto_trade_config["auto_sell_enabled_since_ts"] = None

    if lev_val is not None and delta_service is not None:
        try:
            delta_service.set_configured_leverage(
                leverage=lev_val,
                symbol=_normalize_delta_symbol(symbol),
                sync_exchange=True,
            )
        except Exception:
            pass

    return get_delta_status()


def _execute_alert_entry(alert: dict, source: str = "alert_webhook") -> dict:
    """Execute an incoming charting-platform alert, honoring reverse=True opposite-position square-off."""
    if delta_service is None:
        raise RuntimeError(f"delta_service unavailable: {_DELTA_IMPORT_ERROR}")

    side = str(alert["signal"]).strip().lower()
    delta_sym = str(alert["delta_symbol"]).strip().upper()
    chart_sym = str(alert.get("chart_symbol") or delta_sym).strip().upper()
    reverse_flag = bool(alert.get("reverse", False))
    size_int = max(1, int(alert.get("size") or 1))
    order_type_clean = "limit" if str(alert.get("order_type") or "market").lower() == "limit" else "market"
    lp_str = str(alert["limit_price"]).strip() if alert.get("limit_price") not in (None, "") else None
    if order_type_clean == "limit" and not lp_str:
        fb = _fetch_latest_db_close_price(chart_sym)
        if fb is not None:
            lp_str = str(fb)
        else:
            order_type_clean = "market"
    lev_val = alert.get("leverage")

    squared_off = None
    if reverse_flag:
        squared_off = delta_service.square_off_opposite_position(delta_sym, side)
        if squared_off:
            ex_close = delta_service.extract_order_response_fields(squared_off.get("order_response"))
            _record_execution({
                "time_utc": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
                "source": "square_off",
                "symbol": delta_sym,
                "side": side.upper(),
                "size": int(squared_off.get("closed_size") or 0),
                "order_type": "market",
                "limit_price": None,
                "order_price": ex_close.get("average_fill_price"),
                "leverage": lev_val,
                "client_order_id": ex_close.get("client_order_id"),
                "order_id": ex_close.get("exchange_order_id"),
                "order_detail_id": None,
                "status": "placed",
                "error": None,
            })

    cid = f"alrt_{delta_sym}_{side}_{int(time.time())}"[:32]
    res = place_delta_order(
        symbol=delta_sym,
        side=side,
        size=size_int,
        order_type=order_type_clean,
        limit_price=lp_str,
        client_order_id=cid,
        source=source,
        chart_symbol=chart_sym,
        signal_time_utc=int(alert.get("received_ts") or time.time()),
        signal_price=float(lp_str) if lp_str else _fetch_latest_db_close_price(chart_sym),
        leverage=lev_val,
        allow_short=reverse_flag,
    )
    return {
        "squared_off": squared_off,
        "order_result": res,
    }


def receive_onscreen_alert(payload: dict) -> dict:
    """
    Accept external alert JSON payloads such as {"signal": "BUY", "reverse": false}.
    Stores the alert for live on-screen display; executes automatically when Auto-Trade is ARMED,
    or waits for manual banner confirmation when Auto-Trade is OFF.
    """
    global _alert_seq
    if not isinstance(payload, dict):
        raise ValueError("JSON object payload is required")

    raw_signal = payload.get("signal") if payload.get("signal") is not None else payload.get("side")
    signal = str(raw_signal or "").strip().upper()
    if signal not in ("BUY", "SELL"):
        raise ValueError("signal must be 'BUY' or 'SELL'")

    reverse_flag = _parse_bool_flag(payload.get("reverse"), default=False)
    auto_exec_allowed = _parse_bool_flag(payload.get("execute"), default=True)

    with _trade_lock:
        _alert_seq += 1
        seq = _alert_seq
        cfg_copy = dict(_auto_trade_config)
        sym_ctx = dict(_active_symbol_ctx)

    raw_symbol = str(payload.get("symbol") or "").strip().upper()
    chart_sym = raw_symbol or sym_ctx["chart_symbol"]
    delta_sym = _normalize_delta_symbol(raw_symbol) if raw_symbol else sym_ctx["delta_symbol"]
    if raw_symbol:
        _set_active_symbol_ctx(chart_symbol=raw_symbol, delta_symbol=delta_sym)

    raw_size = payload.get("size")
    size_int = max(1, int(raw_size)) if raw_size is not None and str(raw_size).strip() != "" else int(cfg_copy["size"])
    order_type_clean = (
        "limit"
        if str(payload.get("order_type") or cfg_copy["order_type"]).strip().lower() == "limit"
        else "market"
    )
    raw_lp = payload.get("limit_price")
    lp_val = str(raw_lp).strip() if raw_lp is not None and str(raw_lp).strip() != "" else None
    raw_lev = payload.get("leverage")
    lev_val = (
        delta_service._validate_leverage(raw_lev)
        if (raw_lev is not None and str(raw_lev).strip() != "" and delta_service is not None)
        else cfg_copy.get("leverage")
    )

    now_ts = int(time.time())
    alert_record = {
        "id": f"alrt_{now_ts}_{seq}",
        "seq": seq,
        "signal": signal,
        "reverse": reverse_flag,
        "chart_symbol": chart_sym,
        "delta_symbol": delta_sym,
        "size": size_int,
        "order_type": order_type_clean,
        "limit_price": lp_val,
        "leverage": lev_val,
        "received_ts": now_ts,
        "time_utc": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
        "raw_payload": {"signal": signal, "reverse": reverse_flag},
        "status": "pending_confirm",
        "dismissed": False,
        "squared_off": None,
        "execution": None,
        "error": None,
    }

    if cfg_copy["enabled"] and auto_exec_allowed:
        try:
            outcome = _execute_alert_entry(alert_record, source="alert_auto")
            sq = outcome.get("squared_off")
            ord_res = outcome.get("order_result") or {}
            alert_record["status"] = "skipped" if ord_res.get("status") == "skipped" else "executed"
            if ord_res.get("status") == "skipped":
                alert_record["error"] = ord_res.get("reason")
            alert_record["execution"] = ord_res.get("execution")
            if sq:
                alert_record["squared_off"] = {
                    "closed_side": sq.get("closed_side"),
                    "closed_size": sq.get("closed_size"),
                }
        except Exception as exc:
            alert_record["status"] = "error"
            alert_record["error"] = str(exc)

    with _trade_lock:
        _incoming_alerts.insert(0, alert_record)
        del _incoming_alerts[30:]

    return {
        "status": "success",
        "alert": dict(alert_record),
        "auto_trade_armed": bool(cfg_copy["enabled"]),
        "delta_status": get_delta_status(),
    }


def execute_pending_alert(alert_id: str, overrides: dict | None = None) -> dict:
    """Manually confirm and execute a pending on-screen alert."""
    aid = str(alert_id or "").strip()
    if not aid:
        raise ValueError("alert_id is required")

    target: dict | None = None
    with _trade_lock:
        for item in _incoming_alerts:
            if item.get("id") == aid:
                target = dict(item)
                break
    if target is None:
        raise ValueError(f"Alert {aid} not found")

    ov = overrides or {}
    if ov.get("symbol"):
        sym_u = str(ov["symbol"]).strip().upper()
        target["chart_symbol"] = sym_u
        target["delta_symbol"] = _normalize_delta_symbol(sym_u)
    if ov.get("size") is not None and str(ov.get("size")).strip() != "":
        target["size"] = max(1, int(ov["size"]))
    if ov.get("order_type"):
        target["order_type"] = "limit" if str(ov["order_type"]).lower() == "limit" else "market"
    if ov.get("limit_price") is not None:
        lp = str(ov["limit_price"]).strip()
        target["limit_price"] = lp or None
    if ov.get("leverage") is not None and str(ov.get("leverage")).strip() != "" and delta_service is not None:
        target["leverage"] = delta_service._validate_leverage(ov["leverage"])

    try:
        outcome = _execute_alert_entry(target, source="alert_manual")
        sq = outcome.get("squared_off")
        ord_res = outcome.get("order_result") or {}
        with _trade_lock:
            for item in _incoming_alerts:
                if item.get("id") == aid:
                    item.update({
                        "chart_symbol": target["chart_symbol"],
                        "delta_symbol": target["delta_symbol"],
                        "size": target["size"],
                        "order_type": target["order_type"],
                        "limit_price": target["limit_price"],
                        "leverage": target["leverage"],
                        "status": "skipped" if ord_res.get("status") == "skipped" else "executed",
                        "error": ord_res.get("reason") if ord_res.get("status") == "skipped" else None,
                        "execution": ord_res.get("execution"),
                        "squared_off": (
                            {"closed_side": sq.get("closed_side"), "closed_size": sq.get("closed_size")}
                            if sq else None
                        ),
                    })
                    updated = dict(item)
                    break
        return {"status": "success", "alert": updated, "delta_status": get_delta_status()}
    except Exception as exc:
        with _trade_lock:
            for item in _incoming_alerts:
                if item.get("id") == aid:
                    item["status"] = "error"
                    item["error"] = str(exc)
                    break
        raise


def dismiss_alert(alert_id: str) -> dict:
    """Dismiss an alert from the active on-screen banner."""
    aid = str(alert_id or "").strip()
    with _trade_lock:
        for item in _incoming_alerts:
            if not aid or item.get("id") == aid:
                item["dismissed"] = True
    return get_delta_status()


def get_db_connection() -> pyodbc.Connection:
    """Reuse one SQL Server connection per HTTP worker thread."""
    conn = getattr(_thread_local, "conn", None)
    if conn is not None:
        try:
            conn.cursor().execute("SELECT 1").fetchone()
            return conn
        except pyodbc.Error:
            try:
                conn.close()
            except Exception:
                pass
            _thread_local.conn = None

    conn = pyodbc.connect(SQL_CONN_STR, autocommit=True)
    _thread_local.conn = conn
    return conn


def dt_to_unix_sec(dt: datetime) -> int:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def unix_sec_to_naive_utc(ts: int) -> datetime:
    return datetime.fromtimestamp(ts, tz=timezone.utc).replace(tzinfo=None)


def _interval_to_seconds(interval: str) -> int:
    if interval.upper() == "D":
        return 86400
    try:
        return max(60, int(interval) * 60)
    except ValueError:
        return 60


def _parse_utc_datetime(val) -> datetime | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.replace(tzinfo=None) if val.tzinfo is None else val.astimezone(timezone.utc).replace(tzinfo=None)
    if isinstance(val, (int, float)):
        ts = val / 1000.0 if val > 1e11 else val
        return datetime.fromtimestamp(ts, tz=timezone.utc).replace(tzinfo=None)
    if isinstance(val, str):
        text = val.strip().replace("Z", "")
        for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S"):
            try:
                return datetime.strptime(text, fmt)
            except ValueError:
                continue
    return None


def _get_col(row, col_indices: dict[str, list[int]], *names: str, default=None):
    """Fetch first non-None value across candidate column names (handles duplicate names from SELECT *)."""
    for name in names:
        for idx in col_indices.get(name.lower(), ()):
            val = row[idx]
            if val is not None:
                return val
    return default


def _to_float(val, default: float | None = None) -> float | None:
    if val is None:
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def fetch_signals_from_proc(
    symbol: str,
    interval: str,
    days: int = DEFAULT_DAYS,
    run_auto_trade: bool = True,
) -> dict:
    """
    Execute dbo.prGenerateSignal and map its historical + live output rows onto chart indicators.
    Introspects sys.parameters so both 0-parameter and parameterized versions of prGenerateSignal work seamlessly.
    """
    t0 = time.perf_counter()
    days = max(MIN_DAYS, min(MAX_DAYS, days))
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    cutoff_dt = now_utc - timedelta(days=days)
    cutoff_ts = dt_to_unix_sec(cutoff_dt)
    interval_sec = _interval_to_seconds(interval)

    conn = get_db_connection()
    cursor = conn.cursor()

    # Introspect stored procedure parameters (supports 0 params or named params)
    param_rows = cursor.execute(
        """
        SELECT p.name, p.has_default_value
        FROM sys.parameters AS p
        WHERE p.object_id = OBJECT_ID(?)
        ORDER BY p.parameter_id ASC;
        """,
        (SIGNAL_STORED_PROC,),
    ).fetchall()

    candidate_values = {
        "symbol": symbol,
        "sym": symbol,
        "interval": interval,
        "intervalmin": interval,
        "klineinterval": interval,
        "days": days,
        "lookbackdays": days,
        "daycount": days,
        "historydays": days,
        "fromutc": cutoff_dt,
        "startutc": cutoff_dt,
        "sinceutc": cutoff_dt,
        "cutoffutc": cutoff_dt,
        "toutc": now_utc,
        "endutc": now_utc,
    }

    exec_assignments: list[str] = []
    exec_params: list = []
    for p_name, has_default in param_rows:
        key = str(p_name).lstrip("@").lower()
        if key in candidate_values:
            exec_assignments.append(f"{p_name} = ?")
            exec_params.append(candidate_values[key])
        elif not has_default:
            raise pyodbc.Error(
                "HY000",
                f"Stored procedure {SIGNAL_STORED_PROC} requires unsupported parameter {p_name}",
            )

    if exec_assignments:
        exec_sql = f"SET NOCOUNT ON; EXEC {SIGNAL_STORED_PROC} " + ", ".join(exec_assignments) + ";"
    else:
        exec_sql = f"SET NOCOUNT ON; EXEC {SIGNAL_STORED_PROC};"

    cursor.execute(exec_sql, exec_params)

    # Advance past any intermediate non-rowset statements (e.g. SELECT INTO #Temp)
    while cursor.description is None:
        if not cursor.nextset():
            break

    rows = cursor.fetchall() if cursor.description is not None else []
    desc = cursor.description or []

    # Drain any remaining result sets (e.g. DROP TABLE statements)
    while cursor.nextset():
        pass

    col_indices: dict[str, list[int]] = {}
    for idx, col in enumerate(desc):
        col_indices.setdefault(str(col[0]).lower(), []).append(idx)

    # Deduplicate per (candle_time, side) keeping the latest bucket
    deduped: dict[tuple[int, str], dict] = {}
    for row in rows:
        row_symbol = _get_col(row, col_indices, "symbol")
        if row_symbol is not None and str(row_symbol).strip().upper() != symbol:
            continue

        row_interval = _get_col(row, col_indices, "intervalmin", "interval")
        if row_interval is not None and str(row_interval).strip() != interval:
            continue

        candle_dt = _parse_utc_datetime(
            _get_col(row, col_indices, "opentimeutc", "candletimeutc", "klineopentimeutc")
        )
        bucket_start_dt = _parse_utc_datetime(
            _get_col(row, col_indices, "bucketstartutc", "signaltimeutc", "tradetimeutc", "timeutc")
        )
        bucket_end_dt = _parse_utc_datetime(_get_col(row, col_indices, "bucketendutc"))

        if candle_dt is not None:
            candle_ts = dt_to_unix_sec(candle_dt)
            candle_time_str = candle_dt.strftime("%Y-%m-%d %H:%M:%S")
        elif bucket_start_dt is not None:
            raw_ts = dt_to_unix_sec(bucket_start_dt)
            candle_ts = raw_ts - (raw_ts % interval_sec)
            candle_time_str = unix_sec_to_naive_utc(candle_ts).strftime("%Y-%m-%d %H:%M:%S")
        else:
            continue

        raw_side = _get_col(row, col_indices, "signaltype", "signal", "side", "direction", default="BUY")
        side_str = str(raw_side).strip().upper()
        signal_side = "SELL" if "SELL" in side_str else "BUY"

        close_price = _to_float(
            _get_col(row, col_indices, "closeprice", "close", "signalprice", "averageprice", "price"),
            0.0,
        )
        volume = _to_float(_get_col(row, col_indices, "volume", "candlevolume", "totalquantity"), 0.0)
        avg_price = _to_float(_get_col(row, col_indices, "averageprice", "avgprice"), close_price)
        price_change = _to_float(_get_col(row, col_indices, "pricechange"), 0.0)
        total_qty = _to_float(_get_col(row, col_indices, "totalquantity", "qty"), 0.0)
        stage1 = str(_get_col(row, col_indices, "stage1", default="") or "").strip()
        stage2 = str(_get_col(row, col_indices, "stage2", default="") or "").strip()

        signal_dt = bucket_end_dt or bucket_start_dt
        sig_obj = {
            "time": candle_ts,
            "signal_ts": dt_to_unix_sec(signal_dt) if signal_dt is not None else candle_ts,
            "side": signal_side,
            "stage1": stage1,
            "stage2": stage2,
            "candle_time_utc": candle_time_str,
            "close": close_price,
            "volume": volume,
            "bucket_start_utc": bucket_start_dt.strftime("%H:%M:%S") if bucket_start_dt else "--",
            "bucket_end_utc": bucket_end_dt.strftime("%H:%M:%S") if bucket_end_dt else "--",
            "avg_price": avg_price,
            "price_change": price_change,
            "total_qty": total_qty,
            "in_window": candle_ts >= cutoff_ts,
        }

        key = (candle_ts, signal_side)
        prev = deduped.get(key)
        if prev is None or sig_obj["bucket_start_utc"] >= prev["bucket_start_utc"]:
            deduped[key] = sig_obj

    all_history_signals = sorted(deduped.values(), key=lambda s: (s["time"], s["side"]))
    window_signals = [s for s in all_history_signals if s["in_window"]]
    auto_executions = _process_auto_trade_signals(symbol, window_signals) if run_auto_trade else []

    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return {
        "proc": SIGNAL_STORED_PROC,
        "symbol": symbol,
        "interval": interval,
        "days": days,
        "cutoff_ts": cutoff_ts,
        "window_count": len(window_signals),
        "total_history_count": len(all_history_signals),
        "query_ms": elapsed_ms,
        "server_time_utc": datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3] + " UTC",
        "signals": window_signals,
        "history_signals": all_history_signals,
        "auto_executions": auto_executions,
    }


def fetch_ohlcv_subset(
    symbol: str,
    interval: str,
    days: int = DEFAULT_DAYS,
    since_ts: int | None = None,
) -> dict:
    """
    Fetch either:
      - Initial bounded subset: candles within the last `days` days (1..7, default 1), OR
      - Incremental delta subset: only candles with `OpenTimeUtc >= since_ts` (clamped to window).
    """
    t0 = time.perf_counter()
    days = max(MIN_DAYS, min(MAX_DAYS, days))
    cutoff_dt = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=days)

    conn = get_db_connection()
    cursor = conn.cursor()

    if since_ts is None:
        mode = "initial_subset"
        eval_from_dt = cutoff_dt
        sql = """
            SELECT
                OpenTimeUtc, OpenPrice, HighPrice, LowPrice, ClosePrice, Volume, IsConfirmed
            FROM dbo.BybitKlineOHLCV WITH (NOLOCK)
            WHERE Symbol = ?
              AND IntervalMin = ?
              AND OpenTimeUtc >= ?
            ORDER BY OpenTimeUtc ASC;
        """
        rows = cursor.execute(sql, (symbol, interval, cutoff_dt)).fetchall()
    else:
        mode = "delta_subset"
        eval_from_dt = max(unix_sec_to_naive_utc(since_ts), cutoff_dt)
        sql = """
            SELECT
                OpenTimeUtc, OpenPrice, HighPrice, LowPrice, ClosePrice, Volume, IsConfirmed
            FROM dbo.BybitKlineOHLCV WITH (NOLOCK)
            WHERE Symbol = ?
              AND IntervalMin = ?
              AND OpenTimeUtc >= ?
            ORDER BY OpenTimeUtc ASC;
        """
        rows = cursor.execute(sql, (symbol, interval, eval_from_dt)).fetchall()

    candles = [
        {
            "time": dt_to_unix_sec(r.OpenTimeUtc),
            "open": float(r.OpenPrice),
            "high": float(r.HighPrice),
            "low": float(r.LowPrice),
            "close": float(r.ClosePrice),
            "volume": float(r.Volume),
            "confirmed": bool(r.IsConfirmed),
        }
        for r in rows
    ]

    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return {
        "symbol": symbol,
        "interval": interval,
        "days": days,
        "mode": mode,
        "rows_fetched": len(candles),
        "query_ms": elapsed_ms,
        "server_time_utc": datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3] + " UTC",
        "candles": candles,
    }


def fetch_available_symbols() -> list[str]:
    """Return symbols present in DB merged with defaults."""
    try:
        conn = get_db_connection()
        rows = conn.cursor().execute(
            "SELECT DISTINCT Symbol FROM dbo.BybitKlineOHLCV WITH (NOLOCK) ORDER BY Symbol"
        ).fetchall()
        found = [str(r[0]) for r in rows if r[0]]
        if found:
            return found
    except pyodbc.Error:
        pass
    return list(DEFAULT_SYMBOLS)


HTML_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Live OHLCV Candlestick — Partial UI &amp; Subset Refresh</title>
  <script src="https://unpkg.com/lightweight-charts@4.2.1/dist/lightweight-charts.standalone.production.js"></script>
  <style>
    :root {
      --bg: #0b0f17;
      --panel: #121826;
      --panel-2: #182133;
      --border: #243047;
      --text: #e6edf7;
      --muted: #8b9bb4;
      --green: #22c55e;
      --red: #ef4444;
      --accent: #3b82f6;
      --amber: #f59e0b;
      --sidebar-width: 350px;
    }
    * { box-sizing: border-box; }
    html, body {
      height: 100%;
    }
    body {
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      display: flex;
      flex-direction: column;
      height: 100vh;
      height: 100dvh;
      overflow: hidden;
    }
    header {
      flex-shrink: 0;
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      padding: 8px 14px;
      background: var(--panel);
      border-bottom: 1px solid var(--border);
    }
    .brand {
      display: flex;
      align-items: center;
      gap: 10px;
      font-weight: 700;
      font-size: 15px;
      letter-spacing: 0.2px;
    }
    .tag {
      font-size: 11px;
      font-weight: 600;
      padding: 2px 8px;
      border-radius: 999px;
      background: rgba(59, 130, 246, 0.16);
      color: #93c5fd;
      border: 1px solid rgba(59, 130, 246, 0.35);
    }
    .controls {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 10px;
    }
    label {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      font-size: 12px;
      color: var(--muted);
    }
    select, button {
      background: var(--panel-2);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 6px 10px;
      font-size: 12px;
      cursor: pointer;
    }
    button:hover, select:hover { border-color: var(--accent); }
    button.active {
      background: rgba(34, 197, 94, 0.15);
      border-color: var(--green);
      color: #86efac;
    }
    button.paused {
      background: rgba(245, 158, 11, 0.15);
      border-color: var(--amber);
      color: #fde68a;
    }

    main {
      display: grid;
      grid-template-columns: minmax(0, 1fr) 8px var(--sidebar-width);
      gap: 4px;
      padding: 10px 14px;
      flex: 1;
      min-height: 0;
      overflow: hidden;
    }
    #sidebar-resizer {
      width: 8px;
      cursor: col-resize;
      border-radius: 999px;
      background: transparent;
      display: flex;
      align-items: center;
      justify-content: center;
      transition: background 0.15s ease;
      user-select: none;
      touch-action: none;
    }
    #sidebar-resizer::after {
      content: "";
      width: 3px;
      height: 44px;
      border-radius: 999px;
      background: rgba(139, 155, 180, 0.35);
      transition: background 0.15s ease;
    }
    #sidebar-resizer:hover, #sidebar-resizer.dragging {
      background: rgba(59, 130, 246, 0.18);
    }
    #sidebar-resizer:hover::after, #sidebar-resizer.dragging::after {
      background: rgba(96, 165, 250, 0.85);
    }
    @media (max-width: 1080px) {
      body { height: auto; min-height: 100vh; overflow: auto; }
      main { grid-template-columns: 1fr; overflow: visible; gap: 12px; }
      #sidebar-resizer { display: none; }
      .live-region { height: calc(100vh - 96px); min-height: 440px; }
      .sidebar { height: auto; overflow-y: visible; }
    }

    /* ONLY THIS REGION REFRESHES LIVE */
    .live-region {
      display: flex;
      flex-direction: column;
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 10px;
      overflow: hidden;
      height: 100%;
      min-height: 0;
      min-width: 0;
    }
    .kpi-strip {
      flex-shrink: 0;
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      padding: 8px 12px;
      background: var(--panel-2);
      border-bottom: 1px solid var(--border);
    }
    .kpi-group {
      display: flex;
      flex-wrap: wrap;
      align-items: baseline;
      gap: 18px;
    }
    .price-main {
      font-size: 22px;
      font-weight: 700;
      font-variant-numeric: tabular-nums;
    }
    .up { color: var(--green); }
    .down { color: var(--red); }
    .kpi-item {
      display: flex;
      flex-direction: column;
      font-size: 11px;
      color: var(--muted);
    }
    .kpi-item strong {
      font-size: 13px;
      color: var(--text);
      font-variant-numeric: tabular-nums;
      margin-top: 2px;
    }
    .pulse-wrap {
      display: inline-flex;
      align-items: center;
      gap: 7px;
      font-size: 12px;
      color: var(--muted);
    }
    .dot {
      width: 8px;
      height: 8px;
      border-radius: 50%;
      background: var(--green);
      box-shadow: 0 0 8px var(--green);
      transition: transform 0.15s ease;
    }
    .dot.flash { transform: scale(1.45); }
    .dot.err { background: var(--red); box-shadow: 0 0 8px var(--red); }
    .dot.paused { background: var(--amber); box-shadow: none; }

    #onscreen-alert-banner {
      flex-shrink: 0;
      display: none;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      padding: 8px 14px;
      background: rgba(15, 22, 34, 0.96);
      border-bottom: 1px solid var(--border);
      font-size: 12px;
      flex-wrap: wrap;
    }
    #onscreen-alert-banner.visible { display: flex; }
    #onscreen-alert-banner.buy {
      background: rgba(34, 197, 94, 0.12);
      border-bottom-color: rgba(34, 197, 94, 0.45);
    }
    #onscreen-alert-banner.sell {
      background: rgba(239, 68, 68, 0.12);
      border-bottom-color: rgba(239, 68, 68, 0.45);
    }
    .alert-banner-left {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
    }
    .alert-reverse-tag {
      padding: 2px 7px;
      border-radius: 999px;
      font-size: 10px;
      font-weight: 700;
      letter-spacing: 0.04em;
      background: rgba(245, 158, 11, 0.16);
      color: #fde68a;
      border: 1px solid rgba(245, 158, 11, 0.4);
    }
    .alert-reverse-tag.off {
      background: rgba(139, 155, 180, 0.12);
      color: var(--muted);
      border-color: var(--border);
    }
    .alert-payload-code {
      font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
      font-size: 11px;
      color: var(--text);
      background: var(--bg);
      border: 1px solid var(--border);
      border-radius: 5px;
      padding: 2px 6px;
    }
    .alert-banner-actions {
      display: flex;
      align-items: center;
      gap: 6px;
    }
    .alert-webhook-box {
      background: var(--panel-2);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 6px 8px;
      font-size: 10px;
      color: var(--muted);
      margin-bottom: 6px;
      line-height: 1.45;
      word-break: break-all;
    }

    #chart-wrapper {
      position: relative;
      flex: 1 1 auto;
      min-height: 220px;
      width: 100%;
      overflow: hidden;
      touch-action: none;
      user-select: none;
    }
    #chart-container {
      position: absolute;
      inset: 0;
      width: 100%;
      height: 100%;
      overflow: hidden;
    }
    .chart-edge-nav {
      position: absolute;
      top: 10px;
      transform: none;
      z-index: 8;
      display: inline-flex;
      align-items: center;
      gap: 5px;
      padding: 8px 11px;
      border-radius: 999px;
      background: rgba(11, 15, 23, 0.86);
      backdrop-filter: blur(6px);
      border: 1px solid rgba(59, 130, 246, 0.45);
      color: #e2e8f0;
      font-size: 12px;
      font-weight: 700;
      cursor: pointer;
      box-shadow: 0 4px 14px rgba(0, 0, 0, 0.4);
      transition: background 0.15s ease, border-color 0.15s ease, opacity 0.15s ease;
    }
    .chart-edge-nav:hover {
      background: rgba(59, 130, 246, 0.28);
      border-color: #60a5fa;
      color: #ffffff;
    }
    .chart-edge-nav.at-edge {
      opacity: 0.45;
    }
    #chart-nav-begin {
      left: 10px;
    }
    #chart-nav-end {
      right: 74px;
    }
    .chart-zoom-bar {
      position: absolute;
      left: 10px;
      bottom: 34px;
      z-index: 7;
      display: inline-flex;
      gap: 4px;
      padding: 4px;
      border-radius: 8px;
      background: rgba(11, 15, 23, 0.84);
      backdrop-filter: blur(6px);
      border: 1px solid rgba(36, 48, 71, 0.9);
      box-shadow: 0 4px 12px rgba(0, 0, 0, 0.35);
    }
    .chart-zoom-bar button {
      padding: 3px 8px;
      font-size: 11px;
      font-weight: 700;
      border-radius: 5px;
    }
    #chart-height-resizer {
      flex-shrink: 0;
      height: 7px;
      cursor: row-resize;
      background: #0e1420;
      border-top: 1px solid var(--border);
      display: flex;
      align-items: center;
      justify-content: center;
      user-select: none;
      touch-action: none;
    }
    #chart-height-resizer span {
      width: 42px;
      height: 3px;
      border-radius: 999px;
      background: rgba(139, 155, 180, 0.4);
      transition: background 0.15s ease;
    }
    #chart-height-resizer:hover, #chart-height-resizer.dragging {
      background: rgba(59, 130, 246, 0.16);
    }
    #chart-height-resizer:hover span, #chart-height-resizer.dragging span {
      background: rgba(96, 165, 250, 0.9);
    }
    #empty-overlay {
      position: absolute;
      inset: 0;
      display: none;
      align-items: center;
      justify-content: center;
      background: rgba(11, 15, 23, 0.72);
      color: var(--muted);
      font-size: 14px;
      text-align: center;
      padding: 20px;
      pointer-events: none;
    }

    .telemetry {
      flex-shrink: 0;
      display: flex;
      flex-wrap: wrap;
      gap: 12px;
      padding: 6px 12px;
      font-size: 11px;
      color: var(--muted);
      background: #0e1420;
      border-top: 1px solid var(--border);
      font-variant-numeric: tabular-nums;
    }
    .telemetry b { color: var(--text); }

    .signal-pill {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      padding: 2px 8px;
      border-radius: 6px;
      font-size: 12px;
      font-weight: 700;
      background: rgba(34, 197, 94, 0.14);
      border: 1px solid rgba(34, 197, 94, 0.4);
      color: #86efac;
    }
    .signal-pill.none {
      background: rgba(139, 155, 180, 0.1);
      border-color: var(--border);
      color: var(--muted);
      font-weight: 500;
    }
    .signals-drawer {
      flex-shrink: 0;
      border-top: 1px solid var(--border);
      background: #0d131f;
      height: 110px;
      min-height: 34px;
      max-height: none;
      overflow-y: auto;
    }
    .signals-drawer-header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      padding: 7px 16px;
      font-size: 11px;
      font-weight: 600;
      color: var(--muted);
      background: var(--panel-2);
      border-bottom: 1px solid var(--border);
      position: sticky;
      top: 0;
    }
    .signals-table {
      width: 100%;
      border-collapse: collapse;
      font-size: 11px;
      font-variant-numeric: tabular-nums;
    }
    .signals-table th, .signals-table td {
      text-align: left;
      padding: 5px 12px;
      border-bottom: 1px solid rgba(36, 48, 71, 0.55);
    }
    .signals-table th {
      color: var(--muted);
      font-weight: 600;
    }
    .signals-table tbody tr {
      cursor: pointer;
    }
    .signals-table tbody tr:hover {
      background: rgba(34, 197, 94, 0.09);
    }
    .sig-buy {
      color: #4ade80;
      font-weight: 700;
    }
    .sig-sell {
      color: #f87171;
      font-weight: 700;
    }
    .sig-scope {
      display: inline-block;
      font-size: 10px;
      padding: 1px 6px;
      border-radius: 999px;
      border: 1px solid var(--border);
      color: var(--muted);
    }
    .sig-scope.on-chart {
      color: #86efac;
      border-color: rgba(34, 197, 94, 0.4);
      background: rgba(34, 197, 94, 0.12);
    }
    .sig-scope.older {
      color: #fde68a;
      border-color: rgba(245, 158, 11, 0.4);
      background: rgba(245, 158, 11, 0.12);
    }
    .signal-actions {
      display: inline-flex;
      align-items: center;
      gap: 10px;
    }
    .signal-actions button {
      padding: 3px 8px;
      font-size: 11px;
    }

    /* RIGHT SIDEBAR: DELTA EXCHANGE PANEL + STATIC NOTES */
    .sidebar {
      display: flex;
      flex-direction: column;
      gap: 12px;
      height: 100%;
      min-height: 0;
      overflow-y: auto;
      padding-right: 2px;
    }
    .panel-card {
      display: flex;
      flex-direction: column;
      gap: 10px;
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 13px;
    }
    .card-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
    }
    .card-head h3 {
      margin: 0;
      font-size: 13px;
      color: var(--text);
    }
    .env-badge {
      font-size: 10px;
      font-weight: 700;
      padding: 2px 7px;
      border-radius: 999px;
      border: 1px solid rgba(245, 158, 11, 0.45);
      background: rgba(245, 158, 11, 0.14);
      color: #fde68a;
    }
    .env-badge.live {
      border-color: rgba(239, 68, 68, 0.5);
      background: rgba(239, 68, 68, 0.16);
      color: #fca5a5;
    }
    .form-grid {
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 8px;
    }
    .field {
      display: flex;
      flex-direction: column;
      gap: 4px;
      font-size: 11px;
      color: var(--muted);
    }
    .field input, .field select {
      width: 100%;
      background: var(--bg);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 6px 8px;
      font-size: 12px;
    }
    .btn-row {
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 8px;
    }
    .btn-buy {
      background: rgba(34, 197, 94, 0.2);
      border-color: var(--green);
      color: #86efac;
      font-weight: 700;
    }
    .btn-buy:hover { background: rgba(34, 197, 94, 0.32); }
    .btn-sell {
      background: rgba(239, 68, 68, 0.2);
      border-color: var(--red);
      color: #fca5a5;
      font-weight: 700;
    }
    .btn-sell:hover { background: rgba(239, 68, 68, 0.32); }
    .btn-mini {
      padding: 3px 7px;
      font-size: 11px;
    }
    .btn-armed {
      background: rgba(239, 68, 68, 0.2);
      border-color: var(--red);
      color: #fca5a5;
      font-weight: 700;
    }
    .order-msg {
      font-size: 11px;
      padding: 6px 8px;
      border-radius: 6px;
      background: var(--panel-2);
      border: 1px solid var(--border);
      color: var(--muted);
      word-break: break-word;
    }
    .order-msg.ok { color: #86efac; border-color: rgba(34, 197, 94, 0.4); }
    .order-msg.err { color: #fca5a5; border-color: rgba(239, 68, 68, 0.45); }
    .mini-list {
      max-height: 120px;
      overflow-y: auto;
      display: flex;
      flex-direction: column;
      gap: 5px;
      font-size: 11px;
      font-variant-numeric: tabular-nums;
    }
    .mini-row {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
      padding: 5px 7px;
      border-radius: 6px;
      background: var(--bg);
      border: 1px solid rgba(36, 48, 71, 0.7);
    }
    .mini-row small { color: var(--muted); }
    .static-panel {
      display: flex;
      flex-direction: column;
      gap: 10px;
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 13px;
    }
    .static-panel h3 {
      margin: 0;
      font-size: 13px;
      color: var(--text);
    }
    .static-panel p {
      margin: 0;
      font-size: 12px;
      line-height: 1.5;
      color: var(--muted);
    }
    .static-panel textarea {
      width: 100%;
      min-height: 90px;
      resize: vertical;
      background: var(--bg);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 10px;
      font-family: inherit;
      font-size: 12px;
    }
    .badge-box {
      padding: 10px;
      border-radius: 8px;
      background: var(--panel-2);
      border: 1px solid var(--border);
      font-size: 11px;
      color: var(--muted);
      line-height: 1.6;
    }
    .badge-box code {
      color: #93c5fd;
      font-family: Consolas, monospace;
    }
    a.btn-reports {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      background: linear-gradient(135deg, rgba(59, 130, 246, 0.25), rgba(168, 85, 247, 0.25));
      color: #93c5fd;
      border: 1px solid #3b82f6;
      border-radius: 6px;
      padding: 6px 12px;
      font-size: 12px;
      font-weight: 700;
      text-decoration: none;
      cursor: pointer;
    }
    a.btn-reports:hover {
      background: linear-gradient(135deg, rgba(59, 130, 246, 0.4), rgba(168, 85, 247, 0.38));
      color: #ffffff;
    }
    .sizing-box {
      padding: 8px 10px;
      border-radius: 7px;
      background: #0d1422;
      border: 1px solid rgba(59, 130, 246, 0.35);
      font-size: 11px;
      display: flex;
      flex-direction: column;
      gap: 4px;
      margin-top: 8px;
      font-variant-numeric: tabular-nums;
    }
    .sizing-row {
      display: flex;
      justify-content: space-between;
      align-items: center;
    }
    .sizing-row span { color: var(--muted); }
    .sizing-row b { color: var(--text); }
    .sizing-note {
      font-size: 10px;
      color: #93c5fd;
      margin-top: 2px;
    }
    .sizing-note.err { color: #fca5a5; }
    #chart-gain-hud {
      position: absolute;
      top: 10px;
      left: 96px;
      z-index: 6;
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 10px;
      padding: 7px 11px;
      border-radius: 8px;
      background: rgba(11, 15, 23, 0.86);
      backdrop-filter: blur(6px);
      border: 1px solid rgba(59, 130, 246, 0.35);
      box-shadow: 0 4px 14px rgba(0, 0, 0, 0.35);
      font-size: 11px;
      font-variant-numeric: tabular-nums;
      max-width: calc(100% - 255px);
    }
    .hud-metric {
      display: flex;
      flex-direction: column;
      gap: 1px;
      padding-right: 10px;
      border-right: 1px solid rgba(36, 48, 71, 0.85);
    }
    .hud-metric:last-of-type {
      border-right: none;
      padding-right: 4px;
    }
    .hud-metric span {
      font-size: 10px;
      color: var(--muted);
    }
    .hud-metric strong {
      font-size: 12px;
      color: var(--text);
    }
    .hud-metric strong.gain-pos { color: #4ade80; }
    .hud-metric strong.gain-neg { color: #f87171; }
    .hud-actions {
      display: inline-flex;
      align-items: center;
      gap: 6px;
    }
    .hud-actions button {
      padding: 4px 9px;
      font-size: 11px;
      border-radius: 5px;
    }
    .hud-actions select {
      padding: 4px 6px;
      font-size: 11px;
      border-radius: 5px;
      font-weight: 700;
      color: #fbbf24;
    }
    .lev-field-wrap {
      grid-column: 1 / -1;
    }
    .lev-row {
      display: flex;
      align-items: center;
      gap: 6px;
    }
    .lev-row input {
      width: 72px;
      flex-shrink: 0;
    }
    .lev-presets {
      display: flex;
      flex-wrap: wrap;
      gap: 4px;
      flex: 1;
    }
    .lev-presets button {
      padding: 4px 6px;
      font-size: 10px;
      font-weight: 700;
    }
    .lev-presets button.lev-active {
      background: rgba(245, 158, 11, 0.22);
      border-color: var(--amber);
      color: #fde68a;
    }
  </style>
</head>
<body>
  <!-- STATIC HEADER & CONTROLS (Not refreshed by timer) -->
  <header>
    <div class="brand">
      <span>Bybit OHLCV Candlestick</span>
      <span class="tag">Subset Delta + Partial UI Refresh</span>
    </div>
    <div class="controls">
      <label>
        Symbol
        <select id="symbol-select"></select>
      </label>
      <label>
        Interval
        <select id="interval-select">
          <option value="1" selected>1m</option>
          <option value="3">3m</option>
          <option value="5">5m</option>
          <option value="15">15m</option>
          <option value="60">60m</option>
          <option value="D">1D</option>
        </select>
      </label>
      <label>
        Data Filter
        <select id="days-select">
          <option value="1" selected>1 Day (Default)</option>
          <option value="2">2 Days</option>
          <option value="3">3 Days</option>
          <option value="4">4 Days</option>
          <option value="5">5 Days</option>
          <option value="6">6 Days</option>
          <option value="7">7 Days (Max)</option>
        </select>
      </label>
      <label>
        Refresh
        <select id="refresh-select">
          <option value="500">0.5s</option>
          <option value="1000" selected>1s</option>
          <option value="2000">2s</option>
          <option value="5000">5s</option>
        </select>
      </label>
      <button id="toggle-signals" class="active">Signals: ON</button>
      <button id="toggle-order-markers" class="active">Chart Orders: ON</button>
      <button id="toggle-sound" class="active" title="Play distinct sounds for BUY, SELL, LONG, SHORT orders">Sound: ON</button>
      <button id="toggle-refresh" class="active">Auto-Refresh: ON</button>
      <button id="fit-btn">Reset Zoom</button>
      <a href="/reports" id="reports-btn" class="btn-reports">📊 Orders, Cash &amp; Stats Reports</a>
    </div>
  </header>

  <main>
    <!-- PARTIAL REFRESH ZONE: Only KPIs, chart bars, buy markers, and telemetry update -->
    <section class="live-region">
      <div class="kpi-strip">
        <div class="kpi-group">
          <span id="kpi-close" class="price-main">--</span>
          <div class="kpi-item">
            <span>Open</span>
            <strong id="kpi-open">--</strong>
          </div>
          <div class="kpi-item">
            <span>High</span>
            <strong id="kpi-high">--</strong>
          </div>
          <div class="kpi-item">
            <span>Low</span>
            <strong id="kpi-low">--</strong>
          </div>
          <div class="kpi-item">
            <span>Volume</span>
            <strong id="kpi-vol">--</strong>
          </div>
          <div class="kpi-item">
            <span>Candle State</span>
            <strong id="kpi-state">--</strong>
          </div>
          <div class="kpi-item">
            <span>Last BUY/SELL Signal</span>
            <span id="kpi-signal" class="signal-pill none">None in window</span>
          </div>
          <div class="kpi-item">
            <span>Net Gain Addition</span>
            <strong id="kpi-gain">$0.00 (0.00%)</strong>
          </div>
          <div class="kpi-item">
            <span>Active Position P&amp;L</span>
            <strong id="kpi-active-pnl" style="font-size:15px;">$0.0000 (Flat)</strong>
          </div>
        </div>
        <div class="pulse-wrap">
          <span id="status-dot" class="dot"></span>
          <span id="status-text">Connecting...</span>
        </div>
      </div>

      <div id="onscreen-alert-banner" role="alert">
        <div class="alert-banner-left">
          <span id="alert-banner-signal" class="signal-pill buy">BUY</span>
          <span id="alert-banner-reverse" class="alert-reverse-tag off">reverse: false</span>
          <strong id="alert-banner-meta">ETHUSD • Awaiting confirmation</strong>
          <code id="alert-banner-payload" class="alert-payload-code">{"signal":"BUY","reverse":false}</code>
        </div>
        <div class="alert-banner-actions">
          <button id="alert-banner-exec-btn" class="btn-mini btn-buy">Execute Now</button>
          <button id="alert-banner-dismiss-btn" class="btn-mini">Dismiss</button>
        </div>
      </div>

      <div id="chart-wrapper">
        <div id="chart-container"></div>
        <div id="chart-gain-hud">
          <div class="hud-metric">
            <span>Total Gain Addition</span>
            <strong id="hud-total-gain">$0.00 (0.00%)</strong>
          </div>
          <div class="hud-metric">
            <span>Realized (BUY→SELL)</span>
            <strong id="hud-realized-gain">$0.00</strong>
          </div>
          <div class="hud-metric">
            <span>Open / Live Gain</span>
            <strong id="hud-open-gain">$0.00</strong>
          </div>
          <div class="hud-metric">
            <span>Signal Gain Add</span>
            <strong id="hud-signal-gain">--</strong>
          </div>
          <div class="hud-metric">
            <span>Chart BUY / SELL</span>
            <strong id="hud-trade-counts">0B / 0S</strong>
          </div>
          <div class="hud-actions">
            <select id="hud-leverage" title="Configurable Leverage (applied to BUY sizing &amp; orders)">
              <option value="1" selected>1x</option>
              <option value="2">2x</option>
              <option value="3">3x</option>
              <option value="5">5x</option>
              <option value="10">10x</option>
              <option value="20">20x</option>
              <option value="25">25x</option>
              <option value="50">50x</option>
              <option value="100">100x</option>
              <option value="200">200x</option>
            </select>
            <button id="hud-buy-btn" class="btn-buy" title="Place BUY order on chart (Balance × Leverage)">▲ BUY</button>
            <button id="hud-sell-btn" class="btn-sell" title="Place SELL order on chart">▼ SELL</button>
          </div>
        </div>
        <button id="chart-nav-begin" type="button" class="chart-edge-nav" title="Click to go to beginning of chart">⏮ Begin</button>
        <button id="chart-nav-end" type="button" class="chart-edge-nav" title="Click to go to end (latest candle)">End ⏭</button>
        <div class="chart-zoom-bar" title="Zoom / adjust graph within fixed area">
          <button id="chart-zoom-out" type="button" title="Zoom out">−</button>
          <button id="chart-zoom-in" type="button" title="Zoom in">+</button>
          <button id="chart-zoom-fit" type="button" title="Fit entire chart in view">⤢ Fit</button>
        </div>
        <div id="empty-overlay">Waiting for OHLCV rows in dbo.BybitKlineOHLCV...</div>
      </div>

      <div id="chart-height-resizer" title="Drag up or down to resize chart height within dashboard area"><span></span></div>

      <div class="telemetry">
        <span>Data Filter: <b id="tel-days">1 Day</b></span>
        <span>Fetch Mode: <b id="tel-mode">--</b></span>
        <span>Rows Fetched: <b id="tel-rows">0</b></span>
        <span>Bars in Window: <b id="tel-window">0</b></span>
        <span>Signals (Chart / History): <b id="tel-signals" class="sig-buy">0 / 0</b></span>
        <span>Candle SQL: <b id="tel-ms">0 ms</b></span>
        <span>SP Signal SQL: <b id="tel-sig-ms">0 ms</b></span>
        <span>Last Sync: <b id="tel-time">--</b></span>
        <span>Full Page Reloads: <b>0</b></span>
      </div>

      <div class="signals-drawer">
        <div class="signals-drawer-header">
          <span id="sig-header-title">Historical &amp; Live Signals via <code>dbo.prGenerateSignal</code></span>
          <div class="signal-actions">
            <span id="sig-status" style="font-weight:400;">Loading history...</span>
            <button id="refresh-signals-btn">Refresh Signals</button>
          </div>
        </div>
        <table class="signals-table">
          <thead>
            <tr>
              <th>Signal</th>
              <th>Scope</th>
              <th>Candle Time (UTC)</th>
              <th>Candle Close</th>
              <th>Candle Vol</th>
              <th>3s Bucket (UTC)</th>
              <th>Bucket Avg Price</th>
              <th>Bucket Δ</th>
              <th>Bucket Qty</th>
              <th>Action</th>
            </tr>
          </thead>
          <tbody id="signals-tbody">
            <tr><td colspan="10" style="color:#8b9bb4;">Executing dbo.prGenerateSignal...</td></tr>
          </tbody>
        </table>
      </div>
    </section>

    <div id="sidebar-resizer" title="Drag left or right to resize chart width within dashboard area"></div>

    <!-- RIGHT SIDEBAR: DELTA EXCHANGE TRADING PANEL + STATIC NOTES -->
    <div class="sidebar">
      <!-- DELTA EXCHANGE ORDER & AUTO-TRADE PANEL -->
      <section class="panel-card" id="delta-panel">
        <div class="card-head">
          <h3>Delta Exchange India</h3>
          <span id="delta-env-badge" class="env-badge">CONNECTING</span>
        </div>

        <a href="/reports" class="btn-reports" style="justify-content:center;width:100%;padding:8px 12px;">
          📊 View Orders, Cash Balance &amp; Statistical Reports →
        </a>

        <!-- Wallet Balances -->
        <div>
          <div class="card-head" style="margin-bottom:6px;">
            <span style="font-size:11px;color:var(--muted);font-weight:600;">WALLET BALANCES</span>
            <button id="delta-refresh-bal" class="btn-mini">Refresh</button>
          </div>
          <div id="delta-balances-list" class="mini-list">
            <div class="mini-row"><small>Loading balances...</small></div>
          </div>
        </div>

        <!-- Quick Manual Order -->
        <div style="border-top:1px solid var(--border);padding-top:10px;">
          <div class="card-head" style="margin-bottom:6px;">
            <span style="font-size:11px;color:var(--muted);font-weight:600;">PLACE ORDER</span>
            <button id="delta-preview-btn" class="btn-mini" title="Check live balance, leverage, lot price &amp; lots">Recalculate Lots</button>
          </div>
          <div class="form-grid">
            <div class="field">
              <span>Delta Symbol</span>
              <input id="delta-symbol" type="text" value="BTCUSD" />
            </div>
            <div class="field">
              <span>Size (Lots — Auto Full Bal on BUY)</span>
              <input id="delta-size" type="number" min="1" step="1" value="1" />
            </div>
            <div class="field">
              <span>Order Type</span>
              <select id="delta-order-type">
                <option value="market" selected>Market</option>
                <option value="limit">Limit</option>
              </select>
            </div>
            <div class="field">
              <span>Split Margin (Trades)</span>
              <input id="delta-split-trades" type="number" min="1" max="100" step="1" value="1" title="Divide total available margin across N trades (e.g. 2, 3, 4)" />
            </div>
            <div class="field">
              <span>Limit Price</span>
              <input id="delta-limit-price" type="text" placeholder="Market" disabled />
            </div>
            <div class="field lev-field-wrap">
              <span>Leverage (x) — Configurable across Buy Sizing &amp; Orders</span>
              <div class="lev-row">
                <input id="delta-leverage" type="number" min="1" max="200" step="1" value="1" />
                <div class="lev-presets" id="delta-lev-presets">
                  <button type="button" data-lev="1" class="lev-active">1x</button>
                  <button type="button" data-lev="2">2x</button>
                  <button type="button" data-lev="5">5x</button>
                  <button type="button" data-lev="10">10x</button>
                  <button type="button" data-lev="20">20x</button>
                  <button type="button" data-lev="50">50x</button>
                  <button type="button" data-lev="100">100x</button>
                  <button type="button" data-lev="200">200x</button>
                </div>
              </div>
            </div>
          </div>

          <!-- Pre-Buy Balance/2, Leverage & Lot Price Sizing Box -->
          <div class="sizing-box" id="delta-sizing-box">
            <div class="sizing-row"><span>Total Account Balance:</span><b id="sizing-total-bal">--</b></div>
            <div class="sizing-row"><span id="sizing-alloc-label">Allocated Margin (1/1):</span><b id="sizing-half-bal" style="color:#60a5fa;">--</b></div>
            <div class="sizing-row"><span>Leverage &amp; Buying Power:</span><b id="sizing-buying-power" style="color:#f59e0b;">--</b></div>
            <div class="sizing-row"><span>Order Price:</span><b id="sizing-order-price">--</b></div>
            <div class="sizing-row"><span>1 Lot Notional / Margin:</span><b id="sizing-lot-price" style="color:#fbbf24;">--</b></div>
            <div class="sizing-row"><span>Calculated BUY Lots:</span><b id="sizing-calc-lots" style="color:#4ade80;">--</b></div>
            <div id="sizing-note" class="sizing-note">Checking balance, leverage &amp; lot sizing...</div>
          </div>

          <div class="btn-row" style="margin-top:8px;">
            <button id="delta-buy-btn" class="btn-buy">BUY (Full Bal Lots)</button>
            <button id="delta-sell-btn" class="btn-sell">SELL</button>
          </div>
          <div id="delta-order-msg" class="order-msg" style="margin-top:8px;">Ready to place order via delta_service.py</div>
        </div>

        <!-- Auto-Trade on New Live prGenerateSignal Triggers -->
        <div style="border-top:1px solid var(--border);padding-top:10px;">
          <div class="card-head" style="margin-bottom:6px;">
            <span style="font-size:11px;color:var(--muted);font-weight:600;">AUTO-TRADE (LIVE SIGNALS)</span>
            <button id="delta-auto-toggle" class="btn-mini paused">Auto-Trade: OFF</button>
          </div>
          <div class="form-grid">
            <div class="field">
              <span>Auto Size</span>
              <input id="delta-auto-size" type="number" min="1" step="1" value="1" />
            </div>
            <div class="field">
              <span>Auto Type</span>
              <select id="delta-auto-type">
                <option value="market" selected>Market</option>
                <option value="limit">Limit (Signal Close)</option>
              </select>
            </div>
            <div class="field lev-field-wrap">
              <span>Auto Leverage (x)</span>
              <div class="lev-row">
                <input id="delta-auto-leverage" type="number" min="1" max="200" step="1" value="1" />
                <div class="lev-presets" id="delta-auto-lev-presets">
                  <button type="button" data-lev="1" class="lev-active">1x</button>
                  <button type="button" data-lev="5">5x</button>
                  <button type="button" data-lev="10">10x</button>
                  <button type="button" data-lev="20">20x</button>
                  <button type="button" data-lev="50">50x</button>
                  <button type="button" data-lev="100">100x</button>
                  <button type="button" data-lev="200">200x</button>
                </div>
              </div>
            </div>
          </div>
          <div class="mini-row" style="margin-top:8px;">
            <div style="display:flex;flex-direction:column;gap:2px;">
              <span style="font-size:11px;font-weight:600;color:var(--text);">Auto Sell After Buy</span>
              <small id="delta-auto-sell-desc" style="font-size:10px;line-height:1.3;">
                OFF — single-order mode: places only the triggered BUY or SELL.
              </small>
            </div>
            <button id="delta-auto-sell-toggle" type="button" class="btn-mini paused" title="Enable/disable automatic follow-up SELL after BUY">Auto Sell: OFF</button>
          </div>
          <div id="delta-auto-note" style="font-size:10px;color:var(--muted);margin-top:6px;line-height:1.4;">
            Historical signals are snapshotted &amp; skipped on arm. Only brand-new live signals execute.
          </div>
        </div>

        <!-- Active Orders -->
        <div style="border-top:1px solid var(--border);padding-top:10px;">
          <div class="card-head" style="margin-bottom:6px;">
            <span style="font-size:11px;color:var(--muted);font-weight:600;">ACTIVE ORDERS</span>
            <button id="delta-refresh-orders" class="btn-mini">Refresh</button>
          </div>
          <div id="delta-orders-list" class="mini-list">
            <div class="mini-row"><small>Loading active orders...</small></div>
          </div>
        </div>

        <!-- Session Execution Log -->
        <div style="border-top:1px solid var(--border);padding-top:10px;">
          <div class="card-head" style="margin-bottom:6px;">
            <span style="font-size:11px;color:var(--muted);font-weight:600;">EXECUTION LOG</span>
            <a href="/reports" style="font-size:10px;color:#93c5fd;text-decoration:none;">Full SQL Ledger →</a>
          </div>
          <div id="delta-exec-log" class="mini-list">
            <div class="mini-row"><small>No orders placed this session.</small></div>
          </div>
        </div>

        <!-- Incoming Alert Webhook Feed -->
        <div style="border-top:1px solid var(--border);padding-top:10px;">
          <div class="card-head" style="margin-bottom:6px;">
            <span style="font-size:11px;color:var(--muted);font-weight:600;">ALERT WEBHOOK FEED</span>
            <button id="alert-copy-url-btn" class="btn-mini" type="button">Copy URL</button>
          </div>
          <div id="alert-webhook-info" class="alert-webhook-box">
            POST <code id="alert-webhook-url">/api/alert</code><br/>
            <code>{"signal": "BUY", "reverse": false}</code>
          </div>
          <div id="delta-alerts-list" class="mini-list">
            <div class="mini-row"><small>No incoming alerts yet.</small></div>
          </div>
        </div>
      </section>

      <!-- STATIC PANEL: Never refreshed; typing here proves partial UI updates -->
      <aside class="static-panel">
        <h3>Static UI Section (Untouched)</h3>
        <p>
          Type notes below — auto-refreshing candles, signals, and Delta balances never reset this box.
        </p>
        <textarea placeholder="Write trading notes here..."></textarea>
        <div class="badge-box">
          <div><b>How partial refresh works:</b></div>
          <div>1. Candles: <code>OpenTimeUtc &gt;= lastTime</code> + <code>series.update()</code></div>
          <div>2. Signals &amp; history: <code>EXEC dbo.prGenerateSignal</code></div>
          <div>3. Orders &amp; Reports: <code>dbo.OrderDetails</code> + <a href="/reports" style="color:#93c5fd;">/reports</a></div>
        </div>
      </aside>
    </div>
  </main>

  <script>
    // --- Chart initialization (created ONCE, never recreated) ---
    const chartContainer = document.getElementById("chart-container");
    const chart = LightweightCharts.createChart(chartContainer, {
      layout: {
        background: { type: "solid", color: "#121826" },
        textColor: "#cbd5e1",
      },
      grid: {
        vertLines: { color: "#1d2638" },
        horzLines: { color: "#1d2638" },
      },
      crosshair: { mode: LightweightCharts.CrosshairMode.Normal },
      rightPriceScale: {
        borderColor: "#243047",
        autoScale: true,
      },
      timeScale: {
        borderColor: "#243047",
        timeVisible: true,
        secondsVisible: false,
        fixLeftEdge: true,
        fixRightEdge: true,
        lockVisibleTimeRangeOnResize: true,
        rightOffset: 0,
      },
      handleScroll: {
        mouseWheel: false,
        pressedMouseMove: true,
        horzTouchDrag: true,
        vertTouchDrag: false,
      },
      handleScale: {
        mouseWheel: true,
        pinch: true,
        axisPressedMouseMove: { time: true, price: false },
        axisDoubleClickReset: { time: true, price: true },
      },
      kineticScroll: {
        touch: false,
        mouse: false,
      },
    });

    const candleSeries = chart.addCandlestickSeries({
      upColor: "#22c55e",
      downColor: "#ef4444",
      borderVisible: false,
      wickUpColor: "#22c55e",
      wickDownColor: "#ef4444",
    });
    candleSeries.priceScale().applyOptions({
      autoScale: true,
      scaleMargins: { top: 0.08, bottom: 0.22 },
    });

    const volumeSeries = chart.addHistogramSeries({
      priceFormat: { type: "volume" },
      priceScaleId: "",
    });
    volumeSeries.priceScale().applyOptions({
      scaleMargins: { top: 0.79, bottom: 0 },
    });

    function positionRightNavButton() {
      const btn = document.getElementById("chart-nav-end");
      if (!btn) return;
      let pw = 64;
      try {
        pw = chart.priceScale("right").width() || 64;
      } catch {}
      btn.style.right = Math.max(66, Math.round(pw) + 10) + "px";
    }

    new ResizeObserver(() => {
      chart.applyOptions({
        width: chartContainer.clientWidth,
        height: chartContainer.clientHeight,
      });
      positionRightNavButton();
    }).observe(chartContainer);
    requestAnimationFrame(() => {
      chart.applyOptions({
        width: chartContainer.clientWidth,
        height: chartContainer.clientHeight,
      });
      positionRightNavButton();
    });

    // --- State for subset-only fetching & prGenerateSignal history ---
    const state = {
      symbol: "BTCUSDT",
      interval: "1",
      days: 1, // Default: 1 day, max: 7 days
      refreshMs: 1000,
      signalRefreshMs: 5000,
      autoRefresh: true,
      showSignals: true,
      showOrderMarkers: true,
      firstBarTime: null,
      lastBarTime: null,
      lastClosePrice: null,
      windowCount: 0,
      historySignals: [], // Full historical + live output from dbo.prGenerateSignal
      chartOrders: [],    // Placed orders from SQL Server dbo.OrderDetails for gain & markers
      openEntryPriceLine: null,
      autoTradeEnabled: false,
      autoSellAfterBuy: false,
      autoTradeSaving: false,
      autoTradeDirty: false,
      activeBannerAlertId: null,
      lastAlertSeq: 0,
      leverage: 1,
      timerId: null,
      signalTimerId: null,
      alertTimerId: null,
      inFlight: false,
      signalsInFlight: false,
      requestSeq: 0,
      signalRequestSeq: 0,
      abortController: null,
      signalAbortController: null,
    };

    // DOM handles for ONLY the partial-refresh targets
    const el = {
      symbol: document.getElementById("symbol-select"),
      interval: document.getElementById("interval-select"),
      days: document.getElementById("days-select"),
      refresh: document.getElementById("refresh-select"),
      toggleSignals: document.getElementById("toggle-signals"),
      toggleOrderMarkers: document.getElementById("toggle-order-markers"),
      refreshSignalsBtn: document.getElementById("refresh-signals-btn"),
      toggle: document.getElementById("toggle-refresh"),
      fit: document.getElementById("fit-btn"),
      chartNavBegin: document.getElementById("chart-nav-begin"),
      chartNavEnd: document.getElementById("chart-nav-end"),
      chartZoomOut: document.getElementById("chart-zoom-out"),
      chartZoomIn: document.getElementById("chart-zoom-in"),
      chartZoomFit: document.getElementById("chart-zoom-fit"),
      chartHeightResizer: document.getElementById("chart-height-resizer"),
      sidebarResizer: document.getElementById("sidebar-resizer"),
      liveRegion: document.querySelector(".live-region"),
      signalsDrawer: document.querySelector(".signals-drawer"),
      mainLayout: document.querySelector("main"),
      overlay: document.getElementById("empty-overlay"),
      kpiClose: document.getElementById("kpi-close"),
      kpiOpen: document.getElementById("kpi-open"),
      kpiHigh: document.getElementById("kpi-high"),
      kpiLow: document.getElementById("kpi-low"),
      kpiVol: document.getElementById("kpi-vol"),
      kpiState: document.getElementById("kpi-state"),
      kpiSignal: document.getElementById("kpi-signal"),
      kpiGain: document.getElementById("kpi-gain"),
      kpiActivePnl: document.getElementById("kpi-active-pnl"),
      toggleSound: document.getElementById("toggle-sound"),
      hudTotalGain: document.getElementById("hud-total-gain"),
      hudRealizedGain: document.getElementById("hud-realized-gain"),
      hudOpenGain: document.getElementById("hud-open-gain"),
      hudSignalGain: document.getElementById("hud-signal-gain"),
      hudTradeCounts: document.getElementById("hud-trade-counts"),
      hudLeverage: document.getElementById("hud-leverage"),
      hudBuyBtn: document.getElementById("hud-buy-btn"),
      hudSellBtn: document.getElementById("hud-sell-btn"),
      dot: document.getElementById("status-dot"),
      status: document.getElementById("status-text"),
      sigStatus: document.getElementById("sig-status"),
      telDays: document.getElementById("tel-days"),
      telMode: document.getElementById("tel-mode"),
      telRows: document.getElementById("tel-rows"),
      telWindow: document.getElementById("tel-window"),
      telSignals: document.getElementById("tel-signals"),
      telMs: document.getElementById("tel-ms"),
      telSigMs: document.getElementById("tel-sig-ms"),
      telTime: document.getElementById("tel-time"),
      signalsTbody: document.getElementById("signals-tbody"),
      // Delta Exchange panel handles
      deltaEnvBadge: document.getElementById("delta-env-badge"),
      deltaBalancesList: document.getElementById("delta-balances-list"),
      deltaRefreshBal: document.getElementById("delta-refresh-bal"),
      deltaSymbol: document.getElementById("delta-symbol"),
      deltaSize: document.getElementById("delta-size"),
      deltaOrderType: document.getElementById("delta-order-type"),
      deltaLimitPrice: document.getElementById("delta-limit-price"),
      deltaSplitTrades: document.getElementById("delta-split-trades"),
      deltaLeverage: document.getElementById("delta-leverage"),
      deltaLevPresets: document.getElementById("delta-lev-presets"),
      deltaPreviewBtn: document.getElementById("delta-preview-btn"),
      deltaBuyBtn: document.getElementById("delta-buy-btn"),
      deltaSellBtn: document.getElementById("delta-sell-btn"),
      deltaOrderMsg: document.getElementById("delta-order-msg"),
      deltaAutoToggle: document.getElementById("delta-auto-toggle"),
      deltaAutoSellToggle: document.getElementById("delta-auto-sell-toggle"),
      deltaAutoSellDesc: document.getElementById("delta-auto-sell-desc"),
      deltaAutoSize: document.getElementById("delta-auto-size"),
      deltaAutoType: document.getElementById("delta-auto-type"),
      deltaAutoLeverage: document.getElementById("delta-auto-leverage"),
      deltaAutoLevPresets: document.getElementById("delta-auto-lev-presets"),
      deltaOrdersList: document.getElementById("delta-orders-list"),
      deltaRefreshOrders: document.getElementById("delta-refresh-orders"),
      deltaExecLog: document.getElementById("delta-exec-log"),
      onscreenAlertBanner: document.getElementById("onscreen-alert-banner"),
      alertBannerSignal: document.getElementById("alert-banner-signal"),
      alertBannerReverse: document.getElementById("alert-banner-reverse"),
      alertBannerMeta: document.getElementById("alert-banner-meta"),
      alertBannerPayload: document.getElementById("alert-banner-payload"),
      alertBannerExecBtn: document.getElementById("alert-banner-exec-btn"),
      alertBannerDismissBtn: document.getElementById("alert-banner-dismiss-btn"),
      alertCopyUrlBtn: document.getElementById("alert-copy-url-btn"),
      alertWebhookUrl: document.getElementById("alert-webhook-url"),
      deltaAlertsList: document.getElementById("delta-alerts-list"),
      sizingTotalBal: document.getElementById("sizing-total-bal"),
      sizingAllocLabel: document.getElementById("sizing-alloc-label"),
      sizingHalfBal: document.getElementById("sizing-half-bal"),
      sizingBuyingPower: document.getElementById("sizing-buying-power"),
      sizingOrderPrice: document.getElementById("sizing-order-price"),
      sizingLotPrice: document.getElementById("sizing-lot-price"),
      sizingCalcLots: document.getElementById("sizing-calc-lots"),
      sizingNote: document.getElementById("sizing-note"),
    };

    function mapToDeltaSymbol(sym) {
      const s = String(sym || "").trim().toUpperCase();
      return (s.endsWith("USDT") && s.length > 4) ? s.slice(0, -1) : s;
    }

    function fmtNum(v, decimals = 2) {
      if (v === null || v === undefined || Number.isNaN(Number(v))) return "--";
      return Number(v).toLocaleString(undefined, {
        minimumFractionDigits: decimals,
        maximumFractionDigits: decimals,
      });
    }

    function fmtSignedUsd(v, decimals = 2) {
      if (v === null || v === undefined || Number.isNaN(Number(v))) return "--";
      const n = Number(v);
      const sign = n > 0 ? "+" : (n < 0 ? "-" : "");
      return `${sign}$${fmtNum(Math.abs(n), decimals)}`;
    }

    function getIntervalSeconds() {
      return state.interval === "D" ? 86400 : Math.max(60, (Number(state.interval) || 1) * 60);
    }

    function computeOrderPnlAndMarkers() {
      const targetDelta = mapToDeltaSymbol(state.symbol);
      const intervalSec = getIntervalSeconds();
      const defaultCv = targetDelta === "ETHUSD" ? 0.01 : 0.001;
      const liveClose = state.lastClosePrice;

      const matchingOrders = (state.chartOrders || [])
        .filter(o => {
          if (String(o.order_status || "").toLowerCase() !== "placed") return false;
          const oChart = String(o.chart_symbol || "").trim().toUpperCase();
          const oDelta = String(o.delta_symbol || "").trim().toUpperCase();
          return oChart === state.symbol || oDelta === targetDelta;
        })
        .sort((a, b) => ((a.created_ts || 0) - (b.created_ts || 0)) || ((a.order_detail_id || 0) - (b.order_detail_id || 0)));

      const openBuys = [];  // FIFO queue: { lots, price, cv, feePerLot }
      const openSells = [];
      let realizedGain = 0;
      let totalCostBasis = 0;
      let buyCount = 0;
      let sellCount = 0;
      const orderMarkers = [];

      for (const o of matchingOrders) {
        const side = String(o.side || "").toUpperCase();
        const lots = Math.max(1, Number(o.order_lots || 1));
        const price = Number(o.average_fill_price ?? o.order_price ?? o.limit_price ?? o.market_price ?? 0);
        const cv = Number(o.contract_value || defaultCv);
        const fee = Number(o.paid_commission || 0);
        const feePerLot = fee / lots;
        if (!price || price <= 0) continue;

        let tradeGain = 0;
        let closedLots = 0;

        if (side === "BUY") {
          buyCount += 1;
          let rem = lots;
          while (rem > 0 && openSells.length > 0) {
            const head = openSells[0];
            const m = Math.min(rem, head.lots);
            const g = (head.price - price) * m * cv - (head.feePerLot + feePerLot) * m;
            tradeGain += g;
            realizedGain += g;
            totalCostBasis += head.price * m * head.cv;
            closedLots += m;
            head.lots -= m;
            rem -= m;
            if (head.lots <= 0) openSells.shift();
          }
          if (rem > 0) {
            openBuys.push({ lots: rem, price, cv, feePerLot });
          }
        } else {
          sellCount += 1;
          let rem = lots;
          while (rem > 0 && openBuys.length > 0) {
            const head = openBuys[0];
            const m = Math.min(rem, head.lots);
            const g = (price - head.price) * m * cv - (head.feePerLot + feePerLot) * m;
            tradeGain += g;
            realizedGain += g;
            totalCostBasis += head.price * m * head.cv;
            closedLots += m;
            head.lots -= m;
            rem -= m;
            if (head.lots <= 0) openBuys.shift();
          }
          if (rem > 0) {
            openSells.push({ lots: rem, price, cv, feePerLot });
          }
        }

        // Map order timestamp onto candle chart if within window
        const rawTs = o.created_ts;
        if (
          rawTs &&
          state.firstBarTime !== null &&
          state.lastBarTime !== null &&
          rawTs >= state.firstBarTime - intervalSec &&
          rawTs <= state.lastBarTime + intervalSec * 2
        ) {
          let snappedTime = rawTs - (rawTs % intervalSec);
          if (snappedTime < state.firstBarTime) snappedTime = state.firstBarTime;
          if (snappedTime > state.lastBarTime) snappedTime = state.lastBarTime;

          const isSell = side === "SELL";
          let txt = `ORD ${side} x${lots} @ ${fmtNum(price, 2)}`;
          if (closedLots > 0) {
            txt += ` (${fmtSignedUsd(tradeGain, 2)})`;
          }
          orderMarkers.push({
            time: snappedTime,
            position: isSell ? "aboveBar" : "belowBar",
            color: isSell ? "#f59e0b" : "#38bdf8",
            shape: isSell ? "arrowDown" : "arrowUp",
            size: 2,
            text: txt,
          });
        }
      }

      let unrealizedGain = 0;
      let openLots = 0;
      let openNotional = 0;
      let openWeightedPriceSum = 0;
      let openSide = null;

      if (openBuys.length > 0) {
        openSide = "BUY";
        for (const b of openBuys) {
          openLots += b.lots;
          openWeightedPriceSum += b.price * b.lots;
          openNotional += b.price * b.lots * b.cv;
          if (liveClose !== null && liveClose > 0) {
            unrealizedGain += (liveClose - b.price) * b.lots * b.cv - b.feePerLot * b.lots;
          }
        }
      } else if (openSells.length > 0) {
        openSide = "SELL";
        for (const s of openSells) {
          openLots += s.lots;
          openWeightedPriceSum += s.price * s.lots;
          openNotional += s.price * s.lots * s.cv;
          if (liveClose !== null && liveClose > 0) {
            unrealizedGain += (s.price - liveClose) * s.lots * s.cv - s.feePerLot * s.lots;
          }
        }
      }

      const avgEntryPrice = openLots > 0 ? (openWeightedPriceSum / openLots) : null;
      const totalGain = realizedGain + unrealizedGain;
      const denom = totalCostBasis + openNotional;
      const totalGainPct = denom > 0 ? (totalGain / denom) * 100 : 0;

      return {
        realizedGain,
        unrealizedGain,
        totalGain,
        totalGainPct,
        openLots,
        openSide,
        avgEntryPrice,
        buyCount,
        sellCount,
        orderMarkers,
      };
    }

    function computeSignalGainAndMarkers(onChartSignals) {
      const liveClose = state.lastClosePrice;
      const allSorted = [...state.historySignals].sort((a, b) => a.time - b.time);
      const signalMarkers = [];
      let openBuySig = null;
      let realizedSigPoints = 0;
      let realizedSigBase = 0;
      let closedPairs = 0;
      const pairTextByKey = new Map();

      for (const s of allSorted) {
        if (s.side === "BUY") {
          if (!openBuySig) openBuySig = s;
        } else if (s.side === "SELL" && openBuySig) {
          const diff = Number(s.close) - Number(openBuySig.close);
          const pct = openBuySig.close > 0 ? (diff / Number(openBuySig.close)) * 100 : 0;
          realizedSigPoints += diff;
          realizedSigBase += Number(openBuySig.close);
          closedPairs += 1;
          pairTextByKey.set(`${s.time}_${s.side}`, `${diff >= 0 ? "+" : ""}${fmtNum(diff, 2)} (${pct >= 0 ? "+" : ""}${fmtNum(pct, 2)}%)`);
          openBuySig = null;
        }
      }

      let openSigPoints = 0;
      let openSigBase = 0;
      if (openBuySig && liveClose !== null && liveClose > 0) {
        openSigPoints = liveClose - Number(openBuySig.close);
        openSigBase = Number(openBuySig.close);
      }

      const totalSigPoints = realizedSigPoints + openSigPoints;
      const totalSigBase = realizedSigBase + openSigBase;
      const totalSigPct = totalSigBase > 0 ? (totalSigPoints / totalSigBase) * 100 : 0;

      for (const s of onChartSignals) {
        const isSell = s.side === "SELL";
        const pairTxt = pairTextByKey.get(`${s.time}_${s.side}`);
        signalMarkers.push({
          time: s.time,
          position: isSell ? "aboveBar" : "belowBar",
          color: isSell ? "#ef4444" : "#00e676",
          shape: isSell ? "arrowDown" : "arrowUp",
          size: 2,
          text: pairTxt ? `SIG ${s.side} @ ${fmtNum(s.close, 2)} [${pairTxt}]` : `SIG ${s.side} @ ${fmtNum(s.close, 2)}`,
        });
      }

      return {
        signalMarkers,
        totalSigPoints,
        totalSigPct,
        hasSignals: allSorted.length > 0,
        closedPairs,
      };
    }

    function updateGainHudAndEntryLine(orderStats, sigStats) {
      const tGain = orderStats.totalGain;
      const tPct = orderStats.totalGainPct;
      const gainStr = `${fmtSignedUsd(tGain, 4)} (${tPct >= 0 ? "+" : ""}${fmtNum(tPct, 2)}%)`;
      const cls = tGain >= 0 ? "gain-pos" : "gain-neg";

      el.hudTotalGain.textContent = gainStr;
      el.hudTotalGain.className = cls;

      el.kpiGain.textContent = `${fmtSignedUsd(tGain, 2)} (${tPct >= 0 ? "+" : ""}${fmtNum(tPct, 2)}%)`;
      el.kpiGain.style.color = tGain >= 0 ? "#4ade80" : "#f87171";

      el.hudRealizedGain.textContent = fmtSignedUsd(orderStats.realizedGain, 4);
      el.hudRealizedGain.className = orderStats.realizedGain >= 0 ? "gain-pos" : "gain-neg";

      el.hudOpenGain.textContent = orderStats.openLots > 0
        ? `${fmtSignedUsd(orderStats.unrealizedGain, 4)} (${orderStats.openLots}L)`
        : "$0.00 (Flat)";
      el.hudOpenGain.className = orderStats.unrealizedGain >= 0 ? "gain-pos" : "gain-neg";

      if (el.kpiActivePnl) {
        if (orderStats.openLots > 0) {
          const u = orderStats.unrealizedGain;
          const sideTag = orderStats.openSide === "SELL" ? "SHORT" : "LONG";
          el.kpiActivePnl.textContent = `${fmtSignedUsd(u, 4)} (${sideTag} ${orderStats.openLots}L)`;
          el.kpiActivePnl.style.color = u > 0 ? "#4ade80" : (u < 0 ? "#f87171" : "#e6edf7");
        } else {
          el.kpiActivePnl.textContent = "$0.0000 (Flat)";
          el.kpiActivePnl.style.color = "#8b9bb4";
        }
      }

      if (sigStats && sigStats.hasSignals) {
        const sp = sigStats.totalSigPoints;
        const spct = sigStats.totalSigPct;
        el.hudSignalGain.textContent = `${sp >= 0 ? "+" : ""}${fmtNum(sp, 2)} (${spct >= 0 ? "+" : ""}${fmtNum(spct, 2)}%)`;
        el.hudSignalGain.className = sp >= 0 ? "gain-pos" : "gain-neg";
      } else {
        el.hudSignalGain.textContent = "--";
        el.hudSignalGain.className = "";
      }

      el.hudTradeCounts.textContent = `${orderStats.buyCount}B / ${orderStats.sellCount}S`;

      // Draw or update live average entry price line on the candlestick chart
      if (orderStats.openLots > 0 && orderStats.avgEntryPrice !== null) {
        const lineColor = orderStats.openSide === "BUY" ? "#22c55e" : "#ef4444";
        const lineTitle = `${orderStats.openSide} ENTRY (${orderStats.openLots}L) ${fmtSignedUsd(orderStats.unrealizedGain, 2)}`;
        if (state.openEntryPriceLine) {
          state.openEntryPriceLine.applyOptions({
            price: orderStats.avgEntryPrice,
            color: lineColor,
            title: lineTitle,
          });
        } else {
          state.openEntryPriceLine = candleSeries.createPriceLine({
            price: orderStats.avgEntryPrice,
            color: lineColor,
            lineWidth: 1,
            lineStyle: LightweightCharts.LineStyle.Dashed,
            axisLabelVisible: true,
            title: lineTitle,
          });
        }
      } else if (state.openEntryPriceLine) {
        candleSeries.removePriceLine(state.openEntryPriceLine);
        state.openEntryPriceLine = null;
      }
    }

    function renderChartMarkersAndGainHud() {
      const allSorted = [...state.historySignals].sort((a, b) => a.time - b.time);
      const onChartSignals = allSorted.filter(s => {
        if (state.firstBarTime === null || state.lastBarTime === null) return false;
        return s.time >= state.firstBarTime && s.time <= state.lastBarTime;
      });

      const orderStats = computeOrderPnlAndMarkers();
      const sigStats = computeSignalGainAndMarkers(onChartSignals);

      const combinedMarkers = [];
      if (state.showSignals) {
        combinedMarkers.push(...sigStats.signalMarkers);
      }
      if (state.showOrderMarkers) {
        combinedMarkers.push(...orderStats.orderMarkers);
      }
      combinedMarkers.sort((a, b) => a.time - b.time);
      candleSeries.setMarkers(combinedMarkers);

      updateGainHudAndEntryLine(orderStats, sigStats);
      return { allSorted, onChartSignals };
    }

    function updateKpiPartial(bar) {
      state.lastClosePrice = bar.close;
      const isUp = bar.close >= bar.open;
      el.kpiClose.textContent = fmtNum(bar.close, 2);
      el.kpiClose.className = "price-main " + (isUp ? "up" : "down");
      el.kpiOpen.textContent = fmtNum(bar.open, 2);
      el.kpiHigh.textContent = fmtNum(bar.high, 2);
      el.kpiLow.textContent = fmtNum(bar.low, 2);
      el.kpiVol.textContent = fmtNum(bar.volume, 4);
      el.kpiState.textContent = bar.confirmed ? "Closed" : "Forming (Live)";

      // Refresh live Gain Addition & open position price line on every candle tick
      const allSorted = [...state.historySignals].sort((a, b) => a.time - b.time);
      const onChartSignals = allSorted.filter(s => {
        if (state.firstBarTime === null || state.lastBarTime === null) return false;
        return s.time >= state.firstBarTime && s.time <= state.lastBarTime;
      });
      const orderStats = computeOrderPnlAndMarkers();
      const sigStats = computeSignalGainAndMarkers(onChartSignals);
      updateGainHudAndEntryLine(orderStats, sigStats);
    }

    function updateEdgeNavState(logicalRange) {
      if (!el.chartNavBegin || !el.chartNavEnd) return;
      const total = state.windowCount;
      if (!total || total <= 1 || !logicalRange) {
        el.chartNavBegin.classList.remove("at-edge");
        el.chartNavEnd.classList.remove("at-edge");
        return;
      }
      const lastIdx = total - 1;
      const isZoomedIn = (logicalRange.to - logicalRange.from) < (total - 2);
      el.chartNavBegin.classList.toggle("at-edge", isZoomedIn && logicalRange.from <= 0.5);
      el.chartNavEnd.classList.toggle("at-edge", isZoomedIn && logicalRange.to >= lastIdx - 0.5);
    }

    function getNavSpan() {
      const total = state.windowCount;
      if (total <= 1) return 1;
      const lr = chart.timeScale().getVisibleLogicalRange();
      if (!lr || (lr.to - lr.from) >= total - 2) {
        return Math.min(120, Math.max(25, Math.round(total * 0.2)));
      }
      return Math.max(10, Math.min(total - 1, lr.to - lr.from));
    }

    function jumpToChartBegin() {
      if (state.windowCount <= 0) return;
      const span = getNavSpan();
      chart.timeScale().setVisibleLogicalRange({
        from: 0,
        to: Math.min(state.windowCount - 1, span),
      });
      candleSeries.priceScale().applyOptions({ autoScale: true });
    }

    function jumpToChartEnd() {
      if (state.windowCount <= 0) return;
      const lastIdx = state.windowCount - 1;
      const span = getNavSpan();
      chart.timeScale().setVisibleLogicalRange({
        from: Math.max(0, lastIdx - span),
        to: lastIdx,
      });
      candleSeries.priceScale().applyOptions({ autoScale: true });
    }

    function zoomChartBy(factor) {
      const total = state.windowCount;
      if (total <= 1) return;
      const lastIdx = total - 1;
      const lr = chart.timeScale().getVisibleLogicalRange() || { from: 0, to: lastIdx };
      const curSpan = Math.max(10, lr.to - lr.from);
      const nextSpan = Math.max(10, Math.min(lastIdx, curSpan * factor));
      const center = (lr.from + lr.to) / 2;
      let nextFrom = center - nextSpan / 2;
      let nextTo = center + nextSpan / 2;
      if (nextFrom < 0) {
        nextTo = Math.min(lastIdx, nextTo - nextFrom);
        nextFrom = 0;
      }
      if (nextTo > lastIdx) {
        nextFrom = Math.max(0, nextFrom - (nextTo - lastIdx));
        nextTo = lastIdx;
      }
      chart.timeScale().setVisibleLogicalRange({ from: nextFrom, to: nextTo });
      candleSeries.priceScale().applyOptions({ autoScale: true });
    }

    function fitChartWithinBounds() {
      chart.timeScale().fitContent();
      candleSeries.priceScale().applyOptions({ autoScale: true });
    }

    chart.timeScale().subscribeVisibleLogicalRangeChange(updateEdgeNavState);

    function jumpToSignalTime(sigTime) {
      const intervalSec = state.interval === "D" ? 86400 : (Number(state.interval) || 1) * 60;
      const span = intervalSec * 30;
      let fromTs = sigTime - span;
      let toTs = sigTime + span;
      if (state.firstBarTime !== null && state.lastBarTime !== null) {
        const minSpan = Math.min(span * 2, Math.max(intervalSec * 2, state.lastBarTime - state.firstBarTime));
        if (fromTs < state.firstBarTime) {
          fromTs = state.firstBarTime;
          toTs = Math.min(state.lastBarTime, fromTs + minSpan);
        }
        if (toTs > state.lastBarTime) {
          toTs = state.lastBarTime;
          fromTs = Math.max(state.firstBarTime, toTs - minSpan);
        }
      }
      chart.timeScale().setVisibleRange({
        from: fromTs,
        to: toTs,
      });
    }

    function renderBuySignalsPartial() {
      const { allSorted, onChartSignals } = renderChartMarkersAndGainHud();

      el.telSignals.textContent = `${onChartSignals.length} / ${allSorted.length}`;

      if (allSorted.length === 0) {
        el.kpiSignal.textContent = "0 from prGenerateSignal";
        el.kpiSignal.className = "signal-pill none";
        el.signalsTbody.innerHTML =
          `<tr><td colspan="10" style="color:#8b9bb4;">No historical or live signals returned by dbo.prGenerateSignal for ${state.symbol}.</td></tr>`;
        return;
      }

      const latest = onChartSignals.length ? onChartSignals[onChartSignals.length - 1] : allSorted[allSorted.length - 1];
      const arrow = latest.side === "SELL" ? "▼" : "▲";
      el.kpiSignal.textContent = `${arrow} ${latest.side} @ ${fmtNum(latest.close, 2)} (${latest.candle_time_utc.slice(5, 16)} UTC)`;
      el.kpiSignal.className = "signal-pill";

      // Show full signal history (newest first); clicking an older signal expands Data Filter up to 7D and jumps to it
      el.signalsTbody.textContent = "";
      for (let i = allSorted.length - 1; i >= 0; i--) {
        const s = allSorted[i];
        const isOnChart = state.firstBarTime !== null && state.lastBarTime !== null
          && s.time >= state.firstBarTime && s.time <= state.lastBarTime;

        const tr = document.createElement("tr");
        tr.title = isOnChart
          ? "Click to jump to this historical signal on chart"
          : "Signal is older than current Data Filter — click to expand up to 7 Days and jump";

        tr.addEventListener("click", async () => {
          if (isOnChart) {
            jumpToSignalTime(s.time);
            return;
          }
          const ageDays = Math.ceil((Date.now() / 1000 - s.time) / 86400);
          const targetDays = Math.min(7, Math.max(state.days, ageDays));
          if (targetDays > state.days) {
            state.days = targetDays;
            el.days.value = String(targetDays);
            state.lastBarTime = null;
            await fetchSubset(true);
          }
          jumpToSignalTime(s.time);
        });

        const isSell = s.side === "SELL";
        const deltaPrefix = Number(s.price_change) >= 0 ? "+" : "";

        const tdSig = document.createElement("td");
        tdSig.textContent = (isSell ? "▼ " : "▲ ") + s.side;
        tdSig.className = isSell ? "sig-sell" : "sig-buy";
        tr.appendChild(tdSig);

        const tdScope = document.createElement("td");
        const badge = document.createElement("span");
        badge.className = "sig-scope " + (isOnChart ? "on-chart" : "older");
        badge.textContent = isOnChart ? "On Chart" : `>${state.days}D History`;
        tdScope.appendChild(badge);
        tr.appendChild(tdScope);

        const restCells = [
          { text: s.candle_time_utc },
          { text: fmtNum(s.close, 2) },
          { text: fmtNum(s.volume, 4) },
          { text: `${s.bucket_start_utc}–${s.bucket_end_utc}` },
          { text: fmtNum(s.avg_price, 4) },
          { text: deltaPrefix + fmtNum(s.price_change, 4), cls: isSell ? "sig-sell" : "sig-buy" },
          { text: fmtNum(s.total_qty, 4) },
        ];
        for (const c of restCells) {
          const td = document.createElement("td");
          td.textContent = c.text;
          if (c.cls) td.className = c.cls;
          tr.appendChild(td);
        }

        // 1-click prefill into Delta Exchange order panel
        const tdAct = document.createElement("td");
        const tradeBtn = document.createElement("button");
        tradeBtn.className = "btn-mini " + (isSell ? "btn-sell" : "btn-buy");
        tradeBtn.textContent = isSell ? "Sell" : "Buy";
        tradeBtn.title = "Pre-fill Delta Exchange order form with this signal";
        tradeBtn.addEventListener("click", (ev) => {
          ev.stopPropagation();
          el.deltaSymbol.value = mapToDeltaSymbol(state.symbol);
          el.deltaOrderType.value = "limit";
          el.deltaLimitPrice.disabled = false;
          el.deltaLimitPrice.value = String(s.close);
          el.deltaOrderMsg.className = "order-msg";
          el.deltaOrderMsg.textContent =
            `Pre-filled ${s.side} ${el.deltaSymbol.value} @ ${s.close}. Refreshing balance & lot sizing...`;
          fetchBuyOrderPreview();
        });
        tdAct.appendChild(tradeBtn);
        tr.appendChild(tdAct);

        el.signalsTbody.appendChild(tr);
      }
    }

    // --- Delta Exchange Partial UI Helpers ---
    function setDeltaOrderMessage(text, kind = "") {
      el.deltaOrderMsg.textContent = text;
      el.deltaOrderMsg.className = "order-msg" + (kind ? " " + kind : "");
    }

    function renderExecutionLog(entries) {
      el.deltaExecLog.textContent = "";
      if (!entries || entries.length === 0) {
        el.deltaExecLog.innerHTML = `<div class="mini-row"><small>No orders placed this session.</small></div>`;
        return;
      }
      for (const item of entries) {
        const row = document.createElement("div");
        row.className = "mini-row";
        const left = document.createElement("span");
        const sideEl = document.createElement("b");
        sideEl.className = item.side === "SELL" ? "sig-sell" : "sig-buy";
        sideEl.textContent = item.side;
        left.appendChild(sideEl);
        left.appendChild(document.createTextNode(` ${item.size} ${item.symbol} `));
        const srcEl = document.createElement("small");
        const srcMap = {
          auto_signal: "AUTO",
          alert_auto: "ALRT-AUTO",
          alert_manual: "ALRT",
          square_off: "REV-CLOSE",
        };
        srcEl.textContent = `(${srcMap[item.source] || "MAN"})`;
        left.appendChild(srcEl);

        const right = document.createElement("small");
        right.textContent = item.status === "placed"
          ? `#${item.order_id || "OK"} ${item.time_utc.slice(0, 8)}`
          : (item.status === "skipped"
            ? `SKIP: ${(item.error || "no long").slice(0, 24)}`
            : `ERR: ${(item.error || "failed").slice(0, 26)}`);
        if (item.status === "skipped") right.style.color = "#fbbf24";
        else if (item.status !== "placed") right.style.color = "#fca5a5";
        row.appendChild(left);
        row.appendChild(right);
        el.deltaExecLog.appendChild(row);
      }
    }

    function syncAutoLeveragePresetUi(levVal) {
      const lev = Math.max(1, Math.min(200, Number(levVal) || 1));
      if (el.deltaAutoLevPresets) {
        el.deltaAutoLevPresets.querySelectorAll("button").forEach(btn => {
          btn.classList.toggle("lev-active", Number(btn.dataset.lev) === lev);
        });
      }
    }

    function renderAutoTradeState(cfg) {
      state.autoTradeEnabled = Boolean(cfg && cfg.enabled);
      state.autoSellAfterBuy = Boolean(cfg && cfg.auto_sell_after_buy);
      el.deltaAutoToggle.textContent = state.autoTradeEnabled
        ? "Auto-Trade: ARMED"
        : "Auto-Trade: OFF";
      el.deltaAutoToggle.className = "btn-mini " + (state.autoTradeEnabled ? "btn-armed" : "paused");
      if (el.deltaAutoSellToggle) {
        el.deltaAutoSellToggle.textContent = state.autoSellAfterBuy
          ? "Auto Sell: ON"
          : "Auto Sell: OFF";
        el.deltaAutoSellToggle.className = "btn-mini " + (state.autoSellAfterBuy ? "btn-buy" : "paused");
      }
      if (el.deltaAutoSellDesc) {
        el.deltaAutoSellDesc.textContent = state.autoSellAfterBuy
          ? "ON — runs Sell-After-Buy exits & pending sell slices after BUY."
          : "OFF — single-order mode: places only the triggered BUY or SELL.";
      }
      if (state.autoTradeDirty) return;
      if (cfg && cfg.size && document.activeElement !== el.deltaAutoSize) {
        el.deltaAutoSize.value = String(cfg.size);
      }
      if (cfg && cfg.order_type && document.activeElement !== el.deltaAutoType) {
        el.deltaAutoType.value = cfg.order_type;
      }
      if (cfg && cfg.leverage && document.activeElement !== el.deltaAutoLeverage) {
        el.deltaAutoLeverage.value = String(cfg.leverage);
        syncAutoLeveragePresetUi(cfg.leverage);
      }
    }

    function syncLeverageUi(levVal) {
      const lev = Math.max(1, Math.min(200, Number(levVal) || 1));
      state.leverage = lev;
      if (document.activeElement !== el.deltaLeverage) {
        el.deltaLeverage.value = String(lev);
      }
      if (el.hudLeverage) {
        const hasOpt = Array.from(el.hudLeverage.options).some(o => Number(o.value) === lev);
        if (!hasOpt) {
          const opt = document.createElement("option");
          opt.value = String(lev);
          opt.textContent = `${lev}x`;
          el.hudLeverage.appendChild(opt);
        }
        el.hudLeverage.value = String(lev);
      }
      if (el.deltaLevPresets) {
        el.deltaLevPresets.querySelectorAll("button").forEach(btn => {
          btn.classList.toggle("lev-active", Number(btn.dataset.lev) === lev);
        });
      }
    }

    async function applyLeverageConfig(nextLev, syncExchange = true) {
      const lev = Math.max(1, Math.min(200, Number(nextLev) || 1));
      syncLeverageUi(lev);
      const symbol = el.deltaSymbol.value.trim().toUpperCase() || mapToDeltaSymbol(state.symbol);
      try {
        const res = await fetch("/api/delta/leverage", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            symbol,
            leverage: lev,
            sync_exchange: syncExchange,
          }),
        });
        const data = await res.json();
        if (!res.ok || data.error) throw new Error(data.error || ("HTTP " + res.status));
        syncLeverageUi(data.leverage);
        const exNote = data.exchange_synced
          ? "synced to Delta Exchange"
          : (data.exchange_warning ? "local sizing active (exchange sync deferred)" : "local sizing updated");
        setDeltaOrderMessage(`Leverage set to ${data.leverage}x for ${symbol} (${exNote}).`, "ok");
      } catch (err) {
        setDeltaOrderMessage("Leverage update error: " + err.message, "err");
      }
      await fetchBuyOrderPreview();
    }

    async function fetchDeltaStatus() {
      try {
        const qp = new URLSearchParams({
          symbol: state.symbol || "",
          delta_symbol: (el.deltaSymbol && el.deltaSymbol.value) ? el.deltaSymbol.value.trim().toUpperCase() : "",
        });
        const res = await fetch("/api/delta/status?" + qp.toString(), { cache: "no-store" });
        const data = await res.json();
        if (!data.available) {
          el.deltaEnvBadge.textContent = "UNAVAILABLE";
          el.deltaEnvBadge.className = "env-badge live";
          setDeltaOrderMessage("Delta client error: " + (data.error || "unavailable"), "err");
          return;
        }
        el.deltaEnvBadge.textContent = data.is_testnet ? "TESTNET" : "LIVE";
        el.deltaEnvBadge.className = "env-badge" + (data.is_testnet ? "" : " live");
        if (data.leverage_config) {
          const sym = el.deltaSymbol.value.trim().toUpperCase();
          const bySym = data.leverage_config.by_symbol || {};
          const symLev = bySym[sym] || data.leverage_config.leverage || 1;
          syncLeverageUi(symLev);
          if (
            (!data.auto_trade || !data.auto_trade.leverage) &&
            !state.autoTradeDirty &&
            document.activeElement !== el.deltaAutoLeverage
          ) {
            el.deltaAutoLeverage.value = String(symLev);
            syncAutoLeveragePresetUi(symLev);
          }
        }
        if (!state.autoTradeSaving) {
          renderAutoTradeState(data.auto_trade);
        }
        renderExecutionLog(data.execution_log);
        renderAlertsPanel(data.alerts || [], data.alert_seq);
      } catch (err) {
        el.deltaEnvBadge.textContent = "ERROR";
        setDeltaOrderMessage("Status error: " + err.message, "err");
      }
    }

    function renderAlertsPanel(alerts, nextSeq) {
      const list = Array.isArray(alerts) ? alerts : [];
      el.deltaAlertsList.textContent = "";
      if (list.length === 0) {
        el.deltaAlertsList.innerHTML = `<div class="mini-row"><small>No incoming alerts yet.</small></div>`;
      } else {
        for (const a of list.slice(0, 8)) {
          const row = document.createElement("div");
          row.className = "mini-row";
          const left = document.createElement("span");
          const sigEl = document.createElement("b");
          sigEl.className = a.signal === "SELL" ? "sig-sell" : "sig-buy";
          sigEl.textContent = a.signal;
          left.appendChild(sigEl);
          const revTxt = a.reverse ? " REV" : "";
          left.appendChild(document.createTextNode(` ${a.delta_symbol}${revTxt}`));

          const right = document.createElement("small");
          if (a.status === "executed") {
            const oid = a.execution && a.execution.order_id ? `#${a.execution.order_id}` : "OK";
            right.textContent = `EXEC ${oid} ${a.time_utc.slice(0, 8)}`;
            right.style.color = "#86efac";
          } else if (a.status === "error") {
            right.textContent = `ERR: ${(a.error || "failed").slice(0, 22)}`;
            right.style.color = "#fca5a5";
          } else {
            right.textContent = `WAIT ${a.time_utc.slice(0, 8)}`;
            right.style.color = "#fde68a";
          }
          row.appendChild(left);
          row.appendChild(right);
          el.deltaAlertsList.appendChild(row);
        }
      }

      const activeAlert = list.find(a => !a.dismissed && a.status === "pending_confirm")
        || list.find(a => !a.dismissed);

      if (!activeAlert) {
        state.activeBannerAlertId = null;
        el.onscreenAlertBanner.className = "";
        return;
      }

      state.activeBannerAlertId = activeAlert.id;
      const isSell = activeAlert.signal === "SELL";
      el.onscreenAlertBanner.className = "visible " + (isSell ? "sell" : "buy");
      el.alertBannerSignal.className = "signal-pill " + (isSell ? "sell" : "buy");
      el.alertBannerSignal.textContent = activeAlert.signal;
      el.alertBannerReverse.className = "alert-reverse-tag" + (activeAlert.reverse ? "" : " off");
      el.alertBannerReverse.textContent = activeAlert.reverse ? "reverse: true" : "reverse: false";
      el.alertBannerPayload.textContent = JSON.stringify(activeAlert.raw_payload || {
        signal: activeAlert.signal,
        reverse: Boolean(activeAlert.reverse),
      });

      const sqNote = activeAlert.squared_off
        ? ` | Closed ${activeAlert.squared_off.closed_side} ${activeAlert.squared_off.closed_size}`
        : "";
      let statusLabel = "Awaiting manual confirmation (Auto-Trade OFF)";
      if (activeAlert.status === "executed") {
        const oid = activeAlert.execution && activeAlert.execution.order_id ? `#${activeAlert.execution.order_id}` : "OK";
        statusLabel = `Executed ${oid}${sqNote}`;
      } else if (activeAlert.status === "error") {
        statusLabel = `Error: ${activeAlert.error || "failed"}${sqNote}`;
      }
      el.alertBannerMeta.textContent = `${activeAlert.delta_symbol} (${activeAlert.order_type}, ${activeAlert.size} lots) • ${statusLabel} • ${activeAlert.time_utc}`;
      el.alertBannerExecBtn.style.display = (activeAlert.status === "pending_confirm" || activeAlert.status === "error")
        ? "inline-block"
        : "none";

      if (typeof nextSeq === "number" && nextSeq > state.lastAlertSeq) {
        const prevSeq = state.lastAlertSeq;
        state.lastAlertSeq = nextSeq;
        if (prevSeq > 0 && activeAlert.status === "executed") {
          fetchDeltaOrders();
          fetchDeltaBalances();
          fetchBuyOrderPreview();
          fetchChartOrderHistory();
        }
      } else if (typeof nextSeq === "number" && state.lastAlertSeq === 0) {
        state.lastAlertSeq = nextSeq;
      }
    }

    async function executeBannerAlert() {
      const aid = state.activeBannerAlertId;
      if (!aid) return;
      el.alertBannerExecBtn.disabled = true;
      el.alertBannerExecBtn.textContent = "Executing...";
      try {
        const res = await fetch("/api/alerts/execute", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            alert_id: aid,
            symbol: el.deltaSymbol.value.trim().toUpperCase() || mapToDeltaSymbol(state.symbol),
            size: Math.max(1, Number(el.deltaAutoSize.value) || Number(el.deltaSize.value) || 1),
            order_type: el.deltaAutoType.value || el.deltaOrderType.value,
            limit_price: el.deltaLimitPrice.value.trim() || null,
            leverage: Math.max(1, Math.min(200, Number(el.deltaAutoLeverage.value) || state.leverage || 1)),
          }),
        });
        const data = await res.json();
        if (!res.ok || data.error) throw new Error(data.error || ("HTTP " + res.status));
        if (data.delta_status) {
          renderExecutionLog(data.delta_status.execution_log);
          renderAlertsPanel(data.delta_status.alerts || [], data.delta_status.alert_seq);
        }
        setDeltaOrderMessage("Alert executed via Delta Exchange.", "ok");
        fetchDeltaOrders();
        fetchDeltaBalances(true);
        fetchBuyOrderPreview();
        fetchChartOrderHistory();
      } catch (err) {
        setDeltaOrderMessage("Alert execution error: " + err.message, "err");
        await fetchDeltaStatus();
      } finally {
        el.alertBannerExecBtn.disabled = false;
        el.alertBannerExecBtn.textContent = "Execute Now";
      }
    }

    async function dismissBannerAlert(alertId) {
      try {
        const res = await fetch("/api/alerts/dismiss", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ alert_id: alertId || state.activeBannerAlertId || "" }),
        });
        const data = await res.json();
        if (res.ok) {
          renderAlertsPanel(data.alerts || [], data.alert_seq);
        }
      } catch {}
    }

    function renderBalancesList(list, summary = null) {
      el.deltaBalancesList.textContent = "";
      if (!list || !list.length) {
        el.deltaBalancesList.innerHTML = `<div class="mini-row"><small>No wallet balances returned.</small></div>`;
        return;
      }
      // Compute or use combined portfolio INR/USD net equity (matches Delta India header total)
      let totalInr = summary && summary.total_balance_inr != null ? Number(summary.total_balance_inr) : 0;
      let netEqUsd = summary && summary.net_equity_usd != null ? Number(summary.net_equity_usd) : 0;
      if (!summary) {
        for (const w of list) {
          const bInr = Number(w.balance_inr ?? 0);
          if (bInr > 0) totalInr += bInr;
          else if (String(w.asset_symbol || "").toUpperCase() === "INR") totalInr += Number(w.balance ?? 0);
        }
        netEqUsd = totalInr > 0 ? totalInr / 85.0 : 0;
      }
      if (totalInr > 0 || netEqUsd > 0) {
        const totRow = document.createElement("div");
        totRow.className = "mini-row";
        totRow.style.borderColor = "rgba(34, 197, 94, 0.45)";
        totRow.style.background = "rgba(34, 197, 94, 0.08)";
        const tLeft = document.createElement("b");
        tLeft.style.color = "#4ade80";
        tLeft.textContent = "TOTAL BALANCE";
        const tRight = document.createElement("b");
        tRight.style.color = "#4ade80";
        tRight.textContent = `₹${fmtNum(totalInr, 2)} INR ($${fmtNum(netEqUsd, 4)})`;
        totRow.appendChild(tLeft);
        totRow.appendChild(tRight);
        el.deltaBalancesList.appendChild(totRow);
      }

      // Show non-zero and primary (USD/INR) wallets first so real balances are immediately visible
      const sorted = [...list].sort((a, b) => {
        const aBal = Number(a.balance ?? a.available_balance ?? 0);
        const bBal = Number(b.balance ?? b.available_balance ?? 0);
        const aNz = aBal > 0 ? 1 : 0;
        const bNz = bBal > 0 ? 1 : 0;
        if (aNz !== bNz) return bNz - aNz;
        const aSym = String(a.asset_symbol || a.asset || "").toUpperCase();
        const bSym = String(b.asset_symbol || b.asset || "").toUpperCase();
        const prio = { INR: 3, USD: 2, USDT: 2, BTC: 1, ETH: 1 };
        return (prio[bSym] || 0) - (prio[aSym] || 0);
      });
      const nonZero = sorted.filter(w => Number(w.balance ?? w.available_balance ?? 0) > 0);
      const displayList = nonZero.length ? nonZero : sorted.slice(0, 6);

      for (const b of displayList) {
        const asset = b.asset_symbol || b.asset || b.currency || "ASSET";
        const availNum = Number(b.available_balance ?? b.balance ?? 0);
        const totalNum = Number(b.balance ?? availNum);
        const decimals = (totalNum > 0 && totalNum < 0.001) ? 8 : 4;
        const row = document.createElement("div");
        row.className = "mini-row";
        if (b.is_fallback) {
          row.title = b.gateway_warning || "Testnet gateway returned 504; using fallback Testnet balance.";
        }
        const left = document.createElement("b");
        left.textContent = b.is_fallback ? `${asset} (Testnet Fallback)` : asset;
        if (b.is_fallback) left.style.color = "#fbbf24";
        const right = document.createElement("span");
        const inrStr = b.balance_inr && Number(b.balance_inr) > 0 && asset !== "INR"
          ? ` (₹${fmtNum(b.balance_inr, 2)})`
          : "";
        right.textContent = `Avail: ${fmtNum(availNum, decimals)} / Bal: ${fmtNum(totalNum, decimals)}${inrStr}`;
        row.appendChild(left);
        row.appendChild(right);
        el.deltaBalancesList.appendChild(row);
      }
    }

    async function fetchDeltaBalances(force = false) {
      try {
        const url = force ? "/api/delta/balances?force=1" : "/api/delta/balances";
        const res = await fetch(url, { cache: "no-store" });
        const data = await res.json();
        if (!res.ok || data.error) throw new Error(data.error || ("HTTP " + res.status));
        const list = Array.isArray(data.balances) ? data.balances : (data.balances?.result || []);
        renderBalancesList(list, data.portfolio || null);
      } catch (err) {
        el.deltaBalancesList.innerHTML = `<div class="mini-row"><small style="color:#fca5a5;">${err.message}</small></div>`;
      }
    }

    // --- Distinct Order Sound Alerts (Web Audio API) ---
    let _audioCtx = null;
    state.soundEnabled = true;

    function _ensureAudioCtx() {
      const Ctx = window.AudioContext || window.webkitAudioContext;
      if (!Ctx) return null;
      if (!_audioCtx) _audioCtx = new Ctx();
      if (_audioCtx.state === "suspended") {
        _audioCtx.resume().catch(() => {});
      }
      return _audioCtx;
    }

    function _playTone(ctx, freq, startOffset, duration, type = "sine", gainVal = 0.14) {
      const osc = ctx.createOscillator();
      const gain = ctx.createGain();
      osc.type = type;
      osc.frequency.setValueAtTime(freq, ctx.currentTime + startOffset);
      gain.gain.setValueAtTime(0.001, ctx.currentTime + startOffset);
      gain.gain.linearRampToValueAtTime(gainVal, ctx.currentTime + startOffset + 0.015);
      gain.gain.exponentialRampToValueAtTime(0.001, ctx.currentTime + startOffset + duration);
      osc.connect(gain);
      gain.connect(ctx.destination);
      osc.start(ctx.currentTime + startOffset);
      osc.stop(ctx.currentTime + startOffset + duration + 0.02);
    }

    function playOrderSound(kind) {
      if (!state.soundEnabled) return;
      const ctx = _ensureAudioCtx();
      if (!ctx) return;
      const k = String(kind || "").toLowerCase();
      if (k === "buy" || k === "long") {
        _playTone(ctx, 660, 0.0, 0.11, "triangle", 0.16);
        _playTone(ctx, 880, 0.12, 0.16, "triangle", 0.16);
      } else if (k === "short") {
        _playTone(ctx, 360, 0.0, 0.10, "sawtooth", 0.09);
        _playTone(ctx, 270, 0.12, 0.14, "sawtooth", 0.09);
      } else if (k === "sell" || k === "exit") {
        _playTone(ctx, 620, 0.0, 0.11, "sine", 0.15);
        _playTone(ctx, 440, 0.12, 0.16, "sine", 0.15);
      } else if (k === "error") {
        _playTone(ctx, 185, 0.0, 0.22, "square", 0.08);
      } else {
        _playTone(ctx, 540, 0.0, 0.12, "sine", 0.12);
      }
    }

    document.addEventListener("pointerdown", _ensureAudioCtx, { once: true });

    function getSplitTradesDivisor() {
      const raw = el.deltaSplitTrades ? Number(el.deltaSplitTrades.value) : 1;
      if (!Number.isFinite(raw) || raw < 1) return 1;
      return Math.min(100, Math.max(1, raw));
    }

    function renderBuyOrderPreview(preview) {
      if (!preview) return;
      const asset = preview.asset_symbol || "USD";
      const lev = Number(preview.leverage || state.leverage || 1);
      const divisor = Number(preview.balance_divisor || getSplitTradesDivisor() || 1);
      syncLeverageUi(lev);
      if (el.sizingAllocLabel) {
        el.sizingAllocLabel.textContent = divisor > 1
          ? `Allocated Margin (1/${divisor} of ${divisor} trades):`
          : "Allocated Margin (Full 1/1):";
      }
      const inrSuffix = preview.total_balance_inr != null ? ` (₹${fmtNum(preview.total_balance_inr, 2)} INR)` : "";
      el.sizingTotalBal.textContent = `${fmtNum(preview.total_balance, 4)} ${asset}${inrSuffix}`;
      el.sizingHalfBal.textContent = `${fmtNum(preview.allocated_balance, 4)} ${asset}`;
      el.sizingBuyingPower.textContent = `${lev}x → ${fmtNum(preview.buying_power ?? (preview.allocated_balance * lev), 4)} ${asset}`;
      el.sizingOrderPrice.textContent = `${fmtNum(preview.order_price, 2)} (${preview.price_source || "live"})`;
      const marginLot = preview.margin_per_lot ?? (preview.lot_price / lev);
      el.sizingLotPrice.textContent = `${fmtNum(preview.lot_price, 4)} / ${fmtNum(marginLot, 4)} ${asset}`;
      el.sizingCalcLots.textContent = `${preview.calculated_lots} lots`;

      if (preview.calculated_lots >= 1) {
        el.deltaSize.value = String(preview.calculated_lots);
      } else {
        el.deltaSize.value = "0";
      }

      if (Array.isArray(preview.balances) && preview.balances.length) {
        renderBalancesList(preview.balances);
      }

      if (preview.can_place) {
        el.sizingNote.className = "sizing-note";
        const estMargin = preview.estimated_margin_required ?? (preview.calculated_lots * marginLot);
        const estComm = Number(preview.estimated_commission_required || 0);
        const commPart = estComm > 0 ? ` + Fee/GST: ${fmtNum(estComm, 4)} ${asset}` : "";
        el.sizingNote.textContent =
          `Margin Req: ${fmtNum(estMargin, 4)} ${asset}${commPart} | Notional: ${fmtNum(preview.estimated_order_value, 4)} ${asset} | Avail: ${fmtNum(preview.available_balance, 4)} ${asset}`;
      } else {
        el.sizingNote.className = "sizing-note err";
        el.sizingNote.textContent = preview.reason || "Insufficient balance for 1 lot.";
      }
    }

    async function fetchBuyOrderPreview(forceRefresh = false) {
      const symbol = el.deltaSymbol.value.trim().toUpperCase();
      const orderType = el.deltaOrderType.value;
      const limitPrice = orderType === "limit" ? el.deltaLimitPrice.value.trim() : "";
      const leverage = Math.max(1, Math.min(200, Number(el.deltaLeverage.value) || state.leverage || 1));
      const balanceDivisor = getSplitTradesDivisor();

      if (!symbol) return null;
      el.sizingNote.className = "sizing-note";
      el.sizingNote.textContent = `Checking live balance (1/${balanceDivisor}), ${leverage}x leverage, lot price & lots...`;

      try {
        const params = new URLSearchParams({
          symbol,
          order_type: orderType,
          leverage: String(leverage),
          balance_divisor: String(balanceDivisor),
        });
        if (forceRefresh) {
          params.set("force", "1");
        }
        if (orderType === "limit" && limitPrice) {
          params.set("limit_price", limitPrice);
        }
        const res = await fetch("/api/delta/buy-preview?" + params.toString(), { cache: "no-store" });
        const data = await res.json();
        if (!res.ok || data.error) throw new Error(data.error || ("HTTP " + res.status));
        renderBuyOrderPreview(data.preview);
        return data.preview;
      } catch (err) {
        el.sizingTotalBal.textContent = "--";
        el.sizingHalfBal.textContent = "--";
        el.sizingBuyingPower.textContent = "--";
        el.sizingOrderPrice.textContent = "--";
        el.sizingLotPrice.textContent = "--";
        el.sizingCalcLots.textContent = "--";
        el.sizingNote.className = "sizing-note err";
        el.sizingNote.textContent = "Pre-buy check failed: " + err.message;
        return null;
      }
    }

    async function fetchChartOrderHistory() {
      try {
        const res = await fetch("/api/order-details?limit=200", { cache: "no-store" });
        const data = await res.json();
        if (!res.ok || data.error) return;
        state.chartOrders = Array.isArray(data.orders) ? data.orders : [];
        renderChartMarkersAndGainHud();
      } catch {
        // Non-blocking background sync
      }
    }

    async function fetchDeltaOrders() {
      try {
        const res = await fetch("/api/delta/orders", { cache: "no-store" });
        const data = await res.json();
        if (!res.ok || data.error) throw new Error(data.error || ("HTTP " + res.status));
        const list = Array.isArray(data.orders) ? data.orders : (data.orders?.result || []);
        el.deltaOrdersList.textContent = "";
        if (!list.length) {
          el.deltaOrdersList.innerHTML = `<div class="mini-row"><small>No active open orders.</small></div>`;
          return;
        }
        for (const o of list) {
          const side = String(o.side || "").toUpperCase();
          const sym = o.product_symbol || o.symbol || ("PID:" + o.product_id);
          const sz = o.unfilled_size ?? o.size ?? "";
          const px = o.limit_price || o.order_type || "";
          const row = document.createElement("div");
          row.className = "mini-row";
          const left = document.createElement("span");
          const sideEl = document.createElement("b");
          sideEl.className = side === "SELL" ? "sig-sell" : "sig-buy";
          sideEl.textContent = side;
          left.appendChild(sideEl);
          left.appendChild(document.createTextNode(` ${sz} ${sym}`));
          const right = document.createElement("small");
          right.textContent = `@ ${px} (${o.state || "open"})`;
          row.appendChild(left);
          row.appendChild(right);
          el.deltaOrdersList.appendChild(row);
        }
      } catch (err) {
        el.deltaOrdersList.innerHTML = `<div class="mini-row"><small style="color:#fca5a5;">${err.message}</small></div>`;
      }
    }

    async function submitManualOrder(side) {
      const symbol = el.deltaSymbol.value.trim().toUpperCase();
      let size = Number(el.deltaSize.value);
      const orderType = el.deltaOrderType.value;
      const limitPrice = orderType === "limit" ? el.deltaLimitPrice.value.trim() : null;
      const leverage = Math.max(1, Math.min(200, Number(el.deltaLeverage.value) || state.leverage || 1));

      if (!symbol) {
        setDeltaOrderMessage("Enter a valid Delta symbol.", "err");
        return;
      }
      if (orderType === "limit" && !limitPrice) {
        setDeltaOrderMessage("Limit price is required for limit orders.", "err");
        return;
      }

      if (side === "buy") {
        setDeltaOrderMessage(`Checking live balance, ${leverage}x leverage & lot price for ${symbol} before BUY...`);
        const preview = await fetchBuyOrderPreview();
        if (!preview) {
          setDeltaOrderMessage("BUY aborted: unable to check current balance and lot price.", "err");
          return;
        }
        if (!preview.can_place || preview.calculated_lots < 1) {
          setDeltaOrderMessage("BUY aborted: " + (preview.reason || "Calculated lots is 0."), "err");
          return;
        }
        size = preview.calculated_lots;
        setDeltaOrderMessage(
          `Bal: ${fmtNum(preview.allocated_balance, 4)} ${preview.asset_symbol} × ${leverage}x = ${fmtNum(preview.buying_power, 4)} | Margin/Lot: ${fmtNum(preview.margin_per_lot, 4)} | Placing BUY ${size} lots @ ${fmtNum(preview.order_price, 2)}...`
        );
      } else {
        if (!size || size < 1) {
          setDeltaOrderMessage("Enter a valid size >= 1 for SELL.", "err");
          return;
        }
        setDeltaOrderMessage(`Submitting SELL ${size} ${symbol} (${orderType}, ${leverage}x)...`);
      }

      try {
        const res = await fetch("/api/delta/orders", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            symbol,
            chart_symbol: state.symbol,
            side,
            size,
            order_type: orderType,
            limit_price: limitPrice,
            leverage,
            balance_divisor: getSplitTradesDivisor(),
          }),
        });
        const data = await res.json();
        if (!res.ok || data.error) throw new Error(data.error || ("HTTP " + res.status));
        if (data.sizing) {
          renderBuyOrderPreview(data.sizing);
        }
        const exec = data.execution || {};
        if (data.status === "skipped") {
          setDeltaOrderMessage(`SELL skipped: ${data.reason || "No open long position"}`, "");
        } else {
          playOrderSound(side === "buy" ? "long" : "sell");
          const oid = exec.order_id || "submitted";
          const sqlId = data.order_detail_id ? ` | SQL #${data.order_detail_id}` : "";
          const pxStr = exec.order_price != null ? ` @ ${fmtNum(exec.order_price, 2)}` : "";
          setDeltaOrderMessage(
            `Order placed: ${side.toUpperCase()} ${exec.size || size} ${symbol}${pxStr} @ ${leverage}x (#${oid}${sqlId})`,
            "ok"
          );
        }
        await Promise.all([
          fetchDeltaStatus(),
          fetchDeltaOrders(),
          fetchDeltaBalances(),
          fetchBuyOrderPreview(),
          fetchChartOrderHistory(),
        ]);
      } catch (err) {
        playOrderSound("error");
        setDeltaOrderMessage("Order failed: " + err.message, "err");
        fetchDeltaStatus();
      }
    }

    async function saveAutoTradeConfig(nextEnabled, nextAutoSell = state.autoSellAfterBuy) {
      if (state.autoTradeSaving) return;
      state.autoTradeSaving = true;
      el.deltaAutoToggle.disabled = true;
      if (el.deltaAutoSellToggle) el.deltaAutoSellToggle.disabled = true;
      const isToggling = nextEnabled !== state.autoTradeEnabled;
      const isTogglingAutoSell = Boolean(nextAutoSell) !== Boolean(state.autoSellAfterBuy);
      if (isToggling) {
        el.deltaAutoToggle.textContent = nextEnabled ? "Arming..." : "Disarming...";
      }
      if (isTogglingAutoSell && el.deltaAutoSellToggle) {
        el.deltaAutoSellToggle.textContent = "Saving...";
      }
      try {
        const autoLev = Math.max(1, Math.min(200, Number(el.deltaAutoLeverage.value) || state.leverage || 1));
        el.deltaAutoLeverage.value = String(autoLev);
        syncAutoLeveragePresetUi(autoLev);
        const res = await fetch("/api/delta/auto-trade", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            enabled: nextEnabled,
            auto_sell_after_buy: Boolean(nextAutoSell),
            size: Math.max(1, Number(el.deltaAutoSize.value) || 1),
            order_type: el.deltaAutoType.value,
            leverage: autoLev,
            balance_divisor: getSplitTradesDivisor(),
            symbol: state.symbol,
            interval: state.interval,
            days: state.days,
          }),
        });
        const data = await res.json();
        if (!res.ok || data.error) throw new Error(data.error || ("HTTP " + res.status));
        state.autoTradeDirty = false;
        renderAutoTradeState(data.auto_trade);
        renderExecutionLog(data.execution_log);
        const effAutoLev = (data.auto_trade && data.auto_trade.leverage) || autoLev;
        syncLeverageUi(effAutoLev);
        fetchBuyOrderPreview(true);
        const autoSellOn = Boolean(data.auto_trade && data.auto_trade.auto_sell_after_buy);
        const autoSellLabel = autoSellOn ? "ON" : "OFF";
        let msg = "";
        let msgKind = "";
        if (isTogglingAutoSell && !isToggling) {
          msg = autoSellOn
            ? "Auto Sell After Buy turned ON (Sell-After-Buy exits & pending sell slices enabled)."
            : "Auto Sell After Buy turned OFF (single-order mode: places only the triggered BUY or SELL).";
          msgKind = "ok";
        } else if (data.auto_trade.enabled) {
          msg = `Auto-Trade ARMED (${data.auto_trade.size} lots, ${data.auto_trade.order_type}, ${effAutoLev}x, Auto Sell: ${autoSellLabel}). Historical signals skipped.`;
          msgKind = "ok";
        } else if (isToggling) {
          msg = `Auto-Trade disarmed (OFF, Auto Sell: ${autoSellLabel}).`;
        } else {
          msg = `Auto-Trade config updated (${data.auto_trade.size} lots, ${data.auto_trade.order_type}, ${effAutoLev}x, Auto Sell: ${autoSellLabel}; currently OFF).`;
        }
        setDeltaOrderMessage(msg, msgKind);
      } catch (err) {
        setDeltaOrderMessage("Auto-Trade error: " + err.message, "err");
        renderAutoTradeState({ enabled: state.autoTradeEnabled, auto_sell_after_buy: state.autoSellAfterBuy });
      } finally {
        state.autoTradeSaving = false;
        el.deltaAutoToggle.disabled = false;
        if (el.deltaAutoSellToggle) el.deltaAutoSellToggle.disabled = false;
      }
    }

    async function fetchSignalsFromProc(force = false) {
      if (state.signalsInFlight && !force) return;
      if (force && state.signalAbortController) {
        state.signalAbortController.abort();
      }

      const seq = ++state.signalRequestSeq;
      const controller = new AbortController();
      state.signalAbortController = controller;
      state.signalsInFlight = true;

      try {
        const params = new URLSearchParams({
          symbol: state.symbol,
          interval: state.interval,
          days: String(state.days),
        });
        const resp = await fetch("/api/signals?" + params.toString(), {
          cache: "no-store",
          signal: controller.signal,
        });
        const payload = await resp.json();
        if (seq !== state.signalRequestSeq) return;
        if (!resp.ok || payload.error) {
          throw new Error(payload.error || ("HTTP " + resp.status));
        }

        state.historySignals = payload.history_signals || payload.signals || [];
        el.telSigMs.textContent = payload.query_ms + " ms";
        el.sigStatus.textContent = `Synced ${payload.server_time_utc} (${payload.total_history_count} total)`;
        el.sigStatus.style.color = "#8b9bb4";
        renderBuySignalsPartial();

        if (payload.auto_executions && payload.auto_executions.length > 0) {
          const lastExec = payload.auto_executions[payload.auto_executions.length - 1];
          if (lastExec.status === "placed") {
            const sideLow = String(lastExec.side || "").toLowerCase();
            playOrderSound(sideLow === "buy" ? "long" : (sideLow === "short" ? "short" : "sell"));
          } else if (lastExec.status === "error") {
            playOrderSound("error");
          }
          const sqlTag = lastExec.order_detail_id ? ` | SQL #${lastExec.order_detail_id}` : "";
          setDeltaOrderMessage(
            lastExec.status === "placed"
              ? `AUTO ${lastExec.side} ${lastExec.size} ${lastExec.symbol} placed (#${lastExec.order_id || "OK"}${sqlTag})`
              : (lastExec.status === "skipped"
                ? `AUTO ${lastExec.side} skipped: ${lastExec.error}`
                : `AUTO ${lastExec.side} failed: ${lastExec.error}`),
            lastExec.status === "placed" ? "ok" : (lastExec.status === "skipped" ? "" : "err")
          );
          fetchDeltaStatus();
          fetchDeltaOrders();
          fetchDeltaBalances();
          fetchBuyOrderPreview();
          fetchChartOrderHistory();
        }
      } catch (err) {
        if (err.name === "AbortError") return;
        el.sigStatus.textContent = "SP Error: " + err.message;
        el.sigStatus.style.color = "#f87171";
      } finally {
        if (seq === state.signalRequestSeq) {
          state.signalsInFlight = false;
        }
      }
    }

    function flashPulse() {
      el.dot.classList.remove("err", "paused");
      el.dot.classList.add("flash");
      setTimeout(() => el.dot.classList.remove("flash"), 160);
    }

    async function fetchSubset(isInitial = false) {
      if (state.inFlight && !isInitial) return;
      if (isInitial && state.abortController) {
        state.abortController.abort();
      }

      const seq = ++state.requestSeq;
      const controller = new AbortController();
      state.abortController = controller;
      state.inFlight = true;

      try {
        const params = new URLSearchParams({
          symbol: state.symbol,
          interval: state.interval,
          days: String(state.days),
        });

        if (!isInitial && state.lastBarTime !== null) {
          params.set("since_ts", String(state.lastBarTime));
        }

        const resp = await fetch("/api/ohlcv?" + params.toString(), {
          cache: "no-store",
          signal: controller.signal,
        });
        const payload = await resp.json();
        if (seq !== state.requestSeq) return;
        if (!resp.ok || payload.error) {
          throw new Error(payload.error || ("HTTP " + resp.status));
        }

        const bars = payload.candles || [];

        if (payload.mode === "initial_subset") {
          if (bars.length === 0) {
            candleSeries.setData([]);
            volumeSeries.setData([]);
            state.firstBarTime = null;
            state.lastBarTime = null;
            state.windowCount = 0;
            el.overlay.style.display = "flex";
            el.overlay.textContent =
              `No rows found for ${state.symbol} (${state.interval}m) in the last ${state.days} day(s). Waiting for app.py...`;
          } else {
            el.overlay.style.display = "none";
            candleSeries.setData(bars.map(b => ({
              time: b.time, open: b.open, high: b.high, low: b.low, close: b.close,
            })));
            volumeSeries.setData(bars.map(b => ({
              time: b.time,
              value: b.volume,
              color: b.close >= b.open ? "rgba(34,197,94,0.35)" : "rgba(239,68,68,0.35)",
            })));
            chart.timeScale().fitContent();
            candleSeries.priceScale().applyOptions({ autoScale: true });
            state.firstBarTime = bars[0].time;
            state.lastBarTime = bars[bars.length - 1].time;
            state.windowCount = bars.length;
            positionRightNavButton();
            updateEdgeNavState(chart.timeScale().getVisibleLogicalRange());
            updateKpiPartial(bars[bars.length - 1]);
          }
          renderBuySignalsPartial();
        } else {
          let openedNewBar = false;
          if (bars.length > 0) {
            el.overlay.style.display = "none";
            for (const b of bars) {
              if (state.firstBarTime === null) {
                state.firstBarTime = b.time;
              }
              if (state.lastBarTime !== null && b.time > state.lastBarTime) {
                state.windowCount += 1;
                openedNewBar = true;
              }
              candleSeries.update({
                time: b.time, open: b.open, high: b.high, low: b.low, close: b.close,
              });
              volumeSeries.update({
                time: b.time,
                value: b.volume,
                color: b.close >= b.open ? "rgba(34,197,94,0.35)" : "rgba(239,68,68,0.35)",
              });
              state.lastBarTime = b.time;
            }
            updateKpiPartial(bars[bars.length - 1]);
            if (openedNewBar) {
              fetchSignalsFromProc(false);
            }
          }
        }

        const activeDays = payload.days || state.days;
        el.telDays.textContent = activeDays === 1 ? "1 Day" : `${activeDays} Days`;
        el.telMode.textContent = payload.mode === "initial_subset"
          ? `INITIAL (${activeDays}D)`
          : "DELTA ONLY";
        el.telRows.textContent = String(payload.rows_fetched);
        el.telWindow.textContent = String(state.windowCount);
        el.telMs.textContent = payload.query_ms + " ms";
        el.telTime.textContent = payload.server_time_utc;
        el.status.textContent = state.autoRefresh ? "Live (Partial Refresh)" : "Paused";
        if (state.autoRefresh) flashPulse();
      } catch (err) {
        if (err.name === "AbortError") return;
        el.dot.classList.add("err");
        el.status.textContent = "Error: " + err.message;
      } finally {
        if (seq === state.requestSeq) {
          state.inFlight = false;
        }
      }
    }

    function restartTimer() {
      if (state.timerId) clearInterval(state.timerId);
      if (state.signalTimerId) clearInterval(state.signalTimerId);
      if (state.alertTimerId) clearInterval(state.alertTimerId);
      state.timerId = null;
      state.signalTimerId = null;
      state.alertTimerId = setInterval(() => {
        fetchDeltaStatus();
      }, 2000);
      if (state.autoRefresh) {
        state.timerId = setInterval(() => {
          fetchSubset(state.lastBarTime === null);
        }, state.refreshMs);
        state.signalTimerId = setInterval(() => {
          fetchSignalsFromProc(false);
          fetchChartOrderHistory();
        }, Math.max(state.signalRefreshMs, state.refreshMs));
      }
    }

    function reloadSubsetWindow() {
      state.firstBarTime = null;
      state.lastBarTime = null;
      fetchSubset(true);
      fetchSignalsFromProc(true);
      fetchChartOrderHistory();
    }

    async function syncSymbolLeverageAndPreview() {
      const sym = el.deltaSymbol.value.trim().toUpperCase();
      if (sym) {
        try {
          const res = await fetch("/api/delta/leverage?symbol=" + encodeURIComponent(sym), { cache: "no-store" });
          const data = await res.json();
          if (res.ok && data.leverage) {
            syncLeverageUi(data.leverage);
          }
        } catch {}
      }
      await fetchBuyOrderPreview();
    }

    // --- Wire controls ---
    el.symbol.addEventListener("change", () => {
      state.symbol = el.symbol.value;
      el.deltaSymbol.value = mapToDeltaSymbol(state.symbol);
      reloadSubsetWindow();
      syncSymbolLeverageAndPreview();
    });
    el.interval.addEventListener("change", () => {
      state.interval = el.interval.value;
      reloadSubsetWindow();
    });
    el.days.addEventListener("change", () => {
      state.days = Math.min(7, Math.max(1, Number(el.days.value) || 1));
      reloadSubsetWindow();
    });
    el.refresh.addEventListener("change", () => {
      state.refreshMs = Number(el.refresh.value);
      restartTimer();
    });
    el.refreshSignalsBtn.addEventListener("click", () => {
      fetchSignalsFromProc(true);
    });
    el.toggleSignals.addEventListener("click", () => {
      state.showSignals = !state.showSignals;
      el.toggleSignals.textContent = state.showSignals ? "Signals: ON" : "Signals: OFF";
      el.toggleSignals.className = state.showSignals ? "active" : "paused";
      renderBuySignalsPartial();
    });
    el.toggleOrderMarkers.addEventListener("click", () => {
      state.showOrderMarkers = !state.showOrderMarkers;
      el.toggleOrderMarkers.textContent = state.showOrderMarkers ? "Chart Orders: ON" : "Chart Orders: OFF";
      el.toggleOrderMarkers.className = state.showOrderMarkers ? "active" : "paused";
      renderChartMarkersAndGainHud();
    });
    if (el.toggleSound) {
      el.toggleSound.addEventListener("click", () => {
        state.soundEnabled = !state.soundEnabled;
        el.toggleSound.textContent = state.soundEnabled ? "Sound: ON" : "Sound: OFF";
        el.toggleSound.className = state.soundEnabled ? "active" : "paused";
        if (state.soundEnabled) playOrderSound("buy");
      });
    }
    if (el.deltaSplitTrades) {
      el.deltaSplitTrades.addEventListener("change", () => {
        const d = getSplitTradesDivisor();
        el.deltaSplitTrades.value = String(d);
        fetchBuyOrderPreview(true);
      });
    }
    el.hudLeverage.addEventListener("change", () => applyLeverageConfig(el.hudLeverage.value));
    el.hudBuyBtn.addEventListener("click", () => submitManualOrder("buy"));
    el.hudSellBtn.addEventListener("click", () => submitManualOrder("sell"));
    el.toggle.addEventListener("click", () => {
      state.autoRefresh = !state.autoRefresh;
      el.toggle.textContent = state.autoRefresh ? "Auto-Refresh: ON" : "Auto-Refresh: PAUSED";
      el.toggle.className = state.autoRefresh ? "active" : "paused";
      el.dot.classList.toggle("paused", !state.autoRefresh);
      el.status.textContent = state.autoRefresh ? "Live (Partial Refresh)" : "Paused";
      restartTimer();
    });
    el.fit.addEventListener("click", fitChartWithinBounds);
    if (el.chartNavBegin) el.chartNavBegin.addEventListener("click", jumpToChartBegin);
    if (el.chartNavEnd) el.chartNavEnd.addEventListener("click", jumpToChartEnd);
    if (el.chartZoomOut) el.chartZoomOut.addEventListener("click", () => zoomChartBy(1.5));
    if (el.chartZoomIn) el.chartZoomIn.addEventListener("click", () => zoomChartBy(0.65));
    if (el.chartZoomFit) el.chartZoomFit.addEventListener("click", fitChartWithinBounds);

    if (el.chartHeightResizer && el.signalsDrawer && el.liveRegion) {
      el.chartHeightResizer.addEventListener("pointerdown", (ev) => {
        ev.preventDefault();
        const startY = ev.clientY;
        const startDrawerH = el.signalsDrawer.getBoundingClientRect().height;
        const maxDrawerH = Math.max(110, el.liveRegion.clientHeight - 320);
        el.chartHeightResizer.classList.add("dragging");

        const onMove = (moveEv) => {
          const dy = moveEv.clientY - startY;
          const nextH = Math.max(34, Math.min(maxDrawerH, Math.round(startDrawerH - dy)));
          el.signalsDrawer.style.height = nextH + "px";
        };
        const onEnd = () => {
          el.chartHeightResizer.classList.remove("dragging");
          window.removeEventListener("pointermove", onMove);
          window.removeEventListener("pointerup", onEnd);
          window.removeEventListener("pointercancel", onEnd);
        };
        window.addEventListener("pointermove", onMove);
        window.addEventListener("pointerup", onEnd);
        window.addEventListener("pointercancel", onEnd);
      });
    }

    if (el.sidebarResizer && el.mainLayout) {
      el.sidebarResizer.addEventListener("pointerdown", (ev) => {
        ev.preventDefault();
        const startX = ev.clientX;
        const sidebarEl = document.querySelector(".sidebar");
        const startW = sidebarEl ? sidebarEl.getBoundingClientRect().width : 350;
        const maxW = Math.min(520, Math.floor(el.mainLayout.clientWidth * 0.45));
        el.sidebarResizer.classList.add("dragging");

        const onMove = (moveEv) => {
          const dx = moveEv.clientX - startX;
          const nextW = Math.max(260, Math.min(maxW, Math.round(startW - dx)));
          document.documentElement.style.setProperty("--sidebar-width", nextW + "px");
        };
        const onEnd = () => {
          el.sidebarResizer.classList.remove("dragging");
          window.removeEventListener("pointermove", onMove);
          window.removeEventListener("pointerup", onEnd);
          window.removeEventListener("pointercancel", onEnd);
        };
        window.addEventListener("pointermove", onMove);
        window.addEventListener("pointerup", onEnd);
        window.addEventListener("pointercancel", onEnd);
      });
    }

    // --- Wire Delta Exchange panel controls ---
    el.deltaOrderType.addEventListener("change", () => {
      const isLimit = el.deltaOrderType.value === "limit";
      el.deltaLimitPrice.disabled = !isLimit;
      if (isLimit && !el.deltaLimitPrice.value && state.lastClosePrice !== null) {
        el.deltaLimitPrice.value = String(state.lastClosePrice);
      } else if (!isLimit) {
        el.deltaLimitPrice.value = "";
        el.deltaLimitPrice.placeholder = "Market";
      }
      fetchBuyOrderPreview();
    });
    el.deltaLeverage.addEventListener("change", () => applyLeverageConfig(el.deltaLeverage.value));
    el.deltaLevPresets.querySelectorAll("button").forEach(btn => {
      btn.addEventListener("click", () => applyLeverageConfig(btn.dataset.lev));
    });
    el.deltaSymbol.addEventListener("change", syncSymbolLeverageAndPreview);
    el.deltaLimitPrice.addEventListener("change", fetchBuyOrderPreview);
    el.deltaPreviewBtn.addEventListener("click", () => fetchBuyOrderPreview(true));
    el.deltaBuyBtn.addEventListener("click", () => submitManualOrder("buy"));
    el.deltaSellBtn.addEventListener("click", () => submitManualOrder("sell"));
    el.deltaRefreshBal.addEventListener("click", async () => {
      await fetchDeltaBalances(true);
      fetchBuyOrderPreview();
    });
    el.deltaRefreshOrders.addEventListener("click", fetchDeltaOrders);
    el.deltaAutoToggle.addEventListener("click", () => saveAutoTradeConfig(!state.autoTradeEnabled));
    if (el.deltaAutoSellToggle) {
      el.deltaAutoSellToggle.addEventListener("click", () =>
        saveAutoTradeConfig(state.autoTradeEnabled, !state.autoSellAfterBuy)
      );
    }
    el.deltaAutoSize.addEventListener("input", () => { state.autoTradeDirty = true; });
    el.deltaAutoSize.addEventListener("change", () => saveAutoTradeConfig(state.autoTradeEnabled));
    el.deltaAutoType.addEventListener("change", () => saveAutoTradeConfig(state.autoTradeEnabled));
    el.deltaAutoLeverage.addEventListener("input", () => {
      state.autoTradeDirty = true;
      syncAutoLeveragePresetUi(el.deltaAutoLeverage.value);
    });
    el.deltaAutoLeverage.addEventListener("change", () => saveAutoTradeConfig(state.autoTradeEnabled));
    el.deltaAutoLeverage.addEventListener("keydown", (ev) => {
      if (ev.key === "Enter") {
        ev.preventDefault();
        el.deltaAutoLeverage.blur();
        saveAutoTradeConfig(state.autoTradeEnabled);
      }
    });
    if (el.deltaAutoLevPresets) {
      el.deltaAutoLevPresets.querySelectorAll("button").forEach(btn => {
        btn.addEventListener("click", () => {
          el.deltaAutoLeverage.value = btn.dataset.lev;
          state.autoTradeDirty = true;
          syncAutoLeveragePresetUi(btn.dataset.lev);
          saveAutoTradeConfig(state.autoTradeEnabled);
        });
      });
    }
    el.alertBannerExecBtn.addEventListener("click", executeBannerAlert);
    el.alertBannerDismissBtn.addEventListener("click", () => dismissBannerAlert(state.activeBannerAlertId));
    if (el.alertWebhookUrl) {
      el.alertWebhookUrl.textContent = `${window.location.origin}/api/alert`;
    }
    el.alertCopyUrlBtn.addEventListener("click", async () => {
      const url = `${window.location.origin}/api/alert`;
      try {
        await navigator.clipboard.writeText(url);
        el.alertCopyUrlBtn.textContent = "Copied!";
        setTimeout(() => { el.alertCopyUrlBtn.textContent = "Copy URL"; }, 1200);
      } catch {
        setDeltaOrderMessage("Alert URL: " + url, "ok");
      }
    });

    // --- Bootstrap symbol dropdown, first subset + historical signals + Delta panel ---
    function populateSymbols(symbols) {
      el.symbol.textContent = "";
      for (const s of symbols) {
        const opt = document.createElement("option");
        opt.value = s;
        opt.textContent = s;
        el.symbol.appendChild(opt);
      }
      state.symbol = symbols[0];
      el.deltaSymbol.value = mapToDeltaSymbol(state.symbol);
    }

    (async function init() {
      try {
        const res = await fetch("/api/symbols");
        const data = await res.json();
        const symbols = data.symbols && data.symbols.length ? data.symbols : ["BTCUSDT", "ETHUSDT"];
        populateSymbols(symbols);
      } catch {
        populateSymbols(["BTCUSDT", "ETHUSDT"]);
      }
      await fetchDeltaStatus();
      await Promise.all([
        fetchSubset(true),
        fetchSignalsFromProc(true),
        fetchDeltaBalances(),
        fetchDeltaOrders(),
        fetchBuyOrderPreview(),
        fetchChartOrderHistory(),
      ]);
      restartTimer();
    })();
  </script>
</body>
</html>
"""


class DashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args) -> None:
        # Keep console quiet during high-frequency partial refreshes
        pass

    def _send_bytes(self, body: bytes, content_type: str, status: int = 200, no_store: bool = False) -> None:
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            if no_store:
                self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (ConnectionAbortedError, ConnectionResetError, BrokenPipeError, OSError):
            # Browser aborted or closed the connection mid-response (e.g., AbortController or tab reload)
            self.close_connection = True

    def _send_json(self, data: dict, status: int = 200) -> None:
        body = json.dumps(data).encode("utf-8")
        self._send_bytes(body, "application/json; charset=utf-8", status=status, no_store=True)

    def _send_html(self, html: str, status: int = 200) -> None:
        body = html.encode("utf-8")
        self._send_bytes(body, "text/html; charset=utf-8", status=status, no_store=False)

    def _read_json_body(self) -> dict:
        length = int(self.headers.get("Content-Length", "0") or "0")
        raw = self.rfile.read(length) if length > 0 else b"{}"
        return json.loads(raw.decode("utf-8") or "{}")

    def do_POST(self) -> None:
        parsed = urlparse(self.path)

        if parsed.path == "/api/delta/orders":
            try:
                body = self._read_json_body()
                raw_size = body.get("size")
                parsed_size = int(raw_size) if raw_size is not None and str(raw_size).strip() != "" else None
                raw_lev = body.get("leverage")
                parsed_lev = float(raw_lev) if raw_lev is not None and str(raw_lev).strip() != "" else None
                raw_div = body.get("balance_divisor")
                parsed_div = float(raw_div) if raw_div is not None and str(raw_div).strip() != "" else None
                result = place_delta_order(
                    symbol=body.get("symbol", ""),
                    side=body.get("side", ""),
                    size=parsed_size,
                    order_type=body.get("order_type", "market"),
                    limit_price=body.get("limit_price"),
                    client_order_id=body.get("client_order_id"),
                    source="manual",
                    chart_symbol=body.get("chart_symbol"),
                    leverage=parsed_lev,
                    allow_short=bool(body.get("allow_short", False)),
                    balance_divisor=parsed_div,
                )
                self._send_json(result)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, status=400)
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=500)
            return

        if parsed.path == "/api/delta/leverage":
            if delta_service is None:
                self._send_json({"error": f"delta_service unavailable: {_DELTA_IMPORT_ERROR}"}, status=503)
                return
            try:
                body = self._read_json_body()
                lev_raw = body.get("leverage")
                if lev_raw is None or str(lev_raw).strip() == "":
                    raise ValueError("leverage is required")
                sym_raw = body.get("symbol")
                sync_ex = bool(body.get("sync_exchange", True))
                cfg = delta_service.set_configured_leverage(
                    leverage=float(lev_raw),
                    symbol=str(sym_raw).strip().upper() if sym_raw else None,
                    sync_exchange=sync_ex,
                )
                self._send_json({"status": "success", **cfg})
            except ValueError as exc:
                self._send_json({"error": str(exc)}, status=400)
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=500)
            return

        if parsed.path == "/api/delta/auto-trade":
            try:
                body = self._read_json_body()
                raw_lev = body.get("leverage")
                parsed_lev = float(raw_lev) if raw_lev is not None and str(raw_lev).strip() != "" else None
                raw_auto_sell = body.get("auto_sell_after_buy")
                parsed_auto_sell = _parse_bool_flag(raw_auto_sell) if raw_auto_sell is not None else None
                raw_div = body.get("balance_divisor")
                parsed_div = float(raw_div) if raw_div is not None and str(raw_div).strip() != "" else None
                status_payload = configure_auto_trade(
                    enabled=bool(body.get("enabled", False)),
                    size=int(body.get("size", 1)),
                    order_type=str(body.get("order_type", "market")),
                    symbol=str(body.get("symbol", DEFAULT_SYMBOLS[0])).strip().upper(),
                    interval=str(body.get("interval", DEFAULT_INTERVALS[0])).strip(),
                    days=max(MIN_DAYS, min(MAX_DAYS, int(body.get("days", DEFAULT_DAYS)))),
                    leverage=parsed_lev,
                    auto_sell_after_buy=parsed_auto_sell,
                    balance_divisor=parsed_div,
                )
                self._send_json(status_payload)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, status=400)
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=500)
            return

        if parsed.path in ("/api/alert", "/api/webhook/alert"):
            try:
                body = self._read_json_body()
                secret_cfg = os.getenv("ALERT_WEBHOOK_SECRET", "").strip()
                if secret_cfg:
                    tok = str(self.headers.get("X-Auth-Token") or body.get("secret") or "").strip()
                    if tok != secret_cfg:
                        self._send_json({"error": "Unauthorized alert webhook"}, status=401)
                        return
                res = receive_onscreen_alert(body)
                self._send_json(res)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, status=400)
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=500)
            return

        if parsed.path == "/api/alerts/execute":
            try:
                body = self._read_json_body()
                res = execute_pending_alert(body.get("alert_id", ""), overrides=body)
                self._send_json(res)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, status=400)
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=500)
            return

        if parsed.path == "/api/alerts/dismiss":
            try:
                body = self._read_json_body()
                res = dismiss_alert(body.get("alert_id", ""))
                self._send_json(res)
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=500)
            return

        self._send_json({"error": "Not found"}, status=404)

    def do_GET(self) -> None:
        parsed = urlparse(self.path)

        if parsed.path == "/":
            self._send_html(HTML_PAGE)
            return

        if parsed.path == "/reports":
            self._send_html(reports_page.REPORTS_HTML_PAGE)
            return

        if parsed.path == "/api/reports/summary":
            try:
                payload = reports_page.build_reports_payload(
                    conn=get_db_connection(),
                    delta_service=delta_service,
                    fetch_signals_fn=fetch_signals_from_proc,
                    fetch_db_close_fn=_fetch_latest_db_close_price,
                )
                self._send_json(payload)
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=500)
            return

        if parsed.path == "/api/symbols":
            self._send_json({"symbols": fetch_available_symbols()})
            return

        if parsed.path == "/api/delta/status":
            qs = parse_qs(parsed.query)
            sym = qs.get("symbol", [None])[0]
            dsym = qs.get("delta_symbol", [None])[0]
            if sym or dsym:
                _set_active_symbol_ctx(chart_symbol=sym, delta_symbol=dsym)
            self._send_json(get_delta_status())
            return

        if parsed.path == "/api/alerts":
            with _trade_lock:
                alerts_copy = [dict(a) for a in _incoming_alerts[:30]]
                seq_val = _alert_seq
            self._send_json({"alert_seq": seq_val, "alerts": alerts_copy})
            return

        if parsed.path == "/api/delta/balances":
            if delta_service is None:
                self._send_json({"error": f"delta_service unavailable: {_DELTA_IMPORT_ERROR}"}, status=503)
                return
            qs = parse_qs(parsed.query)
            force_refresh = qs.get("force", ["0"])[0] in ("1", "true", "yes")
            try:
                bals = delta_service.get_wallet_balances(force_refresh=force_refresh)
                portfolio = delta_service.compute_wallet_portfolio_summary(bals)
                self._send_json({
                    "status": "success",
                    "balances": bals,
                    "portfolio": portfolio,
                })
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=400)
            return

        if parsed.path == "/api/delta/leverage":
            if delta_service is None:
                self._send_json({"error": f"delta_service unavailable: {_DELTA_IMPORT_ERROR}"}, status=503)
                return
            qs = parse_qs(parsed.query)
            symbol = qs.get("symbol", [None])[0]
            fetch_ex = qs.get("fetch_exchange", ["0"])[0] in ("1", "true", "yes")
            try:
                cfg = delta_service.get_configured_leverage(
                    symbol=symbol.strip().upper() if symbol else None,
                    fetch_exchange=fetch_ex,
                )
                self._send_json({"status": "success", **cfg})
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=400)
            return

        if parsed.path == "/api/delta/buy-preview":
            if delta_service is None:
                self._send_json({"error": f"delta_service unavailable: {_DELTA_IMPORT_ERROR}"}, status=503)
                return
            qs = parse_qs(parsed.query)
            symbol = qs.get("symbol", [DEFAULT_SYMBOLS[0]])[0].strip().upper()
            order_type = qs.get("order_type", ["market"])[0].strip().lower()
            limit_price = qs.get("limit_price", [None])[0]
            lev_raw = qs.get("leverage", [None])[0]
            div_raw = qs.get("balance_divisor", [None])[0]
            force_refresh = qs.get("force", ["0"])[0] in ("1", "true", "yes")
            try:
                parsed_lev = float(lev_raw) if lev_raw is not None and str(lev_raw).strip() != "" else None
                parsed_div = float(div_raw) if div_raw is not None and str(div_raw).strip() != "" else None
                self._send_json(
                    preview_buy_order(
                        symbol=symbol,
                        order_type=order_type,
                        limit_price=limit_price,
                        leverage=parsed_lev,
                        force_refresh_balance=force_refresh,
                        balance_divisor=parsed_div,
                    )
                )
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=400)
            return

        if parsed.path == "/api/order-details":
            qs = parse_qs(parsed.query)
            try:
                limit = int(qs.get("limit", ["25"])[0])
            except ValueError:
                limit = 25
            try:
                rows = order_db.fetch_recent_order_details(limit=limit, conn=get_db_connection())
                self._send_json({"status": "success", "orders": rows})
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=500)
            return

        if parsed.path == "/api/delta/orders":
            if delta_service is None:
                self._send_json({"error": f"delta_service unavailable: {_DELTA_IMPORT_ERROR}"}, status=503)
                return
            try:
                self._send_json({"status": "success", "orders": delta_service.list_active_orders()})
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=400)
            return

        if parsed.path == "/api/signals":
            qs = parse_qs(parsed.query)
            symbol = qs.get("symbol", [DEFAULT_SYMBOLS[0]])[0].strip().upper()
            interval = qs.get("interval", [DEFAULT_INTERVALS[0]])[0].strip()

            try:
                days = int(qs.get("days", [str(DEFAULT_DAYS)])[0])
                days = max(MIN_DAYS, min(MAX_DAYS, days))
            except ValueError:
                days = DEFAULT_DAYS

            try:
                payload = fetch_signals_from_proc(
                    symbol=symbol,
                    interval=interval,
                    days=days,
                )
                self._send_json(payload)
            except pyodbc.Error as exc:
                self._send_json({"error": str(exc)}, status=500)
            return

        if parsed.path == "/api/ohlcv":
            qs = parse_qs(parsed.query)
            symbol = qs.get("symbol", [DEFAULT_SYMBOLS[0]])[0].strip().upper()
            interval = qs.get("interval", [DEFAULT_INTERVALS[0]])[0].strip()

            try:
                days = int(qs.get("days", [str(DEFAULT_DAYS)])[0])
                days = max(MIN_DAYS, min(MAX_DAYS, days))
            except ValueError:
                days = DEFAULT_DAYS

            since_ts = None
            if "since_ts" in qs and qs["since_ts"][0]:
                try:
                    since_ts = int(qs["since_ts"][0])
                except ValueError:
                    self._send_json({"error": "Invalid since_ts parameter"}, status=400)
                    return

            try:
                payload = fetch_ohlcv_subset(
                    symbol=symbol,
                    interval=interval,
                    days=days,
                    since_ts=since_ts,
                )
                self._send_json(payload)
            except pyodbc.Error as exc:
                self._send_json({"error": str(exc)}, status=500)
            return

        self._send_json({"error": "Not found"}, status=404)


class ExclusiveDashboardServer(ThreadingHTTPServer):
    allow_reuse_address = False

    def handle_error(self, request, client_address) -> None:
        import sys
        _, exc, _ = sys.exc_info()
        if isinstance(exc, (ConnectionAbortedError, ConnectionResetError, BrokenPipeError)):
            return
        super().handle_error(request, client_address)


def main() -> None:
    parser = argparse.ArgumentParser(description="Live Candlestick & Delta Exchange Dashboard")
    parser.add_argument("--host", default=HOST, help=f"Bind host (default: {HOST})")
    parser.add_argument("--port", type=int, default=PORT, help=f"Bind port (default: {PORT})")
    args = parser.parse_args()

    try:
        order_db.ensure_order_details_table()
        _load_persisted_auto_trade_settings()
    except Exception as exc:
        print(f"[SQL Warning] Could not verify dbo.OrderDetails table at startup: {exc}")

    try:
        server = ExclusiveDashboardServer((args.host, args.port), DashboardHandler)
    except OSError as exc:
        print(f"[Error] Cannot bind to http://{args.host}:{args.port} ({exc}).")
        print("Another dashboard instance is already running on that port. Use a different --port (e.g. --port 8086) or stop the existing process.")
        raise SystemExit(1)

    print(f"Live candlestick dashboard running at http://{args.host}:{args.port}")
    print("Press Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down dashboard server...")
        server.shutdown()


if __name__ == "__main__":
    main()
