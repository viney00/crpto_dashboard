"""
TV-Optimized Live Trading Status Dashboard (Big-Font, Full-Screen, Constant Refresh).

Displays:
  - Current PNL Status (Unrealized PNL, Realized Cashflow, Net PNL after Brokerage & Funding)
  - Open Positions (Side, Size, Entry, Mark, Unrealized PNL, ROE%, Margin, Liq Price & Distance%)
  - Cash in Hand (Available USD/INR, Total Wallet Equity)
  - Cash & Margin Utilized (Position Margin, Order Margin, Blocked Margin, Utilization %)
  - Critical Indicators (BTCUSD/ETHUSD Mark & Funding, Effective Leverage, Exposure, Fills/Win-Rate,
    Brokerage Paid, Latest SQL Signals & Active Orders)

Usage:
    python tv_dashboard.py
    Then open http://127.0.0.1:8090 on your TV / browser (or http://<LAN-IP>:8090).
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import subprocess
import threading
import time
from typing import Any
from urllib.parse import parse_qs, urlparse

import pyodbc
import requests

import delta_service
import order_db
import reports_page

HOST = os.getenv("TV_DASHBOARD_HOST", "0.0.0.0")
PORT = int(os.getenv("TV_DASHBOARD_PORT", "8090"))
IST_TZ = timezone(timedelta(hours=5, minutes=30))

SQL_CONN_STR = os.getenv(
    "CRYPTO_SQL_CONN_STR",
    (
        "DRIVER={ODBC Driver 17 for SQL Server};"
        "SERVER=localhost;"
        "DATABASE=Crypto;"
        "Trusted_Connection=yes;"
    ),
)

_TICKER_SYMBOLS = ("BTCUSD", "ETHUSD")
LOGS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs")
_ROTATED_LOG_RE = re.compile(r"-\d{8}T\d{6}\.\d{3}\.log$", re.IGNORECASE)
_ERROR_LINE_RE = re.compile(
    r"(?:\b(?:error|traceback|exception|critical|fatal|failed|errno|syntaxerror|typeerror|valueerror|keyerror|runtimeerror|attributeerror|connectionerror|timeouterror|httperror|pyodbc\.error)\b|\[error\]|http error)",
    re.IGNORECASE,
)
_BENIGN_ERROR_RE = re.compile(r"\b(?:0\s+errors?|errors?\s*[:=]\s*0)\b", re.IGNORECASE)
_WARN_LINE_RE = re.compile(r"\b(?:warn|warning|skipped|retry|retrying|cooldown|timeout)\b", re.IGNORECASE)
_svc_status_lock = threading.Lock()
_svc_status_cache: tuple[float, dict[str, str]] = (0.0, {})
_SVC_STATUS_TTL_SEC = 3.0


def _f(val: Any, default: float = 0.0) -> float:
    if val is None or val == "":
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def _normalize_delta_symbol(symbol: str) -> str:
    sym = str(symbol or "").strip().upper()
    if sym.endswith("USDT") and len(sym) > 4:
        return sym[:-1]
    return sym


def _fetch_latest_db_close_price(symbol: str) -> float | None:
    """Return latest ClosePrice from dbo.BybitKlineOHLCV for fallback pricing if Delta ticker times out."""
    sym = str(symbol or "").strip().upper()
    if not sym:
        return None
    candidates = [sym]
    if sym.endswith("USD") and not sym.endswith("USDT"):
        candidates.append(sym + "T")
    elif sym.endswith("USDT"):
        candidates.append(sym[:-1])
    conn = None
    try:
        conn = pyodbc.connect(SQL_CONN_STR, autocommit=True, timeout=2)
        cur = conn.cursor()
        for cand in candidates:
            row = cur.execute(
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
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
    return None


def _persist_order_detail_safe(record: dict[str, Any]) -> tuple[int | None, str | None]:
    """Persist TV order execution record into SQL Server dbo.OrderDetails."""
    conn = None
    try:
        conn = pyodbc.connect(SQL_CONN_STR, autocommit=True, timeout=3)
        detail_id = order_db.insert_order_detail(record, conn=conn)
        return detail_id, None
    except Exception as exc:
        return None, str(exc)
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def preview_tv_buy_order(
    symbol: str,
    leverage: float | None = None,
    force_refresh_balance: bool = False,
) -> dict[str, Any]:
    """Preview BUY sizing (full available balance × leverage) for the TV quick-trade HUD."""
    delta_sym = _normalize_delta_symbol(symbol or "BTCUSD")
    fallback_price = _fetch_latest_db_close_price(delta_sym)
    sizing = delta_service.calculate_buy_order_sizing(
        symbol=delta_sym,
        order_type="market",
        limit_price=None,
        balance_divisor=1.0,
        leverage=leverage,
        fallback_price=fallback_price,
        force_refresh_balance=force_refresh_balance,
    )
    return {"status": "success", "preview": sizing}


def place_tv_order(
    symbol: str,
    side: str,
    leverage: float | None = None,
) -> dict[str, Any]:
    """Place a BUY or close-long SELL market order from the TV HUD and log it to dbo.OrderDetails."""
    side_clean = str(side or "").strip().lower()
    if side_clean not in ("buy", "sell"):
        raise ValueError("side must be 'buy' or 'sell'")

    delta_sym = _normalize_delta_symbol(symbol or "BTCUSD")
    eff_leverage = (
        delta_service._validate_leverage(leverage)
        if leverage is not None
        else delta_service.get_configured_leverage(delta_sym)["leverage"]
    )
    fallback_price = _fetch_latest_db_close_price(delta_sym)
    client_info = delta_service.get_client_info()
    env_label = "TESTNET" if client_info.get("is_testnet", True) else "LIVE"

    sizing: dict[str, Any] | None = None
    if side_clean == "buy":
        sizing = delta_service.calculate_buy_order_sizing(
            symbol=delta_sym,
            order_type="market",
            limit_price=None,
            balance_divisor=1.0,
            leverage=eff_leverage,
            fallback_price=fallback_price,
            force_refresh_balance=True,
        )
        size_int = int(sizing["calculated_lots"])
        order_price_val = float(sizing["order_price"])
        if size_int < 1:
            raise ValueError(
                sizing.get("reason")
                or f"Calculated lots is 0 for {delta_sym} at {eff_leverage:g}x leverage."
            )
    else:
        size_int = 0
        try:
            sizing = delta_service.calculate_buy_order_sizing(
                symbol=delta_sym,
                order_type="market",
                limit_price=None,
                balance_divisor=1.0,
                leverage=eff_leverage,
                fallback_price=fallback_price,
            )
        except Exception:
            sizing = None
        order_price_val = float(sizing["order_price"]) if sizing else fallback_price

    base_sql_record: dict[str, Any] = {
        "source": "tv_manual",
        "environment": env_label,
        "base_url": client_info.get("base_url"),
        "chart_symbol": delta_sym,
        "delta_symbol": delta_sym,
        "product_id": sizing.get("product_id") if sizing else None,
        "side": side_clean.upper(),
        "order_type": "market",
        "balance_asset": sizing.get("asset_symbol") if sizing else None,
        "total_balance": sizing.get("total_balance") if sizing else None,
        "available_balance": sizing.get("available_balance") if sizing else None,
        "balance_divisor": sizing.get("balance_divisor") if sizing else (1.0 if side_clean == "buy" else None),
        "allocated_balance": sizing.get("allocated_balance") if sizing else None,
        "leverage": sizing.get("leverage") if sizing else eff_leverage,
        "market_price": sizing.get("market_price") if sizing else fallback_price,
        "price_source": sizing.get("price_source") if sizing else None,
        "contract_value": sizing.get("contract_value") if sizing else None,
        "lot_price": sizing.get("lot_price") if sizing else None,
        "margin_per_lot": sizing.get("margin_per_lot") if sizing else None,
        "requested_lots": size_int if side_clean == "buy" else None,
        "calculated_lots": sizing.get("calculated_lots") if sizing else None,
        "order_lots": size_int,
        "order_price": order_price_val,
        "estimated_order_value": (
            round(size_int * float(sizing["lot_price"]), 8)
            if sizing and sizing.get("lot_price") is not None and size_int > 0
            else None
        ),
        "estimated_margin_required": (
            round(size_int * float(sizing["margin_per_lot"]), 8)
            if sizing and sizing.get("margin_per_lot") is not None and size_int > 0
            else None
        ),
        "raw_balance_snapshot": sizing.get("balances") if sizing else None,
    }

    try:
        if side_clean == "buy":
            resp, placed_size = delta_service.place_sized_buy_order(
                symbol=delta_sym,
                size=size_int,
                order_type="market",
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
            pid = base_sql_record["product_id"] or delta_service.get_product_id(delta_sym)
            resp = delta_service.close_or_reduce_long(
                product_id=pid,
                order_type="market",
                leverage=eff_leverage,
                symbol=delta_sym,
                close_full_position=True,
            )
            if isinstance(resp, dict) and resp.get("status") == "skipped":
                skip_reason = str(resp.get("reason") or "No open long position")
                skip_record = dict(base_sql_record)
                skip_record.update({
                    "product_id": pid,
                    "order_status": "skipped",
                    "order_lots": 0,
                    "error_message": skip_reason,
                    "raw_order_response": resp,
                })
                order_detail_id, _ = _persist_order_detail_safe(skip_record)
                return {
                    "status": "skipped",
                    "side": "SELL",
                    "symbol": delta_sym,
                    "reason": skip_reason,
                    "order_detail_id": order_detail_id,
                }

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
            "client_order_id": ex_fields.get("client_order_id"),
            "limit_price": ex_fields.get("limit_price"),
            "average_fill_price": ex_fields.get("average_fill_price"),
            "unfilled_size": ex_fields.get("unfilled_size"),
            "paid_commission": ex_fields.get("paid_commission"),
            "time_in_force": ex_fields.get("time_in_force"),
            "exchange_created_at": ex_fields.get("exchange_created_at"),
            "raw_order_response": resp,
        })
        if ex_fields.get("average_fill_price") is not None:
            sql_record["order_price"] = ex_fields["average_fill_price"]
            order_price_val = ex_fields["average_fill_price"]

        order_detail_id, _ = _persist_order_detail_safe(sql_record)
        return {
            "status": "success",
            "side": side_clean.upper(),
            "symbol": delta_sym,
            "size": size_int,
            "leverage": eff_leverage,
            "order_id": order_id,
            "order_price": order_price_val,
            "order_detail_id": order_detail_id,
            "sizing": sizing,
        }
    except Exception as exc:
        err_record = dict(base_sql_record)
        err_record.update({
            "order_status": "error",
            "error_message": str(exc),
        })
        _persist_order_detail_safe(err_record)
        raise


def _fetch_ticker_snapshot(symbol: str) -> dict[str, Any]:
    """Fetch public ticker snapshot (mark, spot, 24h change, funding rate) for TV indicators."""
    base = delta_service.BASE_URL if delta_service else "https://api.india.delta.exchange"
    urls = [f"{base}/v2/tickers/{symbol}"]
    if "testnet" in base.lower():
        urls.append(f"https://api.india.delta.exchange/v2/tickers/{symbol}")

    for url in urls:
        try:
            resp = requests.get(url, timeout=(2.0, 3.0), headers={"Accept": "application/json"})
            if resp.status_code == 200:
                payload = resp.json()
                res = payload.get("result") if isinstance(payload, dict) else None
                if isinstance(res, dict):
                    quotes = res.get("quotes") if isinstance(res.get("quotes"), dict) else {}
                    best_bid = _f(quotes.get("best_bid"))
                    best_ask = _f(quotes.get("best_ask"))
                    spread = max(0.0, best_ask - best_bid) if best_bid > 0 and best_ask > 0 else 0.0
                    return {
                        "symbol": symbol,
                        "mark_price": _f(res.get("mark_price")),
                        "spot_price": _f(res.get("spot_price")),
                        "last_price": _f(res.get("close")),
                        "best_bid": best_bid,
                        "best_ask": best_ask,
                        "spread": round(spread, 4),
                        "change_24h_pct": _f(res.get("mark_change_24h")),
                        "funding_rate_pct": round(_f(res.get("funding_rate")) * 100.0, 4),
                        "volume_24h": _f(res.get("volume")),
                    }
        except Exception:
            continue
    return {
        "symbol": symbol,
        "mark_price": 0.0,
        "spot_price": 0.0,
        "last_price": 0.0,
        "best_bid": 0.0,
        "best_ask": 0.0,
        "spread": 0.0,
        "change_24h_pct": 0.0,
        "funding_rate_pct": 0.0,
        "volume_24h": 0.0,
    }


def _fetch_sql_indicators() -> dict[str, Any]:
    """Read lightweight SQL Server indicators (latest signal, pending slices, last position sync)."""
    out: dict[str, Any] = {
        "sql_ok": False,
        "latest_signal": None,
        "pending_slices": 0,
        "last_position_sync_utc": None,
        "today_sql_orders": 0,
        "today_placed": 0,
        "today_errors": 0,
    }
    conn = None
    try:
        conn = pyodbc.connect(SQL_CONN_STR, autocommit=True, timeout=2)
        cur = conn.cursor()

        row_sig = cur.execute(
            """
            SELECT TOP (1) Symbol, Side, ClosePrice, OpenTimeUtc, stage1, stage2
            FROM dbo.Orders WITH (NOLOCK)
            ORDER BY OpenTimeUtc DESC;
            """
        ).fetchone()
        if row_sig:
            out["latest_signal"] = {
                "symbol": str(row_sig[0] or ""),
                "side": str(row_sig[1] or "").upper(),
                "price": _f(row_sig[2]),
                "time_utc": row_sig[3].strftime("%H:%M:%S") if hasattr(row_sig[3], "strftime") else str(row_sig[3] or ""),
                "stage1": str(row_sig[4] or ""),
                "stage2": str(row_sig[5] or ""),
            }

        pending_cnt = cur.execute(
            """
            SELECT COUNT(*)
            FROM dbo.Orders WITH (NOLOCK)
            WHERE Side = 'BUY'
              AND stage2 IN ('ClosePending', 'ReducePending')
              AND ISNULL(ReducedQty, 0) > 0;
            """
        ).fetchone()
        out["pending_slices"] = int(pending_cnt[0]) if pending_cnt else 0

        if cur.execute("SELECT OBJECT_ID(N'dbo.DeltaOpenPositions', N'U')").fetchone()[0] is not None:
            sync_row = cur.execute(
                "SELECT TOP (1) FetchedAtUtc FROM dbo.DeltaOpenPositions WITH (NOLOCK) ORDER BY FetchedAtUtc DESC;"
            ).fetchone()
            if sync_row and hasattr(sync_row[0], "strftime"):
                out["last_position_sync_utc"] = sync_row[0].strftime("%Y-%m-%d %H:%M:%S")

        if cur.execute("SELECT OBJECT_ID(N'dbo.OrderDetails', N'U')").fetchone()[0] is not None:
            od_row = cur.execute(
                """
                SELECT
                    COUNT(*),
                    SUM(CASE WHEN OrderStatus = 'placed' THEN 1 ELSE 0 END),
                    SUM(CASE WHEN OrderStatus = 'error' THEN 1 ELSE 0 END)
                FROM dbo.OrderDetails WITH (NOLOCK)
                WHERE CreatedAtUtc >= CAST(SYSUTCDATETIME() AS DATE);
                """
            ).fetchone()
            if od_row:
                out["today_sql_orders"] = int(od_row[0] or 0)
                out["today_placed"] = int(od_row[1] or 0)
                out["today_errors"] = int(od_row[2] or 0)

        out["sql_ok"] = True
    except Exception as exc:
        out["sql_error"] = str(exc)
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
    return out


def _extract_last_completed_trades(fills: list[dict[str, Any]], limit: int = 4) -> list[dict[str, Any]]:
    """
    Build the last `limit` end-to-end closed trades from Delta fills.
    Returns only: qty (quantity), amount (notional USD), and pnl (net USD after commission).
    """
    if not fills:
        return []
    fills_asc = sorted(fills, key=lambda x: str(x.get("created_at") or ""))
    accum_comm_by_sym: dict[str, float] = {}
    completed: list[dict[str, Any]] = []

    for fill in fills_asc:
        sym = str(fill.get("product_symbol") or "").upper()
        if not sym:
            continue
        md = fill.get("meta_data") if isinstance(fill.get("meta_data"), dict) else {}
        np = md.get("new_position") if isinstance(md.get("new_position"), dict) else {}
        fill_comm = _f(fill.get("commission"))
        np_size = _f(np.get("size")) if np.get("size") is not None else None
        rpnl_raw = np.get("realized_pnl")

        cycle_comm = accum_comm_by_sym.get(sym, 0.0) + fill_comm

        if rpnl_raw is not None:
            cv = _f((fill.get("product") or {}).get("contract_value"), reports_page._default_contract_value(sym))
            qty = _f(fill.get("size"))
            price = _f(fill.get("price"))
            notional = _f(fill.get("notional"))
            if notional <= 0 and qty > 0 and price > 0:
                notional = qty * price * cv

            gross_pnl = _f(rpnl_raw)
            np_total_comm = _f(np.get("total_commission_paid")) if np.get("total_commission_paid") is not None else None
            total_comm = np_total_comm if (np_total_comm is not None and np_total_comm > 0) else cycle_comm
            net_pnl = gross_pnl - total_comm

            completed.append({
                "qty": int(qty) if qty % 1 == 0 else round(qty, 4),
                "amount": round(notional, 2),
                "pnl": round(net_pnl, 4),
            })

            if np_size is not None and abs(np_size) < 1e-12:
                accum_comm_by_sym[sym] = 0.0
            else:
                accum_comm_by_sym[sym] = 0.0
        else:
            accum_comm_by_sym[sym] = cycle_comm

    return completed[-limit:][::-1]


def build_tv_summary() -> dict[str, Any]:
    """Assemble live TV display payload in parallel for rapid 1-2s refreshes."""
    t0 = time.perf_counter()
    now_utc_dt = datetime.now(timezone.utc)
    now_ist_dt = now_utc_dt.astimezone(IST_TZ)

    with ThreadPoolExecutor(max_workers=8) as pool:
        fut_bal = pool.submit(delta_service.get_wallet_balances, None, True)
        fut_pos = pool.submit(delta_service.list_margined_positions, True)
        fut_ord = pool.submit(delta_service.list_active_orders)
        fut_txs = pool.submit(delta_service.list_wallet_transactions, 100, 3, False)
        fut_fills = pool.submit(delta_service.list_fills, 100, 3, False)
        fut_btc = pool.submit(_fetch_ticker_snapshot, "BTCUSD")
        fut_eth = pool.submit(_fetch_ticker_snapshot, "ETHUSD")
        fut_sql = pool.submit(_fetch_sql_indicators)

        balances = fut_bal.result()
        positions_raw = fut_pos.result()
        active_orders = fut_ord.result()
        wallet_txs = fut_txs.result()
        fills = fut_fills.result()
        tickers = [fut_btc.result(), fut_eth.result()]
        sql_info = fut_sql.result()

    portfolio = delta_service.compute_wallet_portfolio_summary(balances)
    primary = delta_service.extract_primary_balance(balances)

    usd_wallet = next(
        (w for w in balances if str(w.get("asset_symbol") or "").upper() == "USD"),
        primary.get("raw_wallet") or {},
    )
    usd_inr_rate = _f(portfolio.get("usd_inr_rate"), 85.0)
    total_equity_usd = _f(primary.get("total_balance"), _f(usd_wallet.get("balance")))
    cash_in_hand_usd = _f(primary.get("available_balance"), _f(usd_wallet.get("available_balance")))
    total_equity_inr = _f(portfolio.get("total_balance_inr"), total_equity_usd * usd_inr_rate)
    cash_in_hand_inr = _f(portfolio.get("available_balance_inr"), cash_in_hand_usd * usd_inr_rate)

    position_margin = _f(usd_wallet.get("position_margin")) + _f(usd_wallet.get("cross_position_margin"))
    order_margin = _f(usd_wallet.get("order_margin")) + _f(usd_wallet.get("cross_order_margin"))
    commission_reserve = _f(usd_wallet.get("commission")) + _f(usd_wallet.get("cross_commission"))
    blocked_margin = _f(usd_wallet.get("blocked_margin"))
    margin_utilized_usd = max(blocked_margin, position_margin + order_margin + commission_reserve, max(0.0, total_equity_usd - cash_in_hand_usd))
    margin_utilized_inr = margin_utilized_usd * usd_inr_rate
    margin_util_pct = (margin_utilized_usd / total_equity_usd * 100.0) if total_equity_usd > 0 else 0.0

    # Open positions breakdown
    open_positions: list[dict[str, Any]] = []
    unrealized_pnl_usd = 0.0
    total_notional_usd = 0.0
    total_pos_margin_usd = 0.0
    for p in positions_raw:
        size_val = _f(p.get("size"))
        if size_val == 0:
            continue
        prod = p.get("product") if isinstance(p.get("product"), dict) else {}
        sym = str(p.get("product_symbol") or prod.get("symbol") or "").upper()
        cv = _f(prod.get("contract_value"), reports_page._default_contract_value(sym))
        entry_px = _f(p.get("entry_price"))
        mark_px = _f(p.get("mark_price"))
        margin = _f(p.get("margin"))
        upnl = _f(p.get("unrealized_pnl"))
        liq_px = _f(p.get("liquidation_price")) if p.get("liquidation_price") is not None else None
        notional = abs(size_val) * (mark_px if mark_px > 0 else entry_px) * cv
        roe_pct = (upnl / margin * 100.0) if margin > 0 else 0.0
        eff_lev = (notional / margin) if margin > 0 else 1.0
        liq_dist_pct = None
        if liq_px and mark_px > 0:
            liq_dist_pct = ((mark_px - liq_px) / mark_px * 100.0) if size_val > 0 else ((liq_px - mark_px) / mark_px * 100.0)

        unrealized_pnl_usd += upnl
        total_notional_usd += notional
        total_pos_margin_usd += margin
        open_positions.append({
            "symbol": sym,
            "side": "LONG" if size_val > 0 else "SHORT",
            "size": int(abs(size_val)) if abs(size_val) % 1 == 0 else round(abs(size_val), 4),
            "notional_usd": round(notional, 2),
            "entry_price": round(entry_px, 2),
            "mark_price": round(mark_px, 2),
            "unrealized_pnl_usd": round(upnl, 4),
            "unrealized_pnl_inr": round(upnl * usd_inr_rate, 2),
            "roe_pct": round(roe_pct, 2),
            "margin_usd": round(margin, 4),
            "effective_leverage": round(eff_lev, 1),
            "margin_mode": str(p.get("margin_mode") or "cross").upper(),
            "liquidation_price": round(liq_px, 2) if liq_px else None,
            "liq_distance_pct": round(liq_dist_pct, 2) if liq_dist_pct is not None else None,
        })

    # Realized PNL, Brokerage, Funding & Today PNL from wallet_transactions
    today_utc_prefix = now_utc_dt.strftime("%Y-%m-%d")
    realized_cashflow = 0.0
    brokerage_paid = 0.0
    funding_net = 0.0
    today_realized_net = 0.0
    for t in wallet_txs:
        tt = str(t.get("transaction_type") or "").lower()
        amt = _f(t.get("amount"))
        created_prefix = str(t.get("created_at") or "")[:10]
        if tt == "cashflow":
            realized_cashflow += amt
            if created_prefix == today_utc_prefix:
                today_realized_net += amt
        elif tt == "commission":
            brokerage_paid += abs(amt)
            if created_prefix == today_utc_prefix:
                today_realized_net += amt
        elif tt == "funding":
            funding_net += amt
            if created_prefix == today_utc_prefix:
                today_realized_net += amt

    realized_net_usd = realized_cashflow - brokerage_paid + funding_net
    total_net_pnl_usd = realized_net_usd + unrealized_pnl_usd
    today_total_pnl_usd = today_realized_net + unrealized_pnl_usd
    unrealized_roe_pct = (unrealized_pnl_usd / total_pos_margin_usd * 100.0) if total_pos_margin_usd > 0 else 0.0
    account_leverage = (total_notional_usd / total_equity_usd) if total_equity_usd > 0 else 0.0

    # Fills stats (today & overall cached window)
    today_fills = 0
    buy_fills = 0
    sell_fills = 0
    for f in fills:
        side = str(f.get("side") or "").lower()
        if side == "buy":
            buy_fills += 1
        elif side == "sell":
            sell_fills += 1
        if str(f.get("created_at") or "")[:10] == today_utc_prefix:
            today_fills += 1

    # Resting active orders summary
    active_orders_list = [
        {
            "id": o.get("id"),
            "symbol": o.get("product_symbol") or "",
            "side": str(o.get("side") or "").upper(),
            "size": o.get("unfilled_size") or o.get("size"),
            "limit_price": o.get("limit_price"),
            "order_type": o.get("order_type"),
        }
        for o in (active_orders or [])[:6]
    ]

    client_info = delta_service.get_client_info()
    return {
        "status": "success",
        "is_testnet": bool(client_info.get("is_testnet", False)),
        "base_url": client_info.get("base_url", ""),
        "leverage_config": delta_service.get_configured_leverage(),
        "server_time_ist": now_ist_dt.strftime("%H:%M:%S"),
        "server_date_ist": now_ist_dt.strftime("%d %b %Y"),
        "server_time_utc": now_utc_dt.strftime("%H:%M:%S"),
        "query_ms": round((time.perf_counter() - t0) * 1000.0, 1),
        "pnl": {
            "unrealized_usd": round(unrealized_pnl_usd, 4),
            "unrealized_inr": round(unrealized_pnl_usd * usd_inr_rate, 2),
            "unrealized_roe_pct": round(unrealized_roe_pct, 2),
            "realized_cashflow_usd": round(realized_cashflow, 4),
            "realized_net_usd": round(realized_net_usd, 4),
            "realized_net_inr": round(realized_net_usd * usd_inr_rate, 2),
            "total_net_usd": round(total_net_pnl_usd, 4),
            "total_net_inr": round(total_net_pnl_usd * usd_inr_rate, 2),
            "today_pnl_usd": round(today_total_pnl_usd, 4),
            "today_pnl_inr": round(today_total_pnl_usd * usd_inr_rate, 2),
            "brokerage_paid_usd": round(brokerage_paid, 4),
            "funding_net_usd": round(funding_net, 4),
        },
        "cash": {
            "total_equity_usd": round(total_equity_usd, 4),
            "total_equity_inr": round(total_equity_inr, 2),
            "cash_in_hand_usd": round(cash_in_hand_usd, 4),
            "cash_in_hand_inr": round(cash_in_hand_inr, 2),
            "usd_wallet_balance": round(_f(usd_wallet.get("balance")), 4),
            "usd_inr_rate": round(usd_inr_rate, 2),
        },
        "margin": {
            "utilized_usd": round(margin_utilized_usd, 4),
            "utilized_inr": round(margin_utilized_inr, 2),
            "utilization_pct": round(margin_util_pct, 1),
            "free_pct": round(max(0.0, 100.0 - margin_util_pct), 1),
            "position_margin_usd": round(position_margin, 4),
            "order_margin_usd": round(order_margin, 4),
            "commission_reserve_usd": round(commission_reserve, 4),
            "total_notional_usd": round(total_notional_usd, 2),
            "account_leverage": round(account_leverage, 2),
        },
        "open_positions": open_positions,
        "last_trades": _extract_last_completed_trades(fills, limit=4),
        "active_orders": active_orders_list,
        "active_orders_count": len(active_orders or []),
        "tickers": tickers,
        "activity": {
            "total_fills": len(fills),
            "today_fills": today_fills,
            "buy_fills": buy_fills,
            "sell_fills": sell_fills,
        },
        "sql": sql_info,
    }


def _get_windows_service_statuses() -> dict[str, str]:
    """Return cached {service_name_lower: status_label} using sc.exe query."""
    global _svc_status_cache
    now_m = time.monotonic()
    with _svc_status_lock:
        ts, cached = _svc_status_cache
        if cached and (now_m - ts) < _SVC_STATUS_TTL_SEC:
            return dict(cached)

    statuses: dict[str, str] = {}
    state_map = {
        "RUNNING": "Running",
        "STOPPED": "Stopped",
        "START_PENDING": "StartPending",
        "STOP_PENDING": "StopPending",
        "PAUSED": "Paused",
        "CONTINUE_PENDING": "ContinuePending",
        "PAUSE_PENDING": "PausePending",
    }
    try:
        res = subprocess.run(
            ["sc", "query", "type=", "service", "state=", "all"],
            capture_output=True,
            text=True,
            timeout=3,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        cur_name: str | None = None
        for raw_line in (res.stdout or "").splitlines():
            line = raw_line.strip()
            if line.startswith("SERVICE_NAME:"):
                cur_name = line.split(":", 1)[1].strip().lower()
            elif line.startswith("STATE") and cur_name:
                parts = line.split()
                raw_state = parts[-1].upper() if parts else ""
                if raw_state:
                    statuses[cur_name] = state_map.get(raw_state, raw_state.title())
                cur_name = None
    except Exception:
        with _svc_status_lock:
            if _svc_status_cache[1]:
                return dict(_svc_status_cache[1])
        return {}

    with _svc_status_lock:
        _svc_status_cache = (time.monotonic(), dict(statuses))
    return statuses


def _classify_log_line(text: str, stream: str) -> str:
    """Classify a log line as 'error', 'warn', or 'info' for red/amber/default styling."""
    if stream == "err":
        return "error" if text.strip() else "info"
    if _ERROR_LINE_RE.search(text) and not _BENIGN_ERROR_RE.search(text):
        return "error"
    if _WARN_LINE_RE.search(text):
        return "warn"
    return "info"


def _read_tail_lines(
    file_path: str | None,
    max_lines: int = 200,
    max_bytes: int = 262144,
) -> tuple[list[str], int, bool]:
    """Read up to the last `max_lines` from a log file within `max_bytes` from EOF."""
    if not file_path or not os.path.isfile(file_path):
        return [], 0, False
    try:
        size = os.path.getsize(file_path)
        if size <= 0:
            return [], 0, False
        truncated = size > max_bytes
        with open(file_path, "rb") as fh:
            if truncated:
                fh.seek(max(0, size - max_bytes))
            chunk = fh.read()
        text = chunk.decode("utf-8", errors="replace")
        lines = text.splitlines()
        if truncated and len(lines) > 1:
            lines = lines[1:]
        return lines[-max_lines:], size, truncated
    except OSError:
        return [], 0, False


def _format_mtime_ist(file_path: str | None) -> str | None:
    if not file_path or not os.path.isfile(file_path):
        return None
    try:
        dt = datetime.fromtimestamp(os.path.getmtime(file_path), tz=IST_TZ)
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    except OSError:
        return None


def _discover_log_processes() -> dict[str, dict[str, Any]]:
    """Discover active process out/err logs in LOGS_DIR, skipping NSSM rotated archives."""
    grouped: dict[str, dict[str, Any]] = {}
    if not os.path.isdir(LOGS_DIR):
        return grouped

    try:
        entries = sorted(os.listdir(LOGS_DIR), key=lambda s: s.lower())
    except OSError:
        return grouped

    for fname in entries:
        if not fname.lower().endswith(".log"):
            continue
        if _ROTATED_LOG_RE.search(fname):
            continue
        fpath = os.path.join(LOGS_DIR, fname)
        if not os.path.isfile(fpath):
            continue

        lower = fname.lower()
        if lower.endswith(".out.log"):
            proc = fname[:-8]
            entry = grouped.setdefault(proc, {"name": proc, "out_path": None, "err_path": None})
            entry["out_path"] = fpath
        elif lower.endswith(".err.log"):
            proc = fname[:-8]
            entry = grouped.setdefault(proc, {"name": proc, "out_path": None, "err_path": None})
            entry["err_path"] = fpath
        else:
            proc = fname[:-4]
            entry = grouped.setdefault(proc, {"name": proc, "out_path": None, "err_path": None})
            if not entry["out_path"]:
                entry["out_path"] = fpath

    return dict(sorted(grouped.items(), key=lambda kv: kv[0].lower()))


def build_log_processes_summary() -> dict[str, Any]:
    """Summarize all discovered log processes, Windows service status, and recent errors."""
    now_ist = datetime.now(IST_TZ)
    procs_map = _discover_log_processes()
    svc_statuses = _get_windows_service_statuses()

    items: list[dict[str, Any]] = []
    processes_with_errors = 0
    total_recent_errors = 0

    for proc_name, paths in procs_map.items():
        out_path = paths.get("out_path")
        err_path = paths.get("err_path")
        out_lines, out_size, _ = _read_tail_lines(out_path, max_lines=100)
        err_lines, err_size, _ = _read_tail_lines(err_path, max_lines=100)

        out_err_count = sum(1 for ln in out_lines if _classify_log_line(ln, "out") == "error")
        err_line_count = sum(1 for ln in err_lines if _classify_log_line(ln, "err") == "error")
        recent_err_count = out_err_count + err_line_count
        has_errors = (err_size > 0) or (recent_err_count > 0)
        if has_errors:
            processes_with_errors += 1
        total_recent_errors += recent_err_count

        out_mtime = _format_mtime_ist(out_path)
        err_mtime = _format_mtime_ist(err_path)
        last_updated = max((t for t in (out_mtime, err_mtime) if t), default=None)

        items.append({
            "name": proc_name,
            "service_status": svc_statuses.get(proc_name.lower(), "Unknown"),
            "out_file": os.path.basename(out_path) if out_path else None,
            "out_size": out_size,
            "out_mtime_ist": out_mtime,
            "err_file": os.path.basename(err_path) if err_path else None,
            "err_size": err_size,
            "err_mtime_ist": err_mtime,
            "err_file_lines": err_line_count,
            "out_error_lines": out_err_count,
            "recent_error_count": recent_err_count,
            "has_errors": has_errors,
            "last_updated_ist": last_updated,
        })

    return {
        "server_time_ist": now_ist.strftime("%H:%M:%S"),
        "logs_dir": LOGS_DIR,
        "total_processes": len(items),
        "processes_with_errors": processes_with_errors,
        "total_recent_errors": total_recent_errors,
        "processes": items,
    }


def read_process_logs(
    process_name: str,
    stream: str = "both",
    lines: int = 200,
    errors_only: bool = False,
    query: str = "",
) -> dict[str, Any]:
    """Read tail lines for a discovered process's .out.log and/or .err.log with error classification."""
    procs_map = _discover_log_processes()
    proc_key = str(process_name or "").strip()
    if proc_key not in procs_map:
        matched = next((k for k in procs_map if k.lower() == proc_key.lower()), None)
        if matched is None:
            raise KeyError(f"Unknown log process: {proc_key}")
        proc_key = matched

    stream_clean = str(stream or "both").strip().lower()
    if stream_clean not in ("both", "out", "err"):
        stream_clean = "both"

    max_lines = max(10, min(1500, int(lines)))
    q_lower = str(query or "").strip().lower()
    paths = procs_map[proc_key]
    svc_statuses = _get_windows_service_statuses()

    out_path = paths.get("out_path")
    err_path = paths.get("err_path")

    out_entries: list[dict[str, str]] = []
    out_size = 0
    out_truncated = False
    out_error_count = 0
    if stream_clean in ("both", "out") and out_path:
        raw_out, out_size, out_truncated = _read_tail_lines(out_path, max_lines=max_lines)
        for text in raw_out:
            lvl = _classify_log_line(text, "out")
            if lvl == "error":
                out_error_count += 1
            if errors_only and lvl != "error":
                continue
            if q_lower and q_lower not in text.lower():
                continue
            out_entries.append({"text": text, "level": lvl, "stream": "out"})
    elif out_path and os.path.isfile(out_path):
        try:
            out_size = os.path.getsize(out_path)
        except OSError:
            out_size = 0

    err_entries: list[dict[str, str]] = []
    err_size = 0
    err_truncated = False
    err_line_count = 0
    if stream_clean in ("both", "err") and err_path:
        raw_err, err_size, err_truncated = _read_tail_lines(err_path, max_lines=max_lines)
        for text in raw_err:
            lvl = _classify_log_line(text, "err")
            if lvl == "error":
                err_line_count += 1
            if errors_only and lvl != "error":
                continue
            if q_lower and q_lower not in text.lower():
                continue
            err_entries.append({"text": text, "level": lvl, "stream": "err"})
    elif err_path and os.path.isfile(err_path):
        try:
            err_size = os.path.getsize(err_path)
        except OSError:
            err_size = 0

    return {
        "process": proc_key,
        "service_status": svc_statuses.get(proc_key.lower(), "Unknown"),
        "server_time_ist": datetime.now(IST_TZ).strftime("%H:%M:%S"),
        "stream": stream_clean,
        "lines_requested": max_lines,
        "out_file": os.path.basename(out_path) if out_path else None,
        "out_size": out_size,
        "out_mtime_ist": _format_mtime_ist(out_path),
        "out_truncated": out_truncated,
        "out_error_count": out_error_count,
        "out_lines": out_entries,
        "err_file": os.path.basename(err_path) if err_path else None,
        "err_size": err_size,
        "err_mtime_ist": _format_mtime_ist(err_path),
        "err_truncated": err_truncated,
        "err_line_count": err_line_count,
        "err_lines": err_entries,
    }


TV_HTML_PAGE = r"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Delta Exchange India — TV Live Command Display</title>
  <style>
    :root {
      --bg: #060911;
      --panel: #0e1525;
      --panel-2: #141e33;
      --border: #233252;
      --text: #f1f5f9;
      --muted: #94a3b8;
      --green: #22c55e;
      --green-bg: rgba(34, 197, 94, 0.14);
      --red: #ef4444;
      --red-bg: rgba(239, 68, 68, 0.14);
      --amber: #f59e0b;
      --blue: #38bdf8;
    }
    * { box-sizing: border-box; }
    html, body {
      margin: 0;
      padding: 0;
      width: 100%;
      min-height: 100vh;
      background: radial-gradient(circle at top right, #0f1b33 0%, var(--bg) 60%);
      color: var(--text);
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      font-variant-numeric: tabular-nums;
      overflow-x: hidden;
    }
    .tv-shell {
      display: grid;
      grid-template-rows: auto auto 1fr;
      gap: clamp(12px, 1.3vw, 22px);
      padding: clamp(12px, 1.5vw, 26px);
      min-height: 100vh;
      max-width: 2400px;
      margin: 0 auto;
    }

    /* Header Bar */
    .tv-header {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 14px;
      padding: clamp(10px, 1.1vw, 18px) clamp(14px, 1.6vw, 24px);
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 14px;
    }
    .brand-group {
      display: flex;
      align-items: center;
      gap: 14px;
      flex-wrap: wrap;
    }
    .live-dot {
      width: 16px;
      height: 16px;
      border-radius: 50%;
      background: var(--green);
      box-shadow: 0 0 14px var(--green);
      transition: transform 0.15s ease, background 0.2s ease;
    }
    .live-dot.pulse { transform: scale(1.3); }
    .live-dot.err { background: var(--red); box-shadow: 0 0 14px var(--red); }
    .brand-title {
      font-size: clamp(20px, 2vw, 34px);
      font-weight: 800;
      letter-spacing: 0.4px;
    }
    .env-pill {
      font-size: clamp(13px, 1vw, 18px);
      font-weight: 800;
      padding: 5px 14px;
      border-radius: 999px;
      letter-spacing: 0.6px;
      background: rgba(239, 68, 68, 0.18);
      border: 1px solid rgba(239, 68, 68, 0.55);
      color: #fca5a5;
    }
    .env-pill.testnet {
      background: rgba(245, 158, 11, 0.18);
      border-color: rgba(245, 158, 11, 0.55);
      color: #fde68a;
    }
    .header-right {
      display: flex;
      align-items: center;
      gap: 16px;
      flex-wrap: wrap;
    }
    .clock-box {
      text-align: right;
      line-height: 1.15;
    }
    .clock-ist {
      font-size: clamp(22px, 2vw, 34px);
      font-weight: 800;
      color: #e2e8f0;
    }
    .clock-sub {
      font-size: clamp(12px, 0.9vw, 16px);
      color: var(--muted);
    }
    .tv-controls {
      display: flex;
      align-items: center;
      gap: 8px;
    }
    select, button {
      background: var(--panel-2);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 9px;
      padding: 8px 14px;
      font-size: clamp(13px, 0.95vw, 17px);
      font-weight: 700;
      cursor: pointer;
    }
    button:hover { border-color: var(--blue); }
    button.active {
      background: rgba(34, 197, 94, 0.18);
      border-color: var(--green);
      color: #86efac;
    }
    button:disabled {
      opacity: 0.55;
      cursor: wait;
    }
    .tv-trade-hud {
      display: flex;
      align-items: center;
      gap: 10px;
      flex-wrap: wrap;
      padding: 6px 12px;
      border-radius: 10px;
      background: rgba(11, 15, 23, 0.88);
      border: 1px solid rgba(59, 130, 246, 0.4);
      box-shadow: 0 4px 14px rgba(0, 0, 0, 0.35);
    }
    .tv-trade-hud select#tv-trade-leverage {
      color: #fbbf24;
      font-weight: 800;
    }
    .btn-buy {
      background: rgba(34, 197, 94, 0.2);
      border-color: var(--green);
      color: #86efac;
      font-weight: 800;
    }
    .btn-buy:hover:not(:disabled) { background: rgba(34, 197, 94, 0.34); }
    .btn-sell {
      background: rgba(239, 68, 68, 0.2);
      border-color: var(--red);
      color: #fca5a5;
      font-weight: 800;
    }
    .btn-sell:hover:not(:disabled) { background: rgba(239, 68, 68, 0.34); }
    .tv-trade-msg {
      font-size: clamp(12px, 0.9vw, 15px);
      font-weight: 700;
      color: var(--muted);
      max-width: 340px;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .tv-trade-msg.ok { color: #86efac; }
    .tv-trade-msg.err { color: #fca5a5; }

    /* Hero Metrics Grid (Top 4 Big Cards) */
    .hero-grid {
      display: grid;
      grid-template-columns: repeat(4, minmax(240px, 1fr));
      gap: clamp(12px, 1.3vw, 22px);
    }
    .hero-card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 16px;
      padding: clamp(14px, 1.5vw, 26px);
      display: flex;
      flex-direction: column;
      justify-content: space-between;
      gap: 10px;
      position: relative;
      overflow: hidden;
    }
    .hero-card.pos { border-color: rgba(34, 197, 94, 0.45); background: linear-gradient(180deg, rgba(34,197,94,0.09) 0%, var(--panel) 55%); }
    .hero-card.neg { border-color: rgba(239, 68, 68, 0.45); background: linear-gradient(180deg, rgba(239,68,68,0.09) 0%, var(--panel) 55%); }
    .hero-label {
      font-size: clamp(13px, 1.05vw, 20px);
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.9px;
      color: var(--muted);
      display: flex;
      justify-content: space-between;
      align-items: center;
    }
    .hero-value {
      font-size: clamp(32px, 3.1vw, 58px);
      font-weight: 900;
      line-height: 1.05;
      letter-spacing: -0.5px;
    }
    .hero-sub {
      font-size: clamp(15px, 1.25vw, 24px);
      font-weight: 700;
      color: #cbd5e1;
      display: flex;
      justify-content: space-between;
      gap: 10px;
      flex-wrap: wrap;
    }
    .hero-meta {
      font-size: clamp(13px, 0.95vw, 17px);
      color: var(--muted);
      display: flex;
      justify-content: space-between;
      gap: 8px;
      border-top: 1px solid rgba(35, 50, 82, 0.75);
      padding-top: 8px;
      flex-wrap: wrap;
    }
    .pos-txt { color: var(--green) !important; }
    .neg-txt { color: var(--red) !important; }
    .amber-txt { color: var(--amber) !important; }
    .blue-txt { color: var(--blue) !important; }

    /* Utilization bar */
    .bar-track {
      width: 100%;
      height: 12px;
      background: #080d18;
      border: 1px solid var(--border);
      border-radius: 999px;
      overflow: hidden;
    }
    .bar-fill {
      height: 100%;
      width: 0%;
      background: linear-gradient(90deg, var(--green), var(--amber));
      transition: width 0.35s ease;
    }

    /* Main Split Body */
    .main-grid {
      display: grid;
      grid-template-columns: 1.45fr 1fr;
      gap: clamp(12px, 1.3vw, 22px);
      align-items: stretch;
    }
    .section-card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 16px;
      padding: clamp(14px, 1.4vw, 24px);
      display: flex;
      flex-direction: column;
      gap: 14px;
    }
    .section-head {
      display: flex;
      justify-content: space-between;
      align-items: center;
      border-bottom: 1px solid var(--border);
      padding-bottom: 10px;
    }
    .section-title {
      font-size: clamp(17px, 1.35vw, 26px);
      font-weight: 800;
      letter-spacing: 0.5px;
      text-transform: uppercase;
    }
    .section-badge {
      font-size: clamp(13px, 1vw, 18px);
      font-weight: 800;
      padding: 4px 12px;
      border-radius: 999px;
      background: var(--panel-2);
      border: 1px solid var(--border);
      color: var(--blue);
    }

    /* Open Positions Big Cards / Table */
    .positions-list {
      display: flex;
      flex-direction: column;
      gap: 14px;
      flex: 1;
    }
    .pos-card {
      background: var(--panel-2);
      border: 1px solid var(--border);
      border-radius: 14px;
      padding: clamp(14px, 1.3vw, 22px);
      display: flex;
      flex-direction: column;
      gap: 12px;
    }
    .pos-card.long { border-left: 6px solid var(--green); }
    .pos-card.short { border-left: 6px solid var(--red); }
    .pos-top {
      display: flex;
      justify-content: space-between;
      align-items: center;
      flex-wrap: wrap;
      gap: 10px;
    }
    .pos-sym-wrap {
      display: flex;
      align-items: center;
      gap: 12px;
    }
    .pos-sym {
      font-size: clamp(24px, 2vw, 36px);
      font-weight: 900;
    }
    .side-tag {
      font-size: clamp(14px, 1.1vw, 20px);
      font-weight: 900;
      padding: 4px 14px;
      border-radius: 8px;
      letter-spacing: 0.6px;
    }
    .side-tag.long { background: var(--green-bg); color: #86efac; border: 1px solid var(--green); }
    .side-tag.short { background: var(--red-bg); color: #fca5a5; border: 1px solid var(--red); }
    .pos-pnl-big {
      font-size: clamp(26px, 2.2vw, 40px);
      font-weight: 900;
      text-align: right;
    }
    .pos-metrics {
      display: grid;
      grid-template-columns: repeat(4, minmax(110px, 1fr));
      gap: 12px;
      border-top: 1px solid rgba(35, 50, 82, 0.8);
      padding-top: 12px;
    }
    .pm-item span {
      display: block;
      font-size: clamp(12px, 0.85vw, 15px);
      color: var(--muted);
      text-transform: uppercase;
      font-weight: 700;
    }
    .pm-item strong {
      display: block;
      margin-top: 3px;
      font-size: clamp(18px, 1.4vw, 26px);
      font-weight: 800;
    }
    .empty-state {
      flex: 1;
      display: flex;
      flex-direction: column;
      align-items: center;
      justify-content: center;
      min-height: 180px;
      background: var(--panel-2);
      border: 1px dashed var(--border);
      border-radius: 14px;
      color: var(--muted);
      text-align: center;
      padding: 20px;
      gap: 8px;
    }
    .empty-state strong {
      font-size: clamp(22px, 1.9vw, 34px);
      color: #cbd5e1;
    }
    .empty-state span {
      font-size: clamp(14px, 1.05vw, 19px);
    }

    /* Right Column: Critical Indicators */
    .indicators-stack {
      display: flex;
      flex-direction: column;
      gap: clamp(12px, 1.2vw, 20px);
    }
    .ticker-grid {
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 12px;
    }
    .ticker-box {
      background: var(--panel-2);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: clamp(12px, 1.1vw, 18px);
      display: flex;
      flex-direction: column;
      gap: 6px;
    }
    .ticker-head {
      display: flex;
      justify-content: space-between;
      align-items: center;
      font-size: clamp(15px, 1.15vw, 22px);
      font-weight: 800;
    }
    .ticker-price {
      font-size: clamp(24px, 2.1vw, 38px);
      font-weight: 900;
      color: #f8fafc;
    }
    .ticker-sub {
      font-size: clamp(12px, 0.9vw, 16px);
      color: var(--muted);
      display: flex;
      justify-content: space-between;
      gap: 6px;
      flex-wrap: wrap;
    }
    .ind-grid {
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 12px;
    }
    .ind-tile {
      background: var(--panel-2);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: clamp(10px, 1vw, 16px);
    }
    .ind-tile span {
      display: block;
      font-size: clamp(12px, 0.85vw, 15px);
      color: var(--muted);
      font-weight: 700;
      text-transform: uppercase;
    }
    .ind-tile strong {
      display: block;
      margin-top: 4px;
      font-size: clamp(19px, 1.5vw, 28px);
      font-weight: 900;
    }
    .ind-tile small {
      display: block;
      margin-top: 3px;
      font-size: clamp(12px, 0.85vw, 15px);
      color: var(--muted);
    }
    .orders-strip {
      background: var(--panel-2);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 12px 14px;
      font-size: clamp(13px, 1vw, 18px);
      display: flex;
      flex-direction: column;
      gap: 6px;
    }
    .order-line {
      display: flex;
      justify-content: space-between;
      gap: 10px;
      padding-top: 4px;
      border-top: 1px solid rgba(35, 50, 82, 0.55);
    }
    .last-trades-box {
      background: var(--panel-2);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 12px 14px;
      display: flex;
      flex-direction: column;
      gap: 8px;
    }
    .last-trades-head {
      display: flex;
      justify-content: space-between;
      align-items: center;
      color: var(--muted);
      font-size: clamp(13px, 0.95vw, 17px);
      font-weight: 800;
      text-transform: uppercase;
      letter-spacing: 0.4px;
    }
    .last-trades-table {
      width: 100%;
      border-collapse: collapse;
      font-variant-numeric: tabular-nums;
    }
    .last-trades-table th {
      text-align: left;
      padding: 6px 8px;
      font-size: clamp(12px, 0.9vw, 16px);
      color: var(--muted);
      font-weight: 700;
      text-transform: uppercase;
      border-bottom: 1px solid var(--border);
    }
    .last-trades-table th.num,
    .last-trades-table td.num {
      text-align: right;
    }
    .last-trades-table td {
      padding: 9px 8px;
      font-size: clamp(18px, 1.35vw, 26px);
      font-weight: 900;
      border-bottom: 1px solid rgba(35, 50, 82, 0.55);
    }
    .last-trades-table tbody tr:last-child td {
      border-bottom: 0;
    }

    @media (max-width: 1200px) {
      .hero-grid { grid-template-columns: repeat(2, 1fr); }
      .main-grid { grid-template-columns: 1fr; }
    }
    @media (max-width: 680px) {
      .hero-grid { grid-template-columns: 1fr; }
      .pos-metrics { grid-template-columns: repeat(2, 1fr); }
      .ticker-grid, .ind-grid { grid-template-columns: 1fr; }
    }

    /* Navigation Tabs */
    .tab-bar {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 8px;
      padding: 8px 12px;
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 14px;
    }
    .tab-btn {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      padding: 8px 14px;
      border-radius: 10px;
      background: var(--panel-2);
      color: var(--muted);
      border: 1px solid var(--border);
      font-size: clamp(12px, 0.92vw, 15px);
      font-weight: 800;
      cursor: pointer;
      transition: all 0.15s ease;
    }
    .tab-btn:hover {
      color: var(--text);
      border-color: var(--blue);
    }
    .tab-btn.active {
      background: rgba(56, 189, 248, 0.16);
      border-color: var(--blue);
      color: #f8fafc;
      box-shadow: 0 0 0 1px rgba(56, 189, 248, 0.25);
    }
    .tab-badge {
      font-size: 11px;
      font-weight: 800;
      padding: 2px 7px;
      border-radius: 999px;
      border: 1px solid transparent;
    }
    .tab-badge.ok {
      background: var(--green-bg);
      color: #86efac;
      border-color: rgba(34, 197, 94, 0.4);
    }
    .tab-badge.err {
      background: rgba(239, 68, 68, 0.25);
      color: #fecaca;
      border-color: rgba(239, 68, 68, 0.65);
      box-shadow: 0 0 10px rgba(239, 68, 68, 0.25);
    }
    .tab-panel {
      display: none;
    }
    .tab-panel.active {
      display: flex;
      flex-direction: column;
      gap: clamp(12px, 1.3vw, 22px);
      min-height: 0;
    }

    /* Embedded Existing Pages */
    .embed-shell {
      display: flex;
      flex-direction: column;
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 16px;
      overflow: hidden;
      height: calc(100vh - 185px);
      min-height: 540px;
    }
    .embed-toolbar {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      flex-wrap: wrap;
      padding: 10px 16px;
      background: var(--panel-2);
      border-bottom: 1px solid var(--border);
    }
    .embed-title {
      font-size: 14px;
      font-weight: 800;
      color: var(--text);
    }
    .embed-sub {
      font-size: 12px;
      color: var(--muted);
      margin-left: 8px;
    }
    .embed-actions {
      display: flex;
      align-items: center;
      gap: 8px;
    }
    .embed-link {
      display: inline-flex;
      align-items: center;
      padding: 7px 12px;
      border-radius: 9px;
      background: var(--panel);
      color: var(--blue);
      border: 1px solid var(--border);
      font-size: 13px;
      font-weight: 700;
      text-decoration: none;
    }
    .embed-link:hover { border-color: var(--blue); }
    iframe.embed-frame {
      flex: 1;
      width: 100%;
      border: 0;
      background: #060911;
    }

    /* Process Logs & Error Monitor */
    .logs-layout {
      display: grid;
      grid-template-columns: 300px 1fr;
      gap: 14px;
      height: calc(100vh - 185px);
      min-height: 540px;
    }
    .proc-sidebar {
      display: flex;
      flex-direction: column;
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 16px;
      overflow: hidden;
      min-height: 0;
    }
    .proc-sidebar-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      padding: 12px 14px;
      background: var(--panel-2);
      border-bottom: 1px solid var(--border);
      font-size: 13px;
      font-weight: 800;
      text-transform: uppercase;
      letter-spacing: 0.6px;
      color: var(--muted);
    }
    .proc-list {
      flex: 1;
      overflow-y: auto;
      padding: 10px;
      display: flex;
      flex-direction: column;
      gap: 8px;
    }
    .proc-item {
      background: var(--panel-2);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 10px 12px;
      cursor: pointer;
      display: flex;
      flex-direction: column;
      gap: 5px;
      text-align: left;
      width: 100%;
    }
    .proc-item:hover { border-color: var(--blue); }
    .proc-item.active {
      border-color: var(--blue);
      background: rgba(56, 189, 248, 0.14);
    }
    .proc-item.has-err {
      border-left: 4px solid var(--red);
    }
    .proc-top {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      width: 100%;
    }
    .proc-name-wrap {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      min-width: 0;
    }
    .proc-dot {
      width: 10px;
      height: 10px;
      border-radius: 50%;
      flex-shrink: 0;
      background: var(--muted);
    }
    .proc-dot.running { background: var(--green); box-shadow: 0 0 8px var(--green); }
    .proc-dot.stopped { background: var(--red); }
    .proc-name {
      font-size: 14px;
      font-weight: 800;
      color: var(--text);
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }
    .proc-err-pill {
      font-size: 11px;
      font-weight: 800;
      padding: 2px 7px;
      border-radius: 999px;
      background: rgba(239, 68, 68, 0.24);
      border: 1px solid rgba(239, 68, 68, 0.6);
      color: #fecaca;
      flex-shrink: 0;
    }
    .proc-ok-pill {
      font-size: 11px;
      font-weight: 700;
      padding: 2px 7px;
      border-radius: 999px;
      background: rgba(34, 197, 94, 0.12);
      border: 1px solid rgba(34, 197, 94, 0.35);
      color: #86efac;
      flex-shrink: 0;
    }
    .proc-meta {
      display: flex;
      justify-content: space-between;
      gap: 8px;
      font-size: 11px;
      color: var(--muted);
      width: 100%;
    }
    .log-viewer-card {
      display: flex;
      flex-direction: column;
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 16px;
      overflow: hidden;
      min-height: 0;
    }
    .log-toolbar {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      padding: 10px 14px;
      background: var(--panel-2);
      border-bottom: 1px solid var(--border);
    }
    .log-toolbar-group {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 8px;
    }
    .log-toolbar input[type="text"] {
      background: var(--bg);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 6px 10px;
      font-size: 13px;
      min-width: 180px;
    }
    .log-check {
      display: inline-flex;
      align-items: center;
      gap: 5px;
      font-size: 12px;
      font-weight: 700;
      color: var(--text);
      cursor: pointer;
    }
    .log-panes {
      flex: 1;
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 10px;
      padding: 10px;
      min-height: 0;
      overflow: hidden;
    }
    .log-panes.single {
      grid-template-columns: 1fr;
    }
    .log-pane {
      display: flex;
      flex-direction: column;
      background: #070b13;
      border: 1px solid var(--border);
      border-radius: 12px;
      overflow: hidden;
      min-height: 0;
    }
    .log-pane.hidden {
      display: none;
    }
    .log-pane-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      padding: 8px 12px;
      background: #0d1424;
      border-bottom: 1px solid var(--border);
      font-size: 12px;
      font-weight: 800;
      color: var(--muted);
    }
    .log-pane-head.err-head {
      background: rgba(239, 68, 68, 0.14);
      border-bottom-color: rgba(239, 68, 68, 0.45);
      color: #fecaca;
    }
    .log-pre {
      flex: 1;
      overflow: auto;
      padding: 8px 0;
      font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
      font-size: 12.5px;
      line-height: 1.48;
      white-space: pre-wrap;
      word-break: break-word;
    }
    .log-line {
      padding: 2px 12px;
      border-left: 3px solid transparent;
    }
    .log-line.info {
      color: #cbd5e1;
    }
    .log-line.warn {
      color: #fde68a;
      background: rgba(245, 158, 11, 0.12);
      border-left-color: #f59e0b;
    }
    .log-line.error {
      color: #fecaca;
      background: rgba(239, 68, 68, 0.24);
      border-left-color: #ef4444;
      font-weight: 700;
    }
    .log-empty {
      padding: 18px 14px;
      color: var(--muted);
      font-size: 13px;
    }
    @media (max-width: 1100px) {
      .logs-layout {
        grid-template-columns: 1fr;
        height: auto;
      }
      .proc-list { max-height: 220px; }
      .log-panes { grid-template-columns: 1fr; min-height: 460px; }
    }
  </style>
</head>
<body>
  <div class="tv-shell">
    <!-- TOP BAR -->
    <header class="tv-header">
      <div class="brand-group">
        <span id="tv-dot" class="live-dot"></span>
        <span class="brand-title">DELTA EXCHANGE INDIA — LIVE TV DESK</span>
        <span id="tv-env" class="env-pill">LIVE</span>
      </div>
      <div id="tv-trade-hud" class="tv-trade-hud">
        <select id="tv-trade-symbol" title="Select Symbol for BUY / SELL">
          <option value="BTCUSD" selected>BTCUSD</option>
          <option value="ETHUSD">ETHUSD</option>
        </select>
        <select id="tv-trade-leverage" title="Configurable Leverage (applied to BUY sizing &amp; orders)">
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
        <button id="tv-buy-btn" class="btn-buy" type="button" title="Place BUY order (Balance × Leverage)">▲ BUY</button>
        <button id="tv-sell-btn" class="btn-sell" type="button" title="Close open LONG position (SELL)">▼ SELL</button>
        <span id="tv-trade-msg" class="tv-trade-msg">Sizing...</span>
      </div>
      <div class="header-right">
        <div class="clock-box">
          <div id="tv-clock-ist" class="clock-ist">--:--:-- IST</div>
          <div id="tv-sync-meta" class="clock-sub">Connecting...</div>
        </div>
        <div class="tv-controls">
          <select id="tv-interval" title="Auto-refresh interval">
            <option value="1000" selected>1s</option>
            <option value="2000">2s</option>
            <option value="5000">5s</option>
          </select>
          <button id="tv-pause-btn" class="active">LIVE: ON</button>
          <button id="tv-fs-btn" title="Toggle Fullscreen (F)">Fullscreen</button>
        </div>
      </div>
    </header>

    <nav class="tab-bar" id="main-tab-bar" aria-label="Dashboard Views">
      <button type="button" class="tab-btn active" data-tab="tv">TV Live Desk</button>
      <button type="button" class="tab-btn" data-tab="chart8050">Chart Dashboard (8050)</button>
      <button type="button" class="tab-btn" data-tab="chart8088">Chart Dashboard (8088)</button>
      <button type="button" class="tab-btn" data-tab="reports">Reports &amp; Stats</button>
      <button type="button" class="tab-btn" data-tab="orders">Order Details (8091)</button>
      <button type="button" class="tab-btn" data-tab="logs">
        Process Logs &amp; Errors
        <span id="tab-logs-badge" class="tab-badge ok">0 ERR</span>
      </button>
    </nav>

    <div id="tab-tv" class="tab-panel active">
    <!-- HERO KPI ROW -->
    <section class="hero-grid">
      <!-- 1. Current PNL Status -->
      <div id="card-unrealized" class="hero-card">
        <div class="hero-label">
          <span>Unrealized PNL (Open)</span>
          <span id="kpi-roe" class="amber-txt">0.00% ROE</span>
        </div>
        <div id="kpi-upnl-usd" class="hero-value">$0.0000</div>
        <div class="hero-sub">
          <span id="kpi-upnl-inr">₹0.00</span>
          <span id="kpi-today-pnl">Today: $0.00</span>
        </div>
        <div class="hero-meta">
          <span id="kpi-realized-net">Realized Net: $0.00</span>
          <span id="kpi-total-net">All-Time Net: $0.00</span>
        </div>
      </div>

      <!-- 2. Cash in Hand -->
      <div class="hero-card">
        <div class="hero-label">
          <span>Cash In Hand (Available)</span>
          <span id="kpi-free-pct" class="pos-txt">100% Free</span>
        </div>
        <div id="kpi-cash-usd" class="hero-value blue-txt">$0.0000</div>
        <div class="hero-sub">
          <span id="kpi-cash-inr">₹0.00</span>
          <span id="kpi-fx">FX: ₹85.00/$</span>
        </div>
        <div class="hero-meta">
          <span id="kpi-equity-usd">Total Equity: $0.00</span>
          <span id="kpi-equity-inr">₹0.00</span>
        </div>
      </div>

      <!-- 3. Cash & Margin Utilized -->
      <div class="hero-card">
        <div class="hero-label">
          <span>Margin &amp; Cash Utilized</span>
          <span id="kpi-util-pct" class="amber-txt">0.0%</span>
        </div>
        <div id="kpi-margin-usd" class="hero-value amber-txt">$0.0000</div>
        <div class="bar-track"><div id="kpi-util-bar" class="bar-fill"></div></div>
        <div class="hero-meta">
          <span id="kpi-pos-margin">Pos: $0.00</span>
          <span id="kpi-ord-margin">Ord: $0.00</span>
          <span id="kpi-comm-res">Fee Res: $0.00</span>
        </div>
      </div>

      <!-- 4. Exposure & Brokerage -->
      <div class="hero-card">
        <div class="hero-label">
          <span>Exposure &amp; Net Costs</span>
          <span id="kpi-acct-lev" class="blue-txt">0.00x Eff</span>
        </div>
        <div id="kpi-notional" class="hero-value">$0.00</div>
        <div class="hero-sub">
          <span id="kpi-open-count">0 Open Pos</span>
          <span id="kpi-ord-count">0 Active Ord</span>
        </div>
        <div class="hero-meta">
          <span id="kpi-brokerage">Brokerage: $0.00</span>
          <span id="kpi-funding">Funding: $0.00</span>
        </div>
      </div>
    </section>

    <!-- MAIN CONTENT -->
    <section class="main-grid">
      <!-- LEFT: OPEN POSITIONS -->
      <div class="section-card">
        <div class="section-head">
          <span class="section-title">Open Positions</span>
          <span id="pos-badge" class="section-badge">0 OPEN</span>
        </div>
        <div id="positions-container" class="positions-list">
          <div class="empty-state">
            <strong>Loading positions...</strong>
            <span>Fetching live Delta Exchange India positions</span>
          </div>
        </div>

        <div class="orders-strip">
          <div style="display:flex;justify-content:space-between;align-items:center;">
            <span style="color:var(--muted);font-weight:800;text-transform:uppercase;">Active Resting Orders</span>
            <span id="orders-count-label" style="color:var(--blue);font-weight:800;">0</span>
          </div>
          <div id="active-orders-box" style="color:var(--muted);">No active resting orders.</div>
        </div>

        <div class="last-trades-box">
          <div class="last-trades-head">
            <span>Last 4 Transactions (End-to-End)</span>
            <span id="last-trades-count" style="color:var(--blue);">0</span>
          </div>
          <table class="last-trades-table">
            <thead>
              <tr>
                <th>Quantity</th>
                <th class="num">Amount</th>
                <th class="num">Profit / Loss</th>
              </tr>
            </thead>
            <tbody id="last-trades-tbody">
              <tr><td colspan="3" style="color:var(--muted);font-size:15px;font-weight:600;">Loading transactions...</td></tr>
            </tbody>
          </table>
        </div>
      </div>

      <!-- RIGHT: CRITICAL INDICATORS -->
      <div class="section-card">
        <div class="section-head">
          <span class="section-title">Critical Market &amp; Desk Indicators</span>
          <span id="ind-latency" class="section-badge">-- ms</span>
        </div>

        <div class="indicators-stack">
          <div id="tickers-grid" class="ticker-grid">
            <div class="ticker-box"><div class="ticker-head"><span>BTCUSD</span></div><div class="ticker-price">--</div></div>
            <div class="ticker-box"><div class="ticker-head"><span>ETHUSD</span></div><div class="ticker-price">--</div></div>
          </div>

          <div class="ind-grid">
            <div class="ind-tile">
              <span>Latest SQL Signal</span>
              <strong id="ind-sig-main">--</strong>
              <small id="ind-sig-sub">Waiting for dbo.Orders...</small>
            </div>
            <div class="ind-tile">
              <span>Pending Reduce / Close</span>
              <strong id="ind-pending">0</strong>
              <small id="ind-sync-time">Pos Sync: --</small>
            </div>
            <div class="ind-tile">
              <span>Exchange Fills (Today / Total)</span>
              <strong id="ind-fills">0 / 0</strong>
              <small id="ind-fills-split">0 BUY / 0 SELL</small>
            </div>
            <div class="ind-tile">
              <span>Today SQL Order Ledger</span>
              <strong id="ind-sql-orders">0</strong>
              <small id="ind-sql-split">0 Placed / 0 Errors</small>
            </div>
          </div>
        </div>
      </div>
    </section>
    </div>

    <!-- TAB: CHART DASHBOARD 8050 -->
    <div id="tab-chart8050" class="tab-panel">
      <div class="embed-shell">
        <div class="embed-toolbar">
          <div>
            <span class="embed-title">Live Candlestick Chart &amp; Auto-Trade (Port 8050)</span>
            <span class="embed-sub">chart_dashboard.py</span>
          </div>
          <div class="embed-actions">
            <button type="button" class="embed-reload-btn" data-tab="chart8050">Reload</button>
            <a class="embed-link" data-port="8050" data-path="/" href="http://127.0.0.1:8050/" target="_blank" rel="noopener">Open in New Tab ↗</a>
          </div>
        </div>
        <iframe class="embed-frame" data-port="8050" data-path="/" title="Chart Dashboard 8050"></iframe>
      </div>
    </div>

    <!-- TAB: CHART DASHBOARD 8088 -->
    <div id="tab-chart8088" class="tab-panel">
      <div class="embed-shell">
        <div class="embed-toolbar">
          <div>
            <span class="embed-title">Live Candlestick Chart &amp; Auto-Trade (Port 8088)</span>
            <span class="embed-sub">chart_dashboard.py (8088)</span>
          </div>
          <div class="embed-actions">
            <button type="button" class="embed-reload-btn" data-tab="chart8088">Reload</button>
            <a class="embed-link" data-port="8088" data-path="/" href="http://127.0.0.1:8088/" target="_blank" rel="noopener">Open in New Tab ↗</a>
          </div>
        </div>
        <iframe class="embed-frame" data-port="8088" data-path="/" title="Chart Dashboard 8088"></iframe>
      </div>
    </div>

    <!-- TAB: REPORTS & STATS -->
    <div id="tab-reports" class="tab-panel">
      <div class="embed-shell">
        <div class="embed-toolbar">
          <div>
            <span class="embed-title">Orders, Cash &amp; Statistical Reports</span>
            <span class="embed-sub">/reports (Port 8050)</span>
          </div>
          <div class="embed-actions">
            <button type="button" class="embed-reload-btn" data-tab="reports">Reload</button>
            <a class="embed-link" data-port="8050" data-path="/reports" href="http://127.0.0.1:8050/reports" target="_blank" rel="noopener">Open in New Tab ↗</a>
          </div>
        </div>
        <iframe class="embed-frame" data-port="8050" data-path="/reports" title="Orders Cash and Stats Reports"></iframe>
      </div>
    </div>

    <!-- TAB: ORDER DETAILS 8091 -->
    <div id="tab-orders" class="tab-panel">
      <div class="embed-shell">
        <div class="embed-toolbar">
          <div>
            <span class="embed-title">Order Details, Fills &amp; Open Positions (Port 8091)</span>
            <span class="embed-sub">order_details_page.py</span>
          </div>
          <div class="embed-actions">
            <button type="button" class="embed-reload-btn" data-tab="orders">Reload</button>
            <a class="embed-link" data-port="8091" data-path="/" href="http://127.0.0.1:8091/" target="_blank" rel="noopener">Open in New Tab ↗</a>
          </div>
        </div>
        <iframe class="embed-frame" data-port="8091" data-path="/" title="Order Details Page 8091"></iframe>
      </div>
    </div>

    <!-- TAB: REAL-TIME PROCESS LOGS & ERRORS -->
    <div id="tab-logs" class="tab-panel">
      <div class="logs-layout">
        <aside class="proc-sidebar">
          <div class="proc-sidebar-head">
            <span>Processes</span>
            <span id="log-proc-summary">0 / 0</span>
          </div>
          <div id="log-proc-list" class="proc-list">
            <div class="log-empty">Loading process log files...</div>
          </div>
        </aside>

        <section class="log-viewer-card">
          <div class="log-toolbar">
            <div class="log-toolbar-group">
              <strong id="log-selected-title" style="font-size:15px;">Select a process</strong>
              <span id="log-selected-meta" style="font-size:12px;color:var(--muted);">--</span>
            </div>
            <div class="log-toolbar-group">
              <select id="log-stream-mode" title="Log stream view">
                <option value="both" selected>Split: Output + Error</option>
                <option value="out">Output Log Only (.out.log)</option>
                <option value="err">Error Log Only (.err.log)</option>
              </select>
              <label class="log-check" title="Show only error lines">
                <input id="log-errors-only" type="checkbox" /> Errors Only
              </label>
              <input id="log-search" type="text" placeholder="Filter lines..." />
              <select id="log-lines" title="Tail line count">
                <option value="100">100 lines</option>
                <option value="250" selected>250 lines</option>
                <option value="500">500 lines</option>
                <option value="1000">1000 lines</option>
              </select>
              <label class="log-check" title="Pin scroll to bottom">
                <input id="log-autoscroll" type="checkbox" checked /> Auto-Scroll
              </label>
              <select id="log-interval" title="Log auto-refresh interval">
                <option value="1000">1s</option>
                <option value="2000" selected>2s</option>
                <option value="5000">5s</option>
              </select>
              <button id="log-pause-btn" type="button" class="active">AUTO: ON</button>
              <button id="log-refresh-btn" type="button">Refresh Now</button>
            </div>
          </div>

          <div id="log-panes" class="log-panes">
            <div id="log-out-pane" class="log-pane">
              <div class="log-pane-head">
                <span id="log-out-head">Output Log (.out.log)</span>
                <span id="log-out-meta">0 B</span>
              </div>
              <div id="log-out-body" class="log-pre">
                <div class="log-empty">Select a process on the left to inspect its output log.</div>
              </div>
            </div>

            <div id="log-err-pane" class="log-pane">
              <div class="log-pane-head err-head">
                <span id="log-err-head">Error Log (.err.log)</span>
                <span id="log-err-meta">0 B</span>
              </div>
              <div id="log-err-body" class="log-pre">
                <div class="log-empty">No error log lines.</div>
              </div>
            </div>
          </div>
        </section>
      </div>
    </div>
  </div>

  <script>
    const tvState = {
      refreshMs: 1000,
      paused: false,
      inFlight: false,
      timerId: null,
      tradeBusy: false,
      leverage: 1,
      userChangedSymbol: false,
      lastStatusAt: 0,
    };

    const $ = (id) => document.getElementById(id);

    function setTvTradeMsg(text, kind = "", holdMs = 0) {
      const el = $("tv-trade-msg");
      if (!el) return;
      el.textContent = text;
      el.title = text;
      el.className = "tv-trade-msg" + (kind ? " " + kind : "");
      if (holdMs > 0) {
        tvState.lastStatusAt = Date.now() + holdMs;
      }
    }

    function syncTvLeverageUi(levVal) {
      const lev = Math.max(1, Math.min(200, Number(levVal) || 1));
      tvState.leverage = lev;
      const sel = $("tv-trade-leverage");
      if (!sel || document.activeElement === sel) return;
      const hasOpt = Array.from(sel.options).some((o) => Number(o.value) === lev);
      if (!hasOpt) {
        const opt = document.createElement("option");
        opt.value = String(lev);
        opt.textContent = `${lev}x`;
        sel.appendChild(opt);
      }
      sel.value = String(lev);
    }

    function syncTvSymbols(positions) {
      const sel = $("tv-trade-symbol");
      if (!sel || !Array.isArray(positions)) return;
      for (const p of positions) {
        if (!p || !p.symbol) continue;
        const sym = String(p.symbol).toUpperCase();
        const exists = Array.from(sel.options).some((o) => o.value === sym);
        if (!exists) {
          const opt = document.createElement("option");
          opt.value = sym;
          opt.textContent = sym;
          sel.appendChild(opt);
        }
      }
      if (!tvState.userChangedSymbol && positions.length > 0 && positions[0].symbol) {
        const firstSym = String(positions[0].symbol).toUpperCase();
        if (sel.value !== firstSym) {
          sel.value = firstSym;
          fetchTvBuyPreview(false);
        }
      }
    }

    async function fetchTvBuyPreview(force = false) {
      const symEl = $("tv-trade-symbol");
      const levEl = $("tv-trade-leverage");
      if (!symEl || !levEl) return null;
      const symbol = symEl.value || "BTCUSD";
      const leverage = Math.max(1, Math.min(200, Number(levEl.value) || tvState.leverage || 1));
      try {
        const qp = new URLSearchParams({
          symbol,
          leverage: String(leverage),
        });
        if (force) qp.set("force", "1");
        const res = await fetch("/api/tv/buy-preview?" + qp.toString(), { cache: "no-store" });
        const data = await res.json();
        if (!res.ok || data.error) throw new Error(data.error || ("HTTP " + res.status));
        const p = data.preview || {};
        if (p.leverage) syncTvLeverageUi(p.leverage);
        if (Date.now() >= tvState.lastStatusAt) {
          if (p.can_place && Number(p.calculated_lots || 0) >= 1) {
            setTvTradeMsg(`Est BUY: ${p.calculated_lots} lots (${p.leverage || leverage}x)`);
          } else {
            setTvTradeMsg(p.reason || `0 lots (${leverage}x)`, "err");
          }
        }
        return p;
      } catch (err) {
        if (Date.now() >= tvState.lastStatusAt) {
          setTvTradeMsg("Preview err: " + err.message, "err");
        }
        return null;
      }
    }

    async function applyTvLeverage(nextLev) {
      const lev = Math.max(1, Math.min(200, Number(nextLev) || 1));
      syncTvLeverageUi(lev);
      const symbol = ($("tv-trade-symbol") && $("tv-trade-symbol").value) || "BTCUSD";
      try {
        const res = await fetch("/api/tv/leverage", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ symbol, leverage: lev, sync_exchange: true }),
        });
        const data = await res.json();
        if (!res.ok || data.error) throw new Error(data.error || ("HTTP " + res.status));
        syncTvLeverageUi(data.leverage);
        setTvTradeMsg(`Leverage set to ${data.leverage}x (${symbol})`, "ok", 3000);
      } catch (err) {
        setTvTradeMsg("Lev err: " + err.message, "err", 4000);
      }
      await fetchTvBuyPreview(false);
    }

    async function submitTvOrder(side) {
      if (tvState.tradeBusy) return;
      const buyBtn = $("tv-buy-btn");
      const sellBtn = $("tv-sell-btn");
      const symbol = ($("tv-trade-symbol") && $("tv-trade-symbol").value) || "BTCUSD";
      const leverage = Math.max(1, Math.min(200, Number($("tv-trade-leverage")?.value) || tvState.leverage || 1));

      tvState.tradeBusy = true;
      if (buyBtn) buyBtn.disabled = true;
      if (sellBtn) sellBtn.disabled = true;

      try {
        if (side === "buy") {
          setTvTradeMsg(`Checking ${symbol} ${leverage}x sizing...`, "", 6000);
          const preview = await fetchTvBuyPreview(true);
          if (!preview || !preview.can_place || Number(preview.calculated_lots || 0) < 1) {
            setTvTradeMsg("BUY aborted: " + (preview?.reason || "0 lots possible"), "err", 6000);
            return;
          }
          setTvTradeMsg(`Placing BUY ${preview.calculated_lots} ${symbol} (${leverage}x)...`, "", 6000);
        } else {
          setTvTradeMsg(`Closing LONG ${symbol}...`, "", 6000);
        }

        const res = await fetch("/api/tv/order", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ symbol, side, leverage }),
        });
        const data = await res.json();
        if (!res.ok || data.error) throw new Error(data.error || ("HTTP " + res.status));

        if (data.status === "skipped") {
          setTvTradeMsg(`SELL skipped: ${data.reason || "No open long"}`, "", 6000);
        } else {
          const pxTxt = data.order_price != null ? ` @ $${fmtPrice(data.order_price)}` : "";
          const oidTxt = data.order_id ? ` #${data.order_id}` : "";
          setTvTradeMsg(
            `Order placed: ${data.side} ${data.size} ${data.symbol}${pxTxt}${oidTxt}`,
            "ok",
            6000
          );
        }
        await refreshTv();
        await fetchTvBuyPreview(true);
      } catch (err) {
        setTvTradeMsg("Order failed: " + err.message, "err", 6000);
      } finally {
        tvState.tradeBusy = false;
        if (buyBtn) buyBtn.disabled = false;
        if (sellBtn) sellBtn.disabled = false;
      }
    }

    function fmtUsd(v, dp = 4) {
      const n = Number(v || 0);
      const sign = n < 0 ? "-" : "";
      return `${sign}$${Math.abs(n).toFixed(dp)}`;
    }

    function fmtSignedUsd(v, dp = 4) {
      const n = Number(v || 0);
      const sign = n > 0 ? "+" : (n < 0 ? "-" : "");
      return `${sign}$${Math.abs(n).toFixed(dp)}`;
    }

    function fmtInr(v) {
      const n = Number(v || 0);
      const sign = n < 0 ? "-" : "";
      return `${sign}₹${Math.abs(n).toFixed(2)}`;
    }

    function fmtPrice(v) {
      const n = Number(v || 0);
      return n ? n.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 }) : "--";
    }

    function renderPositions(list) {
      const box = $("positions-container");
      box.textContent = "";
      $("pos-badge").textContent = `${list.length} OPEN`;

      if (!list.length) {
        box.innerHTML = `
          <div class="empty-state">
            <strong>FLAT — NO OPEN POSITIONS</strong>
            <span>Account has 0 active margined positions on Delta Exchange India.</span>
          </div>`;
        return;
      }

      for (const p of list) {
        const isLong = p.side === "LONG";
        const pnlPos = p.unrealized_pnl_usd >= 0;
        const card = document.createElement("div");
        card.className = `pos-card ${isLong ? "long" : "short"}`;

        const liqTxt = p.liquidation_price != null
          ? `$${fmtPrice(p.liquidation_price)} (${p.liq_distance_pct >= 0 ? "+" : ""}${p.liq_distance_pct}%)`
          : "None";
        const liqClass = (p.liq_distance_pct != null && p.liq_distance_pct < 2.0) ? "neg-txt" : "amber-txt";

        card.innerHTML = `
          <div class="pos-top">
            <div class="pos-sym-wrap">
              <span class="pos-sym">${p.symbol}</span>
              <span class="side-tag ${isLong ? "long" : "short"}">${p.side} × ${p.size} LOTS</span>
              <span class="section-badge">${p.effective_leverage}x ${p.margin_mode}</span>
            </div>
            <div class="pos-pnl-big ${pnlPos ? "pos-txt" : "neg-txt"}">
              ${fmtSignedUsd(p.unrealized_pnl_usd, 4)}
              <div style="font-size:0.48em;color:#cbd5e1;">${fmtInr(p.unrealized_pnl_inr)} (${p.roe_pct >= 0 ? "+" : ""}${p.roe_pct}% ROE)</div>
            </div>
          </div>
          <div class="pos-metrics">
            <div class="pm-item"><span>Entry Price</span><strong>$${fmtPrice(p.entry_price)}</strong></div>
            <div class="pm-item"><span>Mark Price</span><strong class="blue-txt">$${fmtPrice(p.mark_price)}</strong></div>
            <div class="pm-item"><span>Margin / Notional</span><strong>$${p.margin_usd.toFixed(3)} / $${p.notional_usd.toFixed(1)}</strong></div>
            <div class="pm-item"><span>Liquidation &amp; Dist</span><strong class="${liqClass}">${liqTxt}</strong></div>
          </div>
        `;
        box.appendChild(card);
      }
    }

    function renderTickers(tickers) {
      const grid = $("tickers-grid");
      grid.textContent = "";
      for (const t of tickers) {
        const chg = Number(t.change_24h_pct || 0);
        const chgCls = chg >= 0 ? "pos-txt" : "neg-txt";
        const box = document.createElement("div");
        box.className = "ticker-box";
        box.innerHTML = `
          <div class="ticker-head">
            <span>${t.symbol}</span>
            <span class="${chgCls}">${chg >= 0 ? "+" : ""}${chg.toFixed(2)}% (24h)</span>
          </div>
          <div class="ticker-price">$${fmtPrice(t.mark_price)}</div>
          <div class="ticker-sub">
            <span>Spot: $${fmtPrice(t.spot_price)}</span>
            <span>Fund: ${t.funding_rate_pct >= 0 ? "+" : ""}${Number(t.funding_rate_pct || 0).toFixed(4)}%</span>
          </div>
          <div class="ticker-sub">
            <span>Bid/Ask: ${fmtPrice(t.best_bid)} / ${fmtPrice(t.best_ask)}</span>
            <span>Spread: $${Number(t.spread || 0).toFixed(2)}</span>
          </div>
        `;
        grid.appendChild(box);
      }
    }

    function renderActiveOrders(orders, count) {
      $("orders-count-label").textContent = String(count);
      const box = $("active-orders-box");
      if (!orders || !orders.length) {
        box.textContent = "No active resting orders.";
        return;
      }
      box.textContent = "";
      for (const o of orders) {
        const line = document.createElement("div");
        line.className = "order-line";
        line.innerHTML = `
          <span><b class="${o.side === "BUY" ? "pos-txt" : "neg-txt"}">${o.side}</b> ${o.size} ${o.symbol} (${o.order_type})</span>
          <span>${o.limit_price ? "$" + fmtPrice(o.limit_price) : "MKT"} #${o.id}</span>
        `;
        box.appendChild(line);
      }
    }

    function renderLastTrades(trades) {
      const tbody = $("last-trades-tbody");
      const countEl = $("last-trades-count");
      if (!tbody) return;
      const list = Array.isArray(trades) ? trades.slice(0, 4) : [];
      if (countEl) countEl.textContent = String(list.length);
      tbody.textContent = "";
      if (!list.length) {
        tbody.innerHTML = `<tr><td colspan="3" style="color:var(--muted);font-size:15px;font-weight:600;">No completed transactions found.</td></tr>`;
        return;
      }
      for (const t of list) {
        const pnl = Number(t.pnl || 0);
        const cls = pnl > 0 ? "pos-txt" : (pnl < 0 ? "neg-txt" : "");
        const tr = document.createElement("tr");
        const tdQty = document.createElement("td");
        tdQty.textContent = String(t.qty ?? "--");
        const tdAmt = document.createElement("td");
        tdAmt.className = "num";
        tdAmt.textContent = "$" + Number(t.amount || 0).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
        const tdPnl = document.createElement("td");
        tdPnl.className = "num " + cls;
        tdPnl.textContent = fmtSignedUsd(pnl, 4);
        tr.appendChild(tdQty);
        tr.appendChild(tdAmt);
        tr.appendChild(tdPnl);
        tbody.appendChild(tr);
      }
    }

    function applySummary(data) {
      const dot = $("tv-dot");
      dot.classList.remove("err");
      dot.classList.add("pulse");
      setTimeout(() => dot.classList.remove("pulse"), 150);

      $("tv-env").textContent = data.is_testnet ? "TESTNET" : "LIVE";
      $("tv-env").className = "env-pill" + (data.is_testnet ? " testnet" : "");
      $("tv-clock-ist").textContent = `${data.server_time_ist} IST`;
      $("tv-sync-meta").textContent = `${data.server_date_ist} • UTC ${data.server_time_utc} • ${data.query_ms} ms`;
      $("ind-latency").textContent = `${data.query_ms} ms`;

      const pnl = data.pnl || {};
      const upnl = Number(pnl.unrealized_usd || 0);
      const upnlCard = $("card-unrealized");
      upnlCard.className = "hero-card " + (upnl > 0 ? "pos" : (upnl < 0 ? "neg" : ""));
      const upnlEl = $("kpi-upnl-usd");
      upnlEl.textContent = fmtSignedUsd(upnl, 4);
      upnlEl.className = "hero-value " + (upnl > 0 ? "pos-txt" : (upnl < 0 ? "neg-txt" : ""));
      $("kpi-roe").textContent = `${pnl.unrealized_roe_pct >= 0 ? "+" : ""}${Number(pnl.unrealized_roe_pct || 0).toFixed(2)}% ROE`;
      $("kpi-upnl-inr").textContent = fmtInr(pnl.unrealized_inr);
      $("kpi-today-pnl").textContent = `Today: ${fmtSignedUsd(pnl.today_pnl_usd, 3)}`;
      $("kpi-realized-net").textContent = `Realized Net: ${fmtSignedUsd(pnl.realized_net_usd, 4)}`;
      $("kpi-total-net").textContent = `Total Net: ${fmtSignedUsd(pnl.total_net_usd, 4)}`;

      const cash = data.cash || {};
      $("kpi-cash-usd").textContent = fmtUsd(cash.cash_in_hand_usd, 4);
      $("kpi-cash-inr").textContent = fmtInr(cash.cash_in_hand_inr);
      $("kpi-fx").textContent = `FX: ₹${Number(cash.usd_inr_rate || 85).toFixed(2)}/$`;
      $("kpi-equity-usd").textContent = `Total Equity: ${fmtUsd(cash.total_equity_usd, 4)}`;
      $("kpi-equity-inr").textContent = fmtInr(cash.total_equity_inr);

      const m = data.margin || {};
      $("kpi-free-pct").textContent = `${Number(m.free_pct || 0).toFixed(1)}% Free`;
      $("kpi-util-pct").textContent = `${Number(m.utilization_pct || 0).toFixed(1)}%`;
      $("kpi-margin-usd").textContent = fmtUsd(m.utilized_usd, 4);
      $("kpi-util-bar").style.width = `${Math.min(100, Math.max(0, Number(m.utilization_pct || 0)))}%`;
      $("kpi-pos-margin").textContent = `Pos: ${fmtUsd(m.position_margin_usd, 3)}`;
      $("kpi-ord-margin").textContent = `Ord: ${fmtUsd(m.order_margin_usd, 3)}`;
      $("kpi-comm-res").textContent = `Fee Res: ${fmtUsd(m.commission_reserve_usd, 3)}`;

      $("kpi-acct-lev").textContent = `${Number(m.account_leverage || 0).toFixed(2)}x Eff`;
      $("kpi-notional").textContent = fmtUsd(m.total_notional_usd, 2);
      $("kpi-open-count").textContent = `${(data.open_positions || []).length} Open Pos`;
      $("kpi-ord-count").textContent = `${data.active_orders_count || 0} Active Ord`;
      $("kpi-brokerage").textContent = `Brokerage: ${fmtUsd(pnl.brokerage_paid_usd, 4)}`;
      $("kpi-funding").textContent = `Funding: ${fmtSignedUsd(pnl.funding_net_usd, 4)}`;

      renderPositions(data.open_positions || []);
      renderLastTrades(data.last_trades || []);
      renderTickers(data.tickers || []);
      renderActiveOrders(data.active_orders || [], data.active_orders_count || 0);
      syncTvSymbols(data.open_positions || []);
      if (data.leverage_config) {
        const curSym = ($("tv-trade-symbol") && $("tv-trade-symbol").value) || "BTCUSD";
        const bySym = data.leverage_config.by_symbol || {};
        const symLev = bySym[curSym] || data.leverage_config.leverage || 1;
        syncTvLeverageUi(symLev);
      }

      const sql = data.sql || {};
      if (sql.latest_signal) {
        const s = sql.latest_signal;
        const sigEl = $("ind-sig-main");
        sigEl.textContent = `${s.side} ${s.symbol} @ $${fmtPrice(s.price)}`;
        sigEl.className = s.side === "BUY" ? "pos-txt" : "neg-txt";
        $("ind-sig-sub").textContent = `UTC ${s.time_utc} • ${s.stage1 || "--"} / ${s.stage2 || "--"}`;
      } else {
        $("ind-sig-main").textContent = "--";
        $("ind-sig-sub").textContent = sql.sql_ok ? "No rows in dbo.Orders" : (sql.sql_error || "SQL unavailable");
      }
      $("ind-pending").textContent = String(sql.pending_slices || 0);
      $("ind-sync-time").textContent = `Pos Sync: ${sql.last_position_sync_utc || "--"}`;

      const act = data.activity || {};
      $("ind-fills").textContent = `${act.today_fills || 0} / ${act.total_fills || 0}`;
      $("ind-fills-split").textContent = `${act.buy_fills || 0} BUY / ${act.sell_fills || 0} SELL`;
      $("ind-sql-orders").textContent = String(sql.today_sql_orders || 0);
      $("ind-sql-split").textContent = `${sql.today_placed || 0} Placed / ${sql.today_errors || 0} Errors`;
    }

    async function refreshTv() {
      if (tvState.paused || tvState.inFlight) return;
      tvState.inFlight = true;
      try {
        const res = await fetch("/api/tv/summary", { cache: "no-store" });
        const data = await res.json();
        if (!res.ok || data.error) throw new Error(data.error || ("HTTP " + res.status));
        applySummary(data);
      } catch (err) {
        $("tv-dot").classList.add("err");
        $("tv-sync-meta").textContent = "Sync error: " + err.message;
      } finally {
        tvState.inFlight = false;
      }
    }

    function restartLoop() {
      if (tvState.timerId) clearInterval(tvState.timerId);
      tvState.timerId = setInterval(refreshTv, tvState.refreshMs);
    }

    function toggleFullscreen() {
      if (!document.fullscreenElement) {
        document.documentElement.requestFullscreen().catch(() => {});
      } else {
        document.exitFullscreen().catch(() => {});
      }
    }

    $("tv-interval").addEventListener("change", (ev) => {
      tvState.refreshMs = Number(ev.target.value) || 1000;
      restartLoop();
    });

    $("tv-pause-btn").addEventListener("click", () => {
      tvState.paused = !tvState.paused;
      $("tv-pause-btn").textContent = tvState.paused ? "LIVE: PAUSED" : "LIVE: ON";
      $("tv-pause-btn").className = tvState.paused ? "" : "active";
      if (!tvState.paused) refreshTv();
    });

    $("tv-fs-btn").addEventListener("click", toggleFullscreen);
    $("tv-trade-symbol").addEventListener("change", async () => {
      tvState.userChangedSymbol = true;
      const sym = $("tv-trade-symbol").value || "BTCUSD";
      try {
        const res = await fetch("/api/tv/leverage?symbol=" + encodeURIComponent(sym), { cache: "no-store" });
        const data = await res.json();
        if (res.ok && data.leverage) syncTvLeverageUi(data.leverage);
      } catch {}
      await fetchTvBuyPreview(false);
    });
    $("tv-trade-leverage").addEventListener("change", () => applyTvLeverage($("tv-trade-leverage").value));
    $("tv-buy-btn").addEventListener("click", () => submitTvOrder("buy"));
    $("tv-sell-btn").addEventListener("click", () => submitTvOrder("sell"));
    document.addEventListener("keydown", (ev) => {
      if (["INPUT", "SELECT", "TEXTAREA"].includes(ev.target?.tagName)) return;
      if (ev.key === "f" || ev.key === "F") toggleFullscreen();
    });

    refreshTv();
    fetchTvBuyPreview(false);
    restartLoop();

    // --- Tab Switching & Lazy Iframe Loading ---
    const tabState = {
      activeTab: "tv",
    };

    function buildHostUrl(port, path) {
      const host = window.location.hostname || "127.0.0.1";
      const proto = window.location.protocol || "http:";
      return `${proto}//${host}:${port}${path || "/"}`;
    }

    function hydrateEmbedLinks() {
      document.querySelectorAll(".embed-link[data-port]").forEach((a) => {
        a.href = buildHostUrl(a.dataset.port, a.dataset.path);
      });
    }

    function loadIframeForTab(tabId, forceReload = false) {
      const panel = document.getElementById("tab-" + tabId);
      if (!panel) return;
      const frame = panel.querySelector("iframe.embed-frame");
      if (!frame || !frame.dataset.port) return;
      const targetUrl = buildHostUrl(frame.dataset.port, frame.dataset.path);
      if (!frame.dataset.loaded || forceReload) {
        frame.src = targetUrl;
        frame.dataset.loaded = "1";
      }
    }

    function switchTab(tabId) {
      const target = document.getElementById("tab-" + tabId) ? tabId : "tv";
      tabState.activeTab = target;
      document.querySelectorAll("#main-tab-bar .tab-btn").forEach((btn) => {
        btn.classList.toggle("active", btn.dataset.tab === target);
      });
      document.querySelectorAll(".tab-panel").forEach((panel) => {
        panel.classList.toggle("active", panel.id === "tab-" + target);
      });
      if (window.location.hash !== "#" + target) {
        try {
          history.replaceState(null, "", "#" + target);
        } catch {}
      }
      if (target !== "tv" && target !== "logs") {
        loadIframeForTab(target, false);
      }
      if (target === "logs") {
        refreshLogsTick(true);
      }
    }

    document.querySelectorAll("#main-tab-bar .tab-btn").forEach((btn) => {
      btn.addEventListener("click", () => switchTab(btn.dataset.tab));
    });
    document.querySelectorAll(".embed-reload-btn").forEach((btn) => {
      btn.addEventListener("click", () => loadIframeForTab(btn.dataset.tab, true));
    });

    // --- Real-Time Process-Wise Log & Error Monitor ---
    const logState = {
      selectedProcess: null,
      paused: false,
      refreshMs: 2000,
      timerId: null,
      inFlight: false,
      processes: [],
    };

    function fmtBytes(n) {
      const v = Number(n || 0);
      if (v < 1024) return `${v} B`;
      if (v < 1048576) return `${(v / 1024).toFixed(1)} KB`;
      return `${(v / 1048576).toFixed(2)} MB`;
    }

    function updateLogsTabBadge(summary) {
      const badge = $("tab-logs-badge");
      if (!badge || !summary) return;
      const errProcs = Number(summary.processes_with_errors || 0);
      const totalErrLines = Number(summary.total_recent_errors || 0);
      if (errProcs > 0 || totalErrLines > 0) {
        badge.className = "tab-badge err";
        badge.textContent = totalErrLines > 0 ? `${totalErrLines} ERR` : `${errProcs} PROC ERR`;
      } else {
        badge.className = "tab-badge ok";
        badge.textContent = "0 ERR";
      }
    }

    function renderProcessList(processes) {
      const listEl = $("log-proc-list");
      if (!listEl) return;
      listEl.textContent = "";
      if (!processes || !processes.length) {
        listEl.innerHTML = `<div class="log-empty">No .log files found in logs directory.</div>`;
        return;
      }

      if (!logState.selectedProcess || !processes.some((p) => p.name === logState.selectedProcess)) {
        const firstErr = processes.find((p) => p.has_errors);
        logState.selectedProcess = (firstErr || processes[0]).name;
      }

      for (const p of processes) {
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = "proc-item"
          + (p.name === logState.selectedProcess ? " active" : "")
          + (p.has_errors ? " has-err" : "");

        const top = document.createElement("div");
        top.className = "proc-top";

        const nameWrap = document.createElement("div");
        nameWrap.className = "proc-name-wrap";

        const dot = document.createElement("span");
        const svcStatus = String(p.service_status || "").toLowerCase();
        dot.className = "proc-dot" + (svcStatus === "running" ? " running" : (svcStatus === "stopped" ? " stopped" : ""));
        dot.title = `Service: ${p.service_status}`;

        const nameEl = document.createElement("span");
        nameEl.className = "proc-name";
        nameEl.textContent = p.name;
        nameEl.title = p.name;

        nameWrap.appendChild(dot);
        nameWrap.appendChild(nameEl);
        top.appendChild(nameWrap);

        const pill = document.createElement("span");
        if (p.has_errors) {
          pill.className = "proc-err-pill";
          pill.textContent = p.recent_error_count > 0 ? `${p.recent_error_count} ERR` : `ERR ${fmtBytes(p.err_size)}`;
        } else {
          pill.className = "proc-ok-pill";
          pill.textContent = p.service_status === "Running" ? "OK" : (p.service_status || "LOG");
        }
        top.appendChild(pill);

        const meta = document.createElement("div");
        meta.className = "proc-meta";
        const leftMeta = document.createElement("span");
        leftMeta.textContent = `Out: ${fmtBytes(p.out_size)} | Err: ${fmtBytes(p.err_size)}`;
        const rightMeta = document.createElement("span");
        rightMeta.textContent = p.last_updated_ist ? p.last_updated_ist.slice(11) : "--";
        meta.appendChild(leftMeta);
        meta.appendChild(rightMeta);

        btn.appendChild(top);
        btn.appendChild(meta);
        btn.addEventListener("click", () => {
          logState.selectedProcess = p.name;
          renderProcessList(logState.processes);
          fetchSelectedProcessLogs();
        });
        listEl.appendChild(btn);
      }
    }

    function renderLogStream(containerEl, entries, emptyText) {
      if (!containerEl) return;
      containerEl.textContent = "";
      if (!entries || !entries.length) {
        const empty = document.createElement("div");
        empty.className = "log-empty";
        empty.textContent = emptyText;
        containerEl.appendChild(empty);
        return;
      }
      const frag = document.createDocumentFragment();
      for (const item of entries) {
        const lineEl = document.createElement("div");
        lineEl.className = "log-line " + (item.level || "info");
        lineEl.textContent = item.text || " ";
        frag.appendChild(lineEl);
      }
      containerEl.appendChild(frag);
      if ($("log-autoscroll")?.checked) {
        containerEl.scrollTop = containerEl.scrollHeight;
      }
    }

    function applyLogPaneLayout() {
      const mode = ($("log-stream-mode") && $("log-stream-mode").value) || "both";
      const panes = $("log-panes");
      const outPane = $("log-out-pane");
      const errPane = $("log-err-pane");
      if (!panes || !outPane || !errPane) return;
      if (mode === "out") {
        panes.className = "log-panes single";
        outPane.classList.remove("hidden");
        errPane.classList.add("hidden");
      } else if (mode === "err") {
        panes.className = "log-panes single";
        outPane.classList.add("hidden");
        errPane.classList.remove("hidden");
      } else {
        panes.className = "log-panes";
        outPane.classList.remove("hidden");
        errPane.classList.remove("hidden");
      }
    }

    async function fetchLogProcesses() {
      try {
        const res = await fetch("/api/logs/processes", { cache: "no-store" });
        const data = await res.json();
        if (!res.ok || data.error) throw new Error(data.error || ("HTTP " + res.status));
        logState.processes = Array.isArray(data.processes) ? data.processes : [];
        updateLogsTabBadge(data);
        const sumEl = $("log-proc-summary");
        if (sumEl) {
          sumEl.textContent = `${data.processes_with_errors || 0} err / ${data.total_processes || 0}`;
        }
        renderProcessList(logState.processes);
      } catch (err) {
        const sumEl = $("log-proc-summary");
        if (sumEl) sumEl.textContent = "Err";
      }
    }

    async function fetchSelectedProcessLogs() {
      if (!logState.selectedProcess) return;
      const mode = ($("log-stream-mode") && $("log-stream-mode").value) || "both";
      const lines = Number($("log-lines")?.value || 250);
      const errorsOnly = Boolean($("log-errors-only")?.checked);
      const query = ($("log-search")?.value || "").trim();

      const qp = new URLSearchParams({
        process: logState.selectedProcess,
        stream: mode,
        lines: String(lines),
        errors_only: errorsOnly ? "1" : "0",
        q: query,
      });

      try {
        const res = await fetch("/api/logs/tail?" + qp.toString(), { cache: "no-store" });
        const data = await res.json();
        if (!res.ok || data.error) throw new Error(data.error || ("HTTP " + res.status));

        $("log-selected-title").textContent = `${data.process} (${data.service_status})`;
        $("log-selected-meta").textContent = `Synced ${data.server_time_ist} IST • Out Errs: ${data.out_error_count || 0} • Err File Lines: ${data.err_line_count || 0}`;

        $("log-out-head").textContent = data.out_file ? `Output: ${data.out_file}` : "Output Log (none)";
        $("log-out-meta").textContent = `${fmtBytes(data.out_size)}${data.out_mtime_ist ? " • " + data.out_mtime_ist.slice(11) : ""}${data.out_error_count ? " • " + data.out_error_count + " ERR" : ""}`;
        renderLogStream(
          $("log-out-body"),
          data.out_lines || [],
          data.out_file ? "No matching output log lines." : "No .out.log file for this process."
        );

        $("log-err-head").textContent = data.err_file ? `Error Log: ${data.err_file}` : "Error Log (none)";
        $("log-err-meta").textContent = `${fmtBytes(data.err_size)}${data.err_mtime_ist ? " • " + data.err_mtime_ist.slice(11) : ""}${data.err_line_count ? " • " + data.err_line_count + " LINES" : ""}`;
        renderLogStream(
          $("log-err-body"),
          data.err_lines || [],
          data.err_file ? "0 errors — error log is clean." : "No separate .err.log file (errors appear highlighted in red inside Output Log)."
        );
      } catch (err) {
        $("log-selected-meta").textContent = "Log load error: " + err.message;
      }
    }

    async function refreshLogsTick(force = false) {
      if ((logState.paused && !force) || logState.inFlight) return;
      logState.inFlight = true;
      try {
        await fetchLogProcesses();
        if (tabState.activeTab === "logs") {
          applyLogPaneLayout();
          await fetchSelectedProcessLogs();
        }
      } finally {
        logState.inFlight = false;
      }
    }

    function restartLogLoop() {
      if (logState.timerId) clearInterval(logState.timerId);
      logState.timerId = setInterval(() => {
        if (tabState.activeTab === "logs" && !logState.paused) {
          refreshLogsTick(false);
        }
      }, logState.refreshMs);
    }

    $("log-stream-mode")?.addEventListener("change", () => {
      applyLogPaneLayout();
      fetchSelectedProcessLogs();
    });
    $("log-errors-only")?.addEventListener("change", fetchSelectedProcessLogs);
    $("log-lines")?.addEventListener("change", fetchSelectedProcessLogs);
    $("log-search")?.addEventListener("input", fetchSelectedProcessLogs);
    $("log-refresh-btn")?.addEventListener("click", () => refreshLogsTick(true));
    $("log-interval")?.addEventListener("change", (ev) => {
      logState.refreshMs = Number(ev.target.value) || 2000;
      restartLogLoop();
    });
    $("log-pause-btn")?.addEventListener("click", () => {
      logState.paused = !logState.paused;
      const btn = $("log-pause-btn");
      btn.textContent = logState.paused ? "AUTO: PAUSED" : "AUTO: ON";
      btn.className = logState.paused ? "" : "active";
      if (!logState.paused) refreshLogsTick(true);
    });

    hydrateEmbedLinks();
    applyLogPaneLayout();
    fetchLogProcesses();
    restartLogLoop();
    setInterval(() => {
      if (tabState.activeTab !== "logs") {
        fetchLogProcesses();
      }
    }, 5000);

    const initHashTab = (window.location.hash || "").replace("#", "").trim();
    if (initHashTab) {
      switchTab(initHashTab);
    }
  </script>
</body>
</html>
"""


class TvHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        pass

    def _send(self, body: bytes, content_type: str, status: int = 200, no_store: bool = True) -> None:
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            if no_store:
                self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (ConnectionAbortedError, ConnectionResetError, BrokenPipeError, OSError):
            self.close_connection = True

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        raw = self.rfile.read(length) if length > 0 else b"{}"
        return json.loads(raw.decode("utf-8") or "{}")

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path == "/api/tv/leverage":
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
                self._send(json.dumps({"status": "success", **cfg}).encode("utf-8"), "application/json; charset=utf-8", status=200)
            except ValueError as exc:
                self._send(json.dumps({"error": str(exc)}).encode("utf-8"), "application/json; charset=utf-8", status=400)
            except Exception as exc:
                self._send(json.dumps({"error": str(exc)}).encode("utf-8"), "application/json; charset=utf-8", status=500)
            return
        if parsed.path == "/api/tv/order":
            try:
                body = self._read_json_body()
                raw_lev = body.get("leverage")
                parsed_lev = float(raw_lev) if raw_lev is not None and str(raw_lev).strip() != "" else None
                res = place_tv_order(
                    symbol=str(body.get("symbol") or "BTCUSD"),
                    side=str(body.get("side") or ""),
                    leverage=parsed_lev,
                )
                self._send(json.dumps(res).encode("utf-8"), "application/json; charset=utf-8", status=200)
            except ValueError as exc:
                self._send(json.dumps({"error": str(exc)}).encode("utf-8"), "application/json; charset=utf-8", status=400)
            except Exception as exc:
                self._send(json.dumps({"error": str(exc)}).encode("utf-8"), "application/json; charset=utf-8", status=500)
            return
        if parsed.path == "/api/logs/processes":
            try:
                payload = build_log_processes_summary()
                self._send(json.dumps(payload).encode("utf-8"), "application/json; charset=utf-8", status=200)
            except Exception as exc:
                self._send(json.dumps({"error": str(exc)}).encode("utf-8"), "application/json; charset=utf-8", status=500)
            return
        if parsed.path == "/api/logs/tail":
            qs = parse_qs(parsed.query)
            proc = qs.get("process", [""])[0]
            stream = qs.get("stream", ["both"])[0]
            lines_raw = qs.get("lines", ["250"])[0]
            errors_only = qs.get("errors_only", ["0"])[0] in ("1", "true", "yes")
            q_str = qs.get("q", [""])[0]
            try:
                payload = read_process_logs(
                    process_name=proc,
                    stream=stream,
                    lines=int(lines_raw),
                    errors_only=errors_only,
                    query=q_str,
                )
                self._send(json.dumps(payload).encode("utf-8"), "application/json; charset=utf-8", status=200)
            except KeyError as exc:
                self._send(json.dumps({"error": str(exc)}).encode("utf-8"), "application/json; charset=utf-8", status=404)
            except ValueError as exc:
                self._send(json.dumps({"error": str(exc)}).encode("utf-8"), "application/json; charset=utf-8", status=400)
            except Exception as exc:
                self._send(json.dumps({"error": str(exc)}).encode("utf-8"), "application/json; charset=utf-8", status=500)
            return
        self._send(json.dumps({"error": "Not found"}).encode("utf-8"), "application/json; charset=utf-8", status=404)

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path in ("/", "/tv"):
            self._send(TV_HTML_PAGE.encode("utf-8"), "text/html; charset=utf-8", status=200, no_store=False)
            return
        if parsed.path == "/api/tv/summary":
            try:
                payload = build_tv_summary()
                self._send(json.dumps(payload).encode("utf-8"), "application/json; charset=utf-8", status=200)
            except Exception as exc:
                self._send(json.dumps({"error": str(exc)}).encode("utf-8"), "application/json; charset=utf-8", status=500)
            return
        if parsed.path == "/api/tv/leverage":
            qs = parse_qs(parsed.query)
            sym = qs.get("symbol", [None])[0]
            try:
                cfg = delta_service.get_configured_leverage(
                    symbol=sym.strip().upper() if sym else None,
                    fetch_exchange=False,
                )
                self._send(json.dumps({"status": "success", **cfg}).encode("utf-8"), "application/json; charset=utf-8", status=200)
            except Exception as exc:
                self._send(json.dumps({"error": str(exc)}).encode("utf-8"), "application/json; charset=utf-8", status=400)
            return
        if parsed.path == "/api/tv/buy-preview":
            qs = parse_qs(parsed.query)
            sym = qs.get("symbol", ["BTCUSD"])[0].strip().upper()
            lev_raw = qs.get("leverage", [None])[0]
            force_refresh = qs.get("force", ["0"])[0] in ("1", "true", "yes")
            try:
                parsed_lev = float(lev_raw) if lev_raw is not None and str(lev_raw).strip() != "" else None
                payload = preview_tv_buy_order(
                    symbol=sym,
                    leverage=parsed_lev,
                    force_refresh_balance=force_refresh,
                )
                self._send(json.dumps(payload).encode("utf-8"), "application/json; charset=utf-8", status=200)
            except Exception as exc:
                self._send(json.dumps({"error": str(exc)}).encode("utf-8"), "application/json; charset=utf-8", status=400)
            return
        if parsed.path == "/api/logs/processes":
            try:
                payload = build_log_processes_summary()
                self._send(json.dumps(payload).encode("utf-8"), "application/json; charset=utf-8", status=200)
            except Exception as exc:
                self._send(json.dumps({"error": str(exc)}).encode("utf-8"), "application/json; charset=utf-8", status=500)
            return
        if parsed.path == "/api/logs/tail":
            qs = parse_qs(parsed.query)
            proc = qs.get("process", [""])[0]
            stream = qs.get("stream", ["both"])[0]
            lines_raw = qs.get("lines", ["250"])[0]
            errors_only = qs.get("errors_only", ["0"])[0] in ("1", "true", "yes")
            q_str = qs.get("q", [""])[0]
            try:
                payload = read_process_logs(
                    process_name=proc,
                    stream=stream,
                    lines=int(lines_raw),
                    errors_only=errors_only,
                    query=q_str,
                )
                self._send(json.dumps(payload).encode("utf-8"), "application/json; charset=utf-8", status=200)
            except KeyError as exc:
                self._send(json.dumps({"error": str(exc)}).encode("utf-8"), "application/json; charset=utf-8", status=404)
            except ValueError as exc:
                self._send(json.dumps({"error": str(exc)}).encode("utf-8"), "application/json; charset=utf-8", status=400)
            except Exception as exc:
                self._send(json.dumps({"error": str(exc)}).encode("utf-8"), "application/json; charset=utf-8", status=500)
            return
        self._send(json.dumps({"error": "Not found"}).encode("utf-8"), "application/json; charset=utf-8", status=404)


class TvServer(ThreadingHTTPServer):
    allow_reuse_address = True


def main() -> None:
    parser = argparse.ArgumentParser(description="Delta Exchange India Live TV Status Dashboard")
    parser.add_argument("--host", default=HOST, help=f"Bind host (default: {HOST})")
    parser.add_argument("--port", type=int, default=PORT, help=f"Bind port (default: {PORT})")
    args = parser.parse_args()

    try:
        order_db.ensure_order_details_table()
    except Exception:
        pass

    server = TvServer((args.host, args.port), TvHandler)
    print(f"TV Live Dashboard running at http://127.0.0.1:{args.port} (bound to {args.host}:{args.port})")
    print("Press Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down TV dashboard...")
        server.shutdown()


if __name__ == "__main__":
    main()
