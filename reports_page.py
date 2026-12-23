"""
Dedicated Orders, Cash Balance, End Report & Statistical Reports Center
(/reports and /api/reports/summary) for the Crypto OHLCV & Delta Exchange Dashboard.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any

import order_db

IST_TZ = timezone(timedelta(hours=5, minutes=30))


def _f(val: Any, default: float = 0.0) -> float:
    if val is None or val == "":
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def _default_contract_value(symbol: str) -> float:
    sym = str(symbol or "").upper()
    if sym.startswith("ETH"):
        return 0.01
    if sym.startswith("BTC") or "-BTC-" in sym:
        return 0.001
    return 0.001


def _fmt_iso_utc_and_ist(iso_str: str | None) -> tuple[str, str]:
    if not iso_str:
        return ("--", "--")
    cleaned = str(iso_str).strip()
    try:
        dt = datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        dt_utc = dt.astimezone(timezone.utc)
        dt_ist = dt.astimezone(IST_TZ)
        return (
            dt_utc.strftime("%Y-%m-%d %H:%M:%S"),
            dt_ist.strftime("%Y-%m-%d %H:%M:%S"),
        )
    except Exception:
        return (cleaned[:19].replace("T", " "), cleaned[:19].replace("T", " "))


def _build_end_report_analytics(
    primary_balance: dict[str, Any],
    wallet_balances: list[dict[str, Any]],
    positions: list[dict[str, Any]],
    orders_hist: list[dict[str, Any]],
    fills: list[dict[str, Any]],
    wallet_txs: list[dict[str, Any]],
    sql_orders: list[dict[str, Any]],
    sql_stats: dict[str, Any],
) -> dict[str, Any]:
    """
    Assemble comprehensive End Report combining live Delta Exchange wallet, positions,
    order history, fills, and wallet cashflow/brokerage/funding transactions with
    SQL Server dbo.OrderDetails audit records.
    """
    raw_usd = next(
        (w for w in wallet_balances if str(w.get("asset_symbol") or "").upper() == "USD"),
        primary_balance.get("raw_wallet") or {},
    )
    asset = str(primary_balance.get("asset_symbol") or raw_usd.get("asset_symbol") or "USD")
    closing_balance = _f(raw_usd.get("balance"), _f(primary_balance.get("total_balance")))
    available_balance = _f(raw_usd.get("available_balance"), _f(primary_balance.get("available_balance")))
    position_margin_used = _f(raw_usd.get("position_margin"))
    order_margin_used = _f(raw_usd.get("order_margin"))
    pending_commission_reserve = _f(raw_usd.get("commission"))
    cash_used_total = _f(
        raw_usd.get("blocked_margin"),
        max(0.0, closing_balance - available_balance),
    )
    pending_fee_credit = _f(raw_usd.get("pending_trading_fee_credit"))
    trading_fee_credit = _f(raw_usd.get("trading_fee_credit"))
    balance_inr = _f(raw_usd.get("balance_inr"))
    available_balance_inr = _f(raw_usd.get("available_balance_inr"))

    # 1. Wallet Transactions Analysis (chronological ascending)
    tx_sorted = sorted(wallet_txs, key=lambda t: str(t.get("created_at") or ""))
    opening_balance = closing_balance
    if tx_sorted:
        first_tx = tx_sorted[0]
        opening_balance = _f(first_tx.get("balance")) - _f(first_tx.get("amount"))
    elif sql_stats.get("balance_history"):
        oldest_sql = sql_stats["balance_history"][-1]
        opening_balance = _f(oldest_sql.get("total_balance"), closing_balance)

    realized_cashflow = 0.0
    total_brokerage_paid = 0.0
    brokerage_excl_gst = 0.0
    brokerage_gst = 0.0
    net_funding_paid = 0.0
    net_deposits = 0.0
    other_tx_amount = 0.0
    comm_by_fill: dict[str, dict[str, float]] = {}
    funding_by_date: dict[str, float] = defaultdict(float)

    wallet_tx_rows: list[dict[str, Any]] = []
    for t in tx_sorted:
        tt = str(t.get("transaction_type") or "").lower()
        amt = _f(t.get("amount"))
        bal = _f(t.get("balance"))
        md = t.get("meta_data") if isinstance(t.get("meta_data"), dict) else {}
        sym = str(md.get("product_symbol") or t.get("asset_symbol") or asset)
        utc_str, ist_str = _fmt_iso_utc_and_ist(t.get("created_at"))
        date_key = utc_str[:10] if len(utc_str) >= 10 else "--"

        base_amt = None
        gst_amt = None
        detail_text = ""

        if tt == "cashflow":
            realized_cashflow += amt
            detail_text = (
                f"Entry {md.get('entry_price', '--')} -> Exit {md.get('exit_price', '--')} "
                f"(pos size: {md.get('position_size', '--')})"
            )
        elif tt == "commission":
            abs_amt = abs(amt)
            total_brokerage_paid += abs_amt
            raw_no_gst = md.get("amount_without_gst")
            raw_gst = md.get("gst")
            base_val = abs(_f(raw_no_gst)) if raw_no_gst is not None else abs_amt
            gst_val = abs(_f(raw_gst)) if raw_gst is not None else max(0.0, abs_amt - base_val)
            brokerage_excl_gst += base_val
            brokerage_gst += gst_val
            base_amt = round(-base_val, 8)
            gst_amt = round(-gst_val, 8)
            fill_uuid = md.get("fill_uuid")
            if fill_uuid:
                comm_by_fill[str(fill_uuid)] = {
                    "total": abs_amt,
                    "without_gst": base_val,
                    "gst": gst_val,
                }
            detail_text = f"Fill {str(fill_uuid or '')[:12]}... (Base {-base_val:.6f} + GST {-gst_val:.6f})"
        elif tt == "funding":
            net_funding_paid += amt
            funding_by_date[date_key] += amt
            detail_text = f"8h Perpetual Funding ({sym})"
        elif tt in ("deposit", "withdrawal"):
            net_deposits += amt
            detail_text = f"Capital {tt}"
        else:
            other_tx_amount += amt
            detail_text = str(md)[:80]

        wallet_tx_rows.append({
            "uuid": t.get("uuid"),
            "created_at_utc": utc_str,
            "created_at_ist": ist_str,
            "transaction_type": tt,
            "symbol": sym,
            "asset": t.get("asset_symbol") or asset,
            "amount": round(amt, 8),
            "base_amount": base_amt,
            "gst_amount": gst_amt,
            "balance_after": round(bal, 8),
            "details": detail_text,
        })

    wallet_tx_rows.reverse()  # newest first for UI display

    # 2. Open Positions & Unrealized P&L
    open_positions: list[dict[str, Any]] = []
    total_unrealized_pnl = 0.0
    total_open_notional = 0.0
    total_position_margin = 0.0

    for p in positions:
        size_val = _f(p.get("size"), 0.0)
        if size_val == 0:
            continue
        prod = p.get("product") if isinstance(p.get("product"), dict) else {}
        sym = str(p.get("product_symbol") or prod.get("symbol") or "")
        cv = _f(prod.get("contract_value"), _default_contract_value(sym))
        entry_px = _f(p.get("entry_price"))
        mark_px = _f(p.get("mark_price"))
        margin = _f(p.get("margin"))
        upnl = _f(p.get("unrealized_pnl"))
        notional = abs(size_val) * (mark_px if mark_px > 0 else entry_px) * cv
        roe_pct = (upnl / margin * 100.0) if margin > 0 else 0.0
        eff_lev = (notional / margin) if margin > 0 else 1.0

        total_unrealized_pnl += upnl
        total_open_notional += notional
        total_position_margin += margin

        open_positions.append({
            "symbol": sym,
            "side": "LONG" if size_val > 0 else "SHORT",
            "size": round(abs(size_val), 8) if abs(size_val) % 1 != 0 else int(abs(size_val)),
            "signed_size": round(size_val, 8) if size_val % 1 != 0 else int(size_val),
            "contract_value": cv,
            "entry_price": round(entry_px, 4),
            "mark_price": round(mark_px, 4),
            "notional_usd": round(notional, 4),
            "margin_used": round(margin, 8),
            "effective_leverage": round(eff_lev, 2),
            "margin_mode": p.get("margin_mode") or "isolated",
            "unrealized_pnl": round(upnl, 8),
            "roe_pct": round(roe_pct, 2),
            "liquidation_price": round(_f(p.get("liquidation_price")), 4) if p.get("liquidation_price") else None,
            "bankruptcy_price": round(_f(p.get("bankruptcy_price")), 4) if p.get("bankruptcy_price") else None,
            "realized_funding": round(_f(p.get("realized_funding")), 8),
            "position_commission_reserved": round(_f(p.get("commission")), 8),
            "updated_at_utc": _fmt_iso_utc_and_ist(p.get("updated_at"))[0],
        })

    # 3. Map Order History & SQL OrderDetails for Fill Enrichment + Reconciliation
    order_by_id: dict[str, dict[str, Any]] = {}
    exchange_order_stats = {
        "total_orders": len(orders_hist),
        "closed_filled_orders": 0,
        "cancelled_orders": 0,
        "other_state_orders": 0,
    }
    for o in orders_hist:
        oid = str(o.get("id") or "")
        if oid:
            order_by_id[oid] = o
        st = str(o.get("state") or "").lower()
        if st == "closed":
            exchange_order_stats["closed_filled_orders"] += 1
        elif st == "cancelled":
            exchange_order_stats["cancelled_orders"] += 1
        else:
            exchange_order_stats["other_state_orders"] += 1

    sql_by_exchange_id: dict[str, dict[str, Any]] = {}
    for sr in sql_orders:
        ex_id = sr.get("exchange_order_id")
        if ex_id:
            sql_by_exchange_id[str(ex_id)] = sr

    # Count total filled size per order_id so order-level pnl isn't double-counted on multi-fill orders
    fill_size_by_order: dict[str, float] = defaultdict(float)
    for f in fills:
        fill_size_by_order[str(f.get("order_id") or "")] += _f(f.get("size"), 0.0)

    # 4. Process Fills (Purchases & Sellings + Brokerage + Daily & Per-Symbol Aggregations)
    fills_sorted = sorted(fills, key=lambda x: str(x.get("created_at") or ""))

    side_totals: dict[str, dict[str, Any]] = {
        "BUY": {
            "fills": 0,
            "orders": set(),
            "lots": 0,
            "notional": 0.0,
            "commission": 0.0,
            "commission_excl_gst": 0.0,
            "gst": 0.0,
            "realized_pnl": 0.0,
            "cashflow": 0.0,
        },
        "SELL": {
            "fills": 0,
            "orders": set(),
            "lots": 0,
            "notional": 0.0,
            "commission": 0.0,
            "commission_excl_gst": 0.0,
            "gst": 0.0,
            "realized_pnl": 0.0,
            "cashflow": 0.0,
        },
    }
    by_symbol_map: dict[str, dict[str, Any]] = {}
    by_date_map: dict[str, dict[str, Any]] = {}
    role_map: dict[str, dict[str, Any]] = defaultdict(lambda: {"fills": 0, "notional": 0.0, "commission": 0.0})

    fills_ledger: list[dict[str, Any]] = []
    for f in fills_sorted:
        fill_id = str(f.get("id") or "")
        order_id = str(f.get("order_id") or "")
        sym = str(f.get("product_symbol") or "")
        side = str(f.get("side") or "").upper()
        role = str(f.get("role") or "taker").lower()
        lots_raw = _f(f.get("size"), 0.0)
        lots = int(lots_raw) if lots_raw % 1 == 0 else round(lots_raw, 8)
        px = _f(f.get("price"))
        prod = f.get("product") if isinstance(f.get("product"), dict) else {}
        cv = _f(prod.get("contract_value"), _default_contract_value(sym))
        notional = lots_raw * px * cv

        f_meta = f.get("meta_data") if isinstance(f.get("meta_data"), dict) else {}
        ord_obj = order_by_id.get(order_id, {})
        ord_meta = ord_obj.get("meta_data") if isinstance(ord_obj.get("meta_data"), dict) else {}
        sql_match = sql_by_exchange_id.get(order_id)

        c_info = comm_by_fill.get(fill_id)
        comm_total = c_info["total"] if c_info else _f(f.get("commission"), _f(f_meta.get("total_commission_in_settling_asset")))
        comm_base = c_info["without_gst"] if c_info else comm_total
        comm_gst = c_info["gst"] if c_info else 0.0

        total_ord_lots = fill_size_by_order.get(order_id, lots_raw)
        share = (lots_raw / total_ord_lots) if total_ord_lots > 0 else 1.0
        ord_rpnl = _f(ord_meta.get("pnl")) * share
        ord_cashflow = _f(ord_meta.get("cashflow")) * share
        leverage_used = _f(f_meta.get("leverage"), _f(sql_match.get("leverage") if sql_match else None, 1.0))

        utc_str, ist_str = _fmt_iso_utc_and_ist(f.get("created_at"))
        date_key = utc_str[:10] if len(utc_str) >= 10 else "--"
        new_pos = f_meta.get("new_position") if isinstance(f_meta.get("new_position"), dict) else {}

        source_label = sql_match.get("source") if sql_match else "exchange_direct"
        sql_id = sql_match.get("order_detail_id") if sql_match else None

        if side in side_totals:
            st = side_totals[side]
            st["fills"] += 1
            st["orders"].add(order_id)
            st["lots"] += lots
            st["notional"] += notional
            st["commission"] += comm_total
            st["commission_excl_gst"] += comm_base
            st["gst"] += comm_gst
            st["realized_pnl"] += ord_rpnl
            st["cashflow"] += ord_cashflow

        role_map[role]["fills"] += 1
        role_map[role]["notional"] += notional
        role_map[role]["commission"] += comm_total

        sym_rec = by_symbol_map.setdefault(sym, {
            "symbol": sym,
            "contract_value": cv,
            "buy_fills": 0,
            "buy_lots": 0,
            "buy_notional": 0.0,
            "buy_px_lots_sum": 0.0,
            "buy_commission": 0.0,
            "sell_fills": 0,
            "sell_lots": 0,
            "sell_notional": 0.0,
            "sell_px_lots_sum": 0.0,
            "sell_commission": 0.0,
            "realized_pnl": 0.0,
            "cashflow": 0.0,
            "commission_excl_gst": 0.0,
            "gst": 0.0,
            "total_commission": 0.0,
        })
        if side == "BUY":
            sym_rec["buy_fills"] += 1
            sym_rec["buy_lots"] += lots
            sym_rec["buy_notional"] += notional
            sym_rec["buy_px_lots_sum"] += px * lots
            sym_rec["buy_commission"] += comm_total
        else:
            sym_rec["sell_fills"] += 1
            sym_rec["sell_lots"] += lots
            sym_rec["sell_notional"] += notional
            sym_rec["sell_px_lots_sum"] += px * lots
            sym_rec["sell_commission"] += comm_total
        sym_rec["realized_pnl"] += ord_rpnl
        sym_rec["cashflow"] += ord_cashflow
        sym_rec["commission_excl_gst"] += comm_base
        sym_rec["gst"] += comm_gst
        sym_rec["total_commission"] += comm_total

        d_rec = by_date_map.setdefault(date_key, {
            "date_utc": date_key,
            "buy_fills": 0,
            "buy_lots": 0,
            "buy_notional": 0.0,
            "sell_fills": 0,
            "sell_lots": 0,
            "sell_notional": 0.0,
            "realized_pnl": 0.0,
            "commission_excl_gst": 0.0,
            "gst": 0.0,
            "total_commission": 0.0,
            "funding": 0.0,
            "net_pnl_after_fees": 0.0,
        })
        if side == "BUY":
            d_rec["buy_fills"] += 1
            d_rec["buy_lots"] += lots
            d_rec["buy_notional"] += notional
        else:
            d_rec["sell_fills"] += 1
            d_rec["sell_lots"] += lots
            d_rec["sell_notional"] += notional
        d_rec["realized_pnl"] += ord_rpnl
        d_rec["commission_excl_gst"] += comm_base
        d_rec["gst"] += comm_gst
        d_rec["total_commission"] += comm_total

        fills_ledger.append({
            "fill_id": fill_id,
            "order_id": order_id,
            "sql_order_detail_id": sql_id,
            "source": source_label,
            "created_at_utc": utc_str,
            "created_at_ist": ist_str,
            "symbol": sym,
            "side": side,
            "trade_type": "PURCHASE" if side == "BUY" else "SELLING",
            "role": role,
            "order_type": ord_obj.get("order_type") or "market_order",
            "lots": lots,
            "fill_price": round(px, 4),
            "contract_value": cv,
            "notional_usd": round(notional, 4),
            "leverage": leverage_used,
            "commission_excl_gst": round(comm_base, 8),
            "gst": round(comm_gst, 8),
            "total_commission": round(comm_total, 8),
            "effective_fee_pct": round((comm_total / notional) * 100.0, 4) if notional > 0 else 0.0,
            "realized_pnl": round(ord_rpnl, 8),
            "cashflow": round(ord_cashflow, 8),
            "net_pnl": round(ord_rpnl - comm_total, 8),
            "resulting_pos_size": new_pos.get("size"),
            "resulting_pos_margin": round(_f(new_pos.get("margin")), 4) if new_pos.get("margin") is not None else None,
            "client_order_id": ord_obj.get("client_order_id"),
        })

    fills_ledger.reverse()  # newest first

    open_pos_by_sym = {p["symbol"]: p for p in open_positions}
    by_symbol_list: list[dict[str, Any]] = []
    for sym, sr in sorted(by_symbol_map.items()):
        open_p = open_pos_by_sym.get(sym)
        upnl = open_p["unrealized_pnl"] if open_p else 0.0
        buy_avg = round(sr["buy_px_lots_sum"] / sr["buy_lots"], 4) if sr["buy_lots"] > 0 else None
        sell_avg = round(sr["sell_px_lots_sum"] / sr["sell_lots"], 4) if sr["sell_lots"] > 0 else None
        net_lots = sr["buy_lots"] - sr["sell_lots"]
        net_after_comm = sr["realized_pnl"] - sr["total_commission"]
        by_symbol_list.append({
            "symbol": sym,
            "contract_value": sr["contract_value"],
            "buy_fills": sr["buy_fills"],
            "buy_lots": sr["buy_lots"],
            "buy_notional": round(sr["buy_notional"], 4),
            "avg_buy_price": buy_avg,
            "buy_commission": round(sr["buy_commission"], 8),
            "sell_fills": sr["sell_fills"],
            "sell_lots": sr["sell_lots"],
            "sell_notional": round(sr["sell_notional"], 4),
            "avg_sell_price": sell_avg,
            "sell_commission": round(sr["sell_commission"], 8),
            "net_open_lots": net_lots,
            "total_turnover": round(sr["buy_notional"] + sr["sell_notional"], 4),
            "realized_pnl": round(sr["realized_pnl"], 8),
            "unrealized_pnl": round(upnl, 8),
            "commission_excl_gst": round(sr["commission_excl_gst"], 8),
            "gst": round(sr["gst"], 8),
            "total_commission": round(sr["total_commission"], 8),
            "net_pnl_after_brokerage": round(net_after_comm, 8),
            "total_pnl_incl_unrealized": round(net_after_comm + upnl, 8),
        })

    # Include any date that only had funding events
    for dk, f_amt in funding_by_date.items():
        d_rec = by_date_map.setdefault(dk, {
            "date_utc": dk,
            "buy_fills": 0,
            "buy_lots": 0,
            "buy_notional": 0.0,
            "sell_fills": 0,
            "sell_lots": 0,
            "sell_notional": 0.0,
            "realized_pnl": 0.0,
            "commission_excl_gst": 0.0,
            "gst": 0.0,
            "total_commission": 0.0,
            "funding": 0.0,
            "net_pnl_after_fees": 0.0,
        })
        d_rec["funding"] = round(f_amt, 8)

    by_date_list: list[dict[str, Any]] = []
    for dk in sorted(by_date_map.keys(), reverse=True):
        dr = by_date_map[dk]
        net_day = dr["realized_pnl"] - dr["total_commission"] + dr["funding"]
        by_date_list.append({
            "date_utc": dk,
            "buy_fills": dr["buy_fills"],
            "buy_lots": dr["buy_lots"],
            "buy_notional": round(dr["buy_notional"], 4),
            "sell_fills": dr["sell_fills"],
            "sell_lots": dr["sell_lots"],
            "sell_notional": round(dr["sell_notional"], 4),
            "total_turnover": round(dr["buy_notional"] + dr["sell_notional"], 4),
            "realized_pnl": round(dr["realized_pnl"], 8),
            "commission_excl_gst": round(dr["commission_excl_gst"], 8),
            "gst": round(dr["gst"], 8),
            "total_commission": round(dr["total_commission"], 8),
            "funding": round(dr["funding"], 8),
            "net_pnl_after_fees": round(net_day, 8),
        })

    buy_tot = side_totals["BUY"]
    sell_tot = side_totals["SELL"]
    total_turnover = buy_tot["notional"] + sell_tot["notional"]
    fill_brokerage_sum = buy_tot["commission"] + sell_tot["commission"]
    effective_comm_total = total_brokerage_paid if total_brokerage_paid > 0 else fill_brokerage_sum
    effective_comm_base = brokerage_excl_gst if brokerage_excl_gst > 0 else (buy_tot["commission_excl_gst"] + sell_tot["commission_excl_gst"])
    effective_comm_gst = brokerage_gst if brokerage_gst > 0 else (buy_tot["gst"] + sell_tot["gst"])
    total_realized_pnl = buy_tot["realized_pnl"] + sell_tot["realized_pnl"]

    # Wallet balance reconciliation check
    reconciled_closing = opening_balance + net_deposits + realized_cashflow - effective_comm_total + net_funding_paid + other_tx_amount
    reconciliation_diff = closing_balance - reconciled_closing
    net_cash_change = closing_balance - opening_balance
    net_mark_to_market_equity = closing_balance + total_unrealized_pnl
    net_pnl_all_in = (realized_cashflow if wallet_tx_rows else total_realized_pnl) - effective_comm_total + net_funding_paid + total_unrealized_pnl
    return_pct = (net_pnl_all_in / opening_balance * 100.0) if opening_balance > 0 else 0.0

    # 5. Exchange vs SQL OrderDetails Reconciliation
    sql_only_errors = [r for r in sql_orders if str(r.get("order_status") or "").lower() != "placed"]
    exchange_only_orders: list[dict[str, Any]] = []
    for o in orders_hist:
        oid = str(o.get("id") or "")
        if oid and oid not in sql_by_exchange_id:
            om = o.get("meta_data") if isinstance(o.get("meta_data"), dict) else {}
            exchange_only_orders.append({
                "exchange_order_id": oid,
                "created_at_utc": _fmt_iso_utc_and_ist(o.get("created_at"))[0],
                "symbol": o.get("product_symbol"),
                "side": str(o.get("side") or "").upper(),
                "order_type": o.get("order_type"),
                "state": o.get("state"),
                "size": (int(_f(o.get("size"), 0.0)) if _f(o.get("size"), 0.0) % 1 == 0 else round(_f(o.get("size"), 0.0), 8)),
                "average_fill_price": _f(o.get("average_fill_price"), 0.0) if o.get("average_fill_price") else None,
                "paid_commission": round(_f(o.get("paid_commission")), 8),
                "realized_pnl": round(_f(om.get("pnl")), 8),
                "cancellation_reason": o.get("cancellation_reason"),
                "client_order_id": o.get("client_order_id"),
            })

    sql_comm_total = _f((sql_stats.get("order_summary") or {}).get("total_commission"))

    return {
        "asset_symbol": asset,
        "period_start_utc": fills_sorted[0].get("created_at") and _fmt_iso_utc_and_ist(fills_sorted[0].get("created_at"))[0] if fills_sorted else None,
        "period_end_utc": fills_sorted[-1].get("created_at") and _fmt_iso_utc_and_ist(fills_sorted[-1].get("created_at"))[0] if fills_sorted else None,
        "cash_summary": {
            "opening_balance": round(opening_balance, 8),
            "closing_balance": round(closing_balance, 8),
            "available_free_cash": round(available_balance, 8),
            "cash_used_total": round(cash_used_total, 8),
            "position_margin_used": round(position_margin_used, 8),
            "order_margin_used": round(order_margin_used, 8),
            "pending_commission_reserve": round(pending_commission_reserve, 8),
            "cash_utilization_pct": round((cash_used_total / closing_balance) * 100.0, 2) if closing_balance > 0 else 0.0,
            "net_deposits": round(net_deposits, 8),
            "realized_cashflow": round(realized_cashflow, 8),
            "total_brokerage_paid": round(effective_comm_total, 8),
            "brokerage_excl_gst": round(effective_comm_base, 8),
            "brokerage_gst": round(effective_comm_gst, 8),
            "net_funding_paid": round(net_funding_paid, 8),
            "net_cash_change": round(net_cash_change, 8),
            "unrealized_pnl": round(total_unrealized_pnl, 8),
            "open_notional_exposure": round(total_open_notional, 4),
            "net_mark_to_market_equity": round(net_mark_to_market_equity, 8),
            "net_pnl_after_brokerage_and_funding": round(net_pnl_all_in, 8),
            "account_return_pct": round(return_pct, 2),
            "pending_trading_fee_credit": round(pending_fee_credit, 8),
            "trading_fee_credit": round(trading_fee_credit, 8),
            "closing_balance_inr": round(balance_inr, 2),
            "available_balance_inr": round(available_balance_inr, 2),
            "reconciliation_diff": round(reconciliation_diff, 8),
        },
        "purchases_vs_sellings": {
            "purchases": {
                "fills": buy_tot["fills"],
                "orders": len(buy_tot["orders"]),
                "lots": buy_tot["lots"],
                "notional": round(buy_tot["notional"], 4),
                "commission": round(buy_tot["commission"], 8),
                "commission_excl_gst": round(buy_tot["commission_excl_gst"], 8),
                "gst": round(buy_tot["gst"], 8),
                "realized_pnl": round(buy_tot["realized_pnl"], 8),
            },
            "sellings": {
                "fills": sell_tot["fills"],
                "orders": len(sell_tot["orders"]),
                "lots": sell_tot["lots"],
                "notional": round(sell_tot["notional"], 4),
                "commission": round(sell_tot["commission"], 8),
                "commission_excl_gst": round(sell_tot["commission_excl_gst"], 8),
                "gst": round(sell_tot["gst"], 8),
                "realized_pnl": round(sell_tot["realized_pnl"], 8),
            },
            "totals": {
                "fills": len(fills_sorted),
                "orders": exchange_order_stats["closed_filled_orders"],
                "cancelled_orders": exchange_order_stats["cancelled_orders"],
                "lots": buy_tot["lots"] + sell_tot["lots"],
                "total_turnover": round(total_turnover, 4),
                "net_buy_minus_sell_notional": round(buy_tot["notional"] - sell_tot["notional"], 4),
                "realized_pnl": round(total_realized_pnl, 8),
                "total_commission": round(effective_comm_total, 8),
                "net_realized_after_brokerage": round(total_realized_pnl - effective_comm_total, 8),
            },
            "by_symbol": by_symbol_list,
            "by_date": by_date_list,
        },
        "brokerage_report": {
            "total_brokerage_paid": round(effective_comm_total, 8),
            "brokerage_excl_gst": round(effective_comm_base, 8),
            "gst_amount": round(effective_comm_gst, 8),
            "gst_rate_pct": round((effective_comm_gst / effective_comm_base) * 100.0, 2) if effective_comm_base > 0 else 18.0,
            "effective_fee_rate_pct": round((effective_comm_total / total_turnover) * 100.0, 4) if total_turnover > 0 else 0.0,
            "effective_fee_bps": round((effective_comm_total / total_turnover) * 10000.0, 2) if total_turnover > 0 else 0.0,
            "buy_brokerage": round(buy_tot["commission"], 8),
            "sell_brokerage": round(sell_tot["commission"], 8),
            "pending_commission_reserve": round(pending_commission_reserve, 8),
            "pending_trading_fee_credit": round(pending_fee_credit, 8),
            "by_role": {
                k: {
                    "fills": v["fills"],
                    "notional": round(v["notional"], 4),
                    "commission": round(v["commission"], 8),
                }
                for k, v in role_map.items()
            },
        },
        "open_positions": open_positions,
        "fills_ledger": fills_ledger,
        "wallet_transactions": wallet_tx_rows,
        "reconciliation": {
            "exchange_total_orders": exchange_order_stats["total_orders"],
            "exchange_filled_orders": exchange_order_stats["closed_filled_orders"],
            "exchange_cancelled_orders": exchange_order_stats["cancelled_orders"],
            "exchange_total_fills": len(fills_sorted),
            "sql_total_rows": (sql_stats.get("order_summary") or {}).get("total_orders", 0),
            "sql_placed_orders": (sql_stats.get("order_summary") or {}).get("placed_orders", 0),
            "sql_error_orders": len(sql_only_errors),
            "matched_orders_count": len(sql_by_exchange_id),
            "exchange_only_orders_count": len(exchange_only_orders),
            "exchange_only_orders": exchange_only_orders,
            "exchange_commission_total": round(effective_comm_total, 8),
            "sql_commission_total": round(sql_comm_total, 8),
            "commission_gap_exchange_minus_sql": round(effective_comm_total - sql_comm_total, 8),
        },
    }


def build_reports_payload(
    conn: Any,
    delta_service: Any,
    fetch_signals_fn: Any = None,
    fetch_db_close_fn: Any = None,
    force_refresh: bool = False,
) -> dict[str, Any]:
    """
    Assemble complete statistical report & End Report payload combining:
      1. Live Wallet, Cash Used, Margin & Buying Power Matrix (Delta Exchange / Testnet fallback)
      2. End-of-Period Cash Reconciliation, Purchases & Sellings, Brokerage & GST, Open Positions
      3. Exchange Fills, Order History & Wallet Transactions Ledger
      4. SQL Server Order Execution Statistics, Daily/Side Breakdown & Error Audit (dbo.OrderDetails)
      5. Historical Cash Balance Snapshot Trail (dbo.OrderDetails)
      6. 7-Day Market OHLCV Statistics (dbo.BybitKlineOHLCV)
      7. Stored Procedure Signal Analytics (dbo.prGenerateSignal, dbo.Orders, dbo.SignalOrderExecutionLog)
    """
    now_dt_utc = datetime.now(timezone.utc)
    now_utc = now_dt_utc.strftime("%Y-%m-%d %H:%M:%S UTC")
    now_ist = now_dt_utc.astimezone(IST_TZ).strftime("%Y-%m-%d %H:%M:%S IST (+05:30)")

    # 1. SQL Server Order & Market OHLCV Stats + Full Order Ledger
    sql_stats = order_db.fetch_order_and_market_statistics(conn=conn)
    recent_orders = order_db.fetch_recent_order_details(limit=500, conn=conn)

    # 2. Live Delta Exchange Wallet Balances, Positions, History, Fills, Transactions & Buying Power
    client_info = {"base_url": "", "is_testnet": True, "gateway_degraded": False}
    wallet_balances: list[dict[str, Any]] = []
    primary_balance: dict[str, Any] = {
        "asset_symbol": "USD",
        "total_balance": 0.0,
        "available_balance": 0.0,
        "allocated_half_balance": 0.0,
        "locked_margin": 0.0,
        "utilization_pct": 0.0,
        "is_fallback": False,
        "raw_wallet": {},
    }
    buying_power_matrix: list[dict[str, Any]] = []
    active_orders: list[dict[str, Any]] = []
    positions: list[dict[str, Any]] = []
    orders_hist: list[dict[str, Any]] = []
    fills: list[dict[str, Any]] = []
    wallet_txs: list[dict[str, Any]] = []

    if delta_service is not None:
        try:
            client_info = delta_service.get_client_info()
        except Exception:
            pass

        try:
            wallet_balances = delta_service.get_wallet_balances(force_refresh=force_refresh)
            p_bal = delta_service.extract_primary_balance(wallet_balances)
            tot = float(p_bal.get("total_balance") or 0.0)
            avail = float(p_bal.get("available_balance") or 0.0)
            locked = max(0.0, tot - avail)
            util_pct = round((locked / tot) * 100.0, 2) if tot > 0 else 0.0
            raw_w = p_bal.get("raw_wallet") or {}
            primary_balance = {
                "asset_symbol": p_bal.get("asset_symbol", "USD"),
                "total_balance": round(tot, 4),
                "available_balance": round(avail, 4),
                "usd_wallet_balance": round(float(p_bal.get("usd_wallet_balance") or 0.0), 4),
                "net_equity_usd": round(float(p_bal.get("net_equity_usd") or tot), 4),
                "total_balance_inr": round(float(p_bal.get("total_balance_inr") or 0.0), 2),
                "available_balance_inr": round(float(p_bal.get("available_balance_inr") or 0.0), 2),
                "allocated_half_balance": round(tot, 4),
                "locked_margin": round(locked, 4),
                "utilization_pct": util_pct,
                "is_fallback": bool(raw_w.get("is_fallback", False)),
                "gateway_warning": raw_w.get("gateway_warning"),
                "raw_wallet": raw_w,
            }
        except Exception:
            pass

        for sym in ("BTCUSD", "ETHUSD"):
            try:
                fb_px = fetch_db_close_fn(sym) if callable(fetch_db_close_fn) else None
                sz = delta_service.calculate_buy_order_sizing(
                    symbol=sym,
                    order_type="market",
                    balance_divisor=1.0,
                    fallback_price=fb_px,
                )
                lot_px = float(sz.get("lot_price") or 0.0)
                lev = float(sz.get("leverage") or 1.0)
                margin_lot = float(sz.get("margin_per_lot") or (lot_px / lev if lev > 0 else lot_px))
                tot_bal = float(sz.get("total_balance") or 0.0)
                max_full_lots = int(sz.get("calculated_lots") or 0)
                buying_power_matrix.append({
                    "symbol": sym,
                    "product_id": sz.get("product_id"),
                    "market_price": sz.get("market_price"),
                    "price_source": sz.get("price_source"),
                    "contract_value": sz.get("contract_value"),
                    "leverage": lev,
                    "lot_price": sz.get("lot_price"),
                    "margin_per_lot": round(margin_lot, 8),
                    "total_balance": sz.get("total_balance"),
                    "half_balance": sz.get("allocated_balance"),
                    "buying_power": sz.get("buying_power"),
                    "lots_at_half_balance": sz.get("calculated_lots"),
                    "notional_at_half_balance": sz.get("estimated_order_value"),
                    "margin_at_half_balance": sz.get("estimated_margin_required"),
                    "lots_at_full_balance": max_full_lots,
                    "notional_at_full_balance": round(max_full_lots * lot_px, 4),
                    "can_place": sz.get("can_place"),
                })
            except Exception:
                pass

        try:
            raw_open = delta_service.list_active_orders()
            if isinstance(raw_open, list):
                active_orders = raw_open
            elif isinstance(raw_open, dict) and isinstance(raw_open.get("result"), list):
                active_orders = raw_open["result"]
        except Exception:
            active_orders = []

        for fn_name, target in (
            ("list_margined_positions", "positions"),
            ("list_order_history", "orders_hist"),
            ("list_fills", "fills"),
            ("list_wallet_transactions", "wallet_txs"),
        ):
            fn = getattr(delta_service, fn_name, None)
            if callable(fn):
                try:
                    data = fn(force_refresh=force_refresh)
                    if target == "positions":
                        positions = data
                    elif target == "orders_hist":
                        orders_hist = data
                    elif target == "fills":
                        fills = data
                    elif target == "wallet_txs":
                        wallet_txs = data
                except Exception:
                    pass

    # 3. Stored Procedure Signal Analytics (dbo.prGenerateSignal)
    signal_stats: dict[str, Any] = {
        "total_signals": 0,
        "buy_signals": 0,
        "sell_signals": 0,
        "buy_ratio_pct": 0.0,
        "avg_signal_price": 0.0,
        "avg_price_change": 0.0,
        "max_price_change": 0.0,
        "min_price_change": 0.0,
        "total_bucket_qty": 0.0,
    }
    if callable(fetch_signals_fn):
        try:
            sig_payload = fetch_signals_fn(symbol="BTCUSDT", interval="1", days=7, run_auto_trade=False)
            sigs = sig_payload.get("history_signals") or sig_payload.get("signals") or []
            total_s = len(sigs)
            buy_s = sum(1 for s in sigs if str(s.get("side", "")).upper() == "BUY")
            sell_s = sum(1 for s in sigs if str(s.get("side", "")).upper() == "SELL")
            closes = [float(s["close"]) for s in sigs if s.get("close") is not None]
            changes = [float(s["price_change"]) for s in sigs if s.get("price_change") is not None]
            qtys = [float(s["total_qty"]) for s in sigs if s.get("total_qty") is not None]
            signal_stats = {
                "total_signals": total_s,
                "buy_signals": buy_s,
                "sell_signals": sell_s,
                "buy_ratio_pct": round((buy_s / total_s) * 100.0, 2) if total_s > 0 else 0.0,
                "avg_signal_price": round(sum(closes) / len(closes), 2) if closes else 0.0,
                "avg_price_change": round(sum(changes) / len(changes), 4) if changes else 0.0,
                "max_price_change": round(max(changes), 4) if changes else 0.0,
                "min_price_change": round(min(changes), 4) if changes else 0.0,
                "total_bucket_qty": round(sum(qtys), 4) if qtys else 0.0,
            }
        except Exception:
            pass

    end_report = _build_end_report_analytics(
        primary_balance=primary_balance,
        wallet_balances=wallet_balances,
        positions=positions,
        orders_hist=orders_hist,
        fills=fills,
        wallet_txs=wallet_txs,
        sql_orders=recent_orders,
        sql_stats=sql_stats,
    )

    # Strip raw_wallet from public primary_balance if large/unneeded while preserving fields
    pub_primary_balance = {k: v for k, v in primary_balance.items() if k != "raw_wallet"}

    return {
        "status": "success",
        "generated_at_utc": now_utc,
        "generated_at_ist": now_ist,
        "environment": client_info,
        "primary_balance": pub_primary_balance,
        "wallet_balances": wallet_balances,
        "buying_power_matrix": buying_power_matrix,
        "active_orders": active_orders,
        "order_summary": sql_stats["order_summary"],
        "orders_by_symbol": sql_stats["orders_by_symbol"],
        "balance_history": sql_stats["balance_history"],
        "market_ohlcv_stats": sql_stats["market_ohlcv_stats"],
        "sql_purchases_vs_sellings": sql_stats.get("sql_purchases_vs_sellings", {}),
        "sql_daily_summary": sql_stats.get("sql_daily_summary", []),
        "sql_error_breakdown": sql_stats.get("sql_error_breakdown", []),
        "signal_tables_summary": sql_stats.get("signal_tables_summary", {}),
        "signal_stats": signal_stats,
        "orders": recent_orders,
        "end_report": end_report,
    }


REPORTS_HTML_PAGE = r"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>End Report, Cash Used, Purchases &amp; Sellings, Brokerage — Crypto &amp; Delta Exchange</title>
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
      --purple: #a855f7;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      min-height: 100vh;
      display: flex;
      flex-direction: column;
    }
    header {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      padding: 14px 22px;
      background: var(--panel);
      border-bottom: 1px solid var(--border);
      position: sticky;
      top: 0;
      z-index: 20;
    }
    .brand {
      display: flex;
      align-items: center;
      gap: 12px;
      font-weight: 700;
      font-size: 16px;
    }
    .tag {
      font-size: 11px;
      font-weight: 600;
      padding: 3px 9px;
      border-radius: 999px;
      background: rgba(59, 130, 246, 0.16);
      color: #93c5fd;
      border: 1px solid rgba(59, 130, 246, 0.35);
    }
    .tag.warn {
      background: rgba(245, 158, 11, 0.15);
      color: #fde68a;
      border-color: rgba(245, 158, 11, 0.4);
    }
    .tag.ok {
      background: rgba(34, 197, 94, 0.15);
      color: #86efac;
      border-color: rgba(34, 197, 94, 0.4);
    }
    .actions {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 8px;
    }
    button, a.btn, select, input {
      background: var(--panel-2);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 7px;
      padding: 7px 12px;
      font-size: 12px;
      text-decoration: none;
      cursor: pointer;
      display: inline-flex;
      align-items: center;
      gap: 6px;
    }
    button:hover, a.btn:hover, select:hover { border-color: var(--accent); }
    a.btn-back {
      background: rgba(59, 130, 246, 0.18);
      border-color: var(--accent);
      color: #93c5fd;
      font-weight: 600;
    }
    button.btn-export {
      background: rgba(34, 197, 94, 0.16);
      border-color: var(--green);
      color: #86efac;
      font-weight: 600;
    }
    .tabs-bar {
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
      padding: 12px 22px 0 22px;
      border-bottom: 1px solid var(--border);
      background: #0e1420;
    }
    .tab-btn {
      border-radius: 8px 8px 0 0;
      border-bottom: none;
      padding: 9px 16px;
      font-weight: 600;
      font-size: 12px;
      color: var(--muted);
      background: transparent;
    }
    .tab-btn.active {
      background: var(--panel);
      color: #93c5fd;
      border-color: var(--border);
    }
    main {
      padding: 18px 22px 32px 22px;
      display: flex;
      flex-direction: column;
      gap: 18px;
      max-width: 1650px;
      width: 100%;
      margin: 0 auto;
    }
    .kpi-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
      gap: 12px;
    }
    .kpi-card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 14px 16px;
      display: flex;
      flex-direction: column;
      gap: 6px;
    }
    .kpi-card .label {
      font-size: 11px;
      font-weight: 600;
      text-transform: uppercase;
      letter-spacing: 0.4px;
      color: var(--muted);
    }
    .kpi-card .value {
      font-size: 20px;
      font-weight: 700;
      font-variant-numeric: tabular-nums;
    }
    .kpi-card .sub {
      font-size: 11px;
      color: var(--muted);
    }
    .green { color: #4ade80; }
    .red { color: #f87171; }
    .amber { color: #fbbf24; }
    .blue { color: #60a5fa; }

    .section-card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 10px;
      overflow: hidden;
    }
    .section-header {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      padding: 12px 16px;
      background: var(--panel-2);
      border-bottom: 1px solid var(--border);
    }
    .section-header h2 {
      margin: 0;
      font-size: 14px;
      font-weight: 700;
      display: flex;
      align-items: center;
      gap: 8px;
    }
    .filter-bar {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 8px;
    }
    .table-wrap {
      overflow-x: auto;
      max-height: 440px;
      overflow-y: auto;
    }
    table {
      width: 100%;
      border-collapse: collapse;
      font-size: 12px;
      font-variant-numeric: tabular-nums;
    }
    th, td {
      text-align: left;
      padding: 9px 14px;
      border-bottom: 1px solid rgba(36, 48, 71, 0.65);
      white-space: nowrap;
    }
    th {
      background: #101726;
      color: var(--muted);
      font-weight: 600;
      position: sticky;
      top: 0;
      z-index: 2;
    }
    tbody tr:hover {
      background: rgba(59, 130, 246, 0.08);
    }
    .pill {
      display: inline-block;
      padding: 2px 8px;
      border-radius: 999px;
      font-size: 10px;
      font-weight: 700;
    }
    .pill.buy { background: rgba(34, 197, 94, 0.16); color: #86efac; border: 1px solid rgba(34, 197, 94, 0.4); }
    .pill.sell { background: rgba(239, 68, 68, 0.16); color: #fca5a5; border: 1px solid rgba(239, 68, 68, 0.4); }
    .pill.ok { background: rgba(34, 197, 94, 0.14); color: #86efac; }
    .pill.err { background: rgba(239, 68, 68, 0.14); color: #fca5a5; }
    .pill.warn { background: rgba(245, 158, 11, 0.14); color: #fde68a; }
    .two-col {
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 16px;
    }
    @media (max-width: 1100px) {
      .two-col { grid-template-columns: 1fr; }
    }
    .hidden { display: none !important; }
  </style>
</head>
<body>
  <header>
    <div class="brand">
      <span>📊 End Report, Cash Used, Purchases &amp; Sellings &amp; Brokerage Center</span>
      <span id="env-badge" class="tag">TESTNET</span>
      <span id="sync-time" style="font-size:11px;color:var(--muted);font-weight:400;">Loading...</span>
    </div>
    <div class="actions">
      <a href="/" class="btn btn-back">← Live Chart Dashboard</a>
      <label style="display:inline-flex;align-items:center;gap:6px;font-size:12px;color:var(--muted);">
        Leverage:
        <select id="reports-leverage-select" style="color:#fbbf24;font-weight:700;">
          <option value="1">1x</option>
          <option value="2">2x</option>
          <option value="3">3x</option>
          <option value="5">5x</option>
          <option value="10">10x</option>
          <option value="20">20x</option>
          <option value="25">25x</option>
          <option value="50">50x</option>
          <option value="100">100x</option>
        </select>
      </label>
      <button id="refresh-btn">↻ Refresh</button>
      <button id="auto-refresh-btn">Auto-Refresh (10s): ON</button>
      <button id="export-fills-csv-btn" class="btn-export">⬇ Export Fills (Buy/Sell &amp; Brokerage)</button>
      <button id="export-csv-btn" class="btn-export">⬇ Export SQL Ledger CSV</button>
      <button id="export-json-btn">⬇ Export Full End Report JSON</button>
    </div>
  </header>

  <nav class="tabs-bar">
    <button class="tab-btn active" data-tab="all">All Reports Overview</button>
    <button class="tab-btn" data-tab="end-report">🧾 End Report (Cash, Buy/Sell &amp; Brokerage)</button>
    <button class="tab-btn" data-tab="cash">💰 Cash Balance &amp; Lot Sizing</button>
    <button class="tab-btn" data-tab="orders">📑 Order Execution &amp; Ledger</button>
    <button class="tab-btn" data-tab="stats">📈 Market OHLCV &amp; Signal Statistics</button>
  </nav>

  <main>
    <!-- TOP KPI SUMMARY STRIP -->
    <section class="kpi-grid">
      <div class="kpi-card">
        <span class="label">Opening → Closing Cash</span>
        <span id="kpi-total-bal" class="value green">--</span>
        <span id="kpi-avail-bal" class="sub">Opening: -- | Available: --</span>
      </div>
      <div class="kpi-card">
        <span class="label">Cash Used (Locked Margin &amp; Fee)</span>
        <span id="kpi-cash-used" class="value amber">--</span>
        <span id="kpi-util-bal" class="sub">Allocated Bal: --</span>
      </div>
      <div class="kpi-card">
        <span class="label">Purchases (BUY) vs Sellings (SELL)</span>
        <span id="kpi-buy-sell-notional" class="value blue">--</span>
        <span id="kpi-buy-sell" class="sub">Fills &amp; Lots: --</span>
      </div>
      <div class="kpi-card">
        <span class="label">Total Brokerage Paid (+GST)</span>
        <span id="kpi-brokerage" class="value red">--</span>
        <span id="kpi-brokerage-sub" class="sub">Base: -- | GST (18%): --</span>
      </div>
      <div class="kpi-card">
        <span class="label">Net P&amp;L (Realized + Open)</span>
        <span id="kpi-net-pnl" class="value">--</span>
        <span id="kpi-pnl-sub" class="sub">Realized: -- | Unrealized: -- | Funding: --</span>
      </div>
      <div class="kpi-card">
        <span class="label">SQL Ledger Orders &amp; Notional</span>
        <span id="kpi-total-orders" class="value">0</span>
        <span id="kpi-order-rate" class="sub">Placed: 0 | Errors: 0 (100%)</span>
      </div>
    </section>

    <!-- END REPORT SECTION 1: CASH RECONCILIATION & BROKERAGE SUMMARY -->
    <div id="sec-end-summary" class="two-col">
      <section class="section-card">
        <div class="section-header">
          <h2>🧾 End-of-Period Cash Used &amp; Account Reconciliation</h2>
          <span id="recon-badge" class="tag ok">Reconciled: 0.00000000</span>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Cash Accounting Line Item</th>
                <th>Amount (USD)</th>
                <th>Notes / Formula</th>
              </tr>
            </thead>
            <tbody id="end-cash-tbody">
              <tr><td colspan="3" style="color:var(--muted);">Loading cash reconciliation...</td></tr>
            </tbody>
          </table>
        </div>
      </section>

      <section class="section-card">
        <div class="section-header">
          <h2>💸 Brokerage, GST &amp; Fee Credits Breakdown</h2>
          <span id="fee-rate-badge" class="tag">Effective Fee: --</span>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Brokerage / Fee Metric</th>
                <th>Amount (USD)</th>
                <th>Share / Details</th>
              </tr>
            </thead>
            <tbody id="end-brokerage-tbody">
              <tr><td colspan="3" style="color:var(--muted);">Loading brokerage breakdown...</td></tr>
            </tbody>
          </table>
        </div>
      </section>
    </div>

    <!-- END REPORT SECTION 2: PURCHASES & SELLINGS BY SYMBOL + DAILY SUMMARY -->
    <section id="sec-end-buysell" class="section-card">
      <div class="section-header">
        <h2>⚖️ Purchases (BUY) vs Sellings (SELL) &amp; Brokerage by Symbol (Exchange Fills)</h2>
        <span id="buysell-period-tag" class="tag">All Executed Fills</span>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Symbol</th>
              <th>BUY Fills / Lots</th>
              <th>Purchases Notional</th>
              <th>Avg Buy Price</th>
              <th>BUY Brokerage</th>
              <th>SELL Fills / Lots</th>
              <th>Sellings Notional</th>
              <th>Avg Sell Price</th>
              <th>SELL Brokerage</th>
              <th>Net Open Lots</th>
              <th>Realized P&amp;L</th>
              <th>Total Brokerage (Excl GST / GST)</th>
              <th>Net P&amp;L (After Fees)</th>
              <th>Open Unrealized P&amp;L</th>
            </tr>
          </thead>
          <tbody id="end-symbol-buysell-tbody">
            <tr><td colspan="14" style="color:var(--muted);">Loading symbol purchases &amp; sellings...</td></tr>
          </tbody>
        </table>
      </div>
    </section>

    <div id="sec-end-daily-pos" class="two-col">
      <section class="section-card">
        <div class="section-header">
          <h2>📅 Date-Wise Purchases, Sellings, Brokerage &amp; P&amp;L</h2>
          <span style="font-size:11px;color:var(--muted);">Grouped by UTC Date</span>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Date (UTC)</th>
                <th>BUY Lots / Notional</th>
                <th>SELL Lots / Notional</th>
                <th>Turnover</th>
                <th>Realized P&amp;L</th>
                <th>Brokerage (+GST)</th>
                <th>Funding</th>
                <th>Net Day P&amp;L</th>
              </tr>
            </thead>
            <tbody id="end-daily-tbody">
              <tr><td colspan="8" style="color:var(--muted);">Loading daily report...</td></tr>
            </tbody>
          </table>
        </div>
      </section>

      <section class="section-card">
        <div class="section-header">
          <h2>📌 Open Positions &amp; Live Mark-to-Market</h2>
          <span id="open-pos-count" class="tag">0 Open Positions</span>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Symbol</th>
                <th>Side / Lots</th>
                <th>Entry Price</th>
                <th>Mark Price</th>
                <th>Notional</th>
                <th>Margin Used (Lev)</th>
                <th>Unrealized P&amp;L (ROE%)</th>
                <th>Liq / Bankr Price</th>
                <th>Funding</th>
              </tr>
            </thead>
            <tbody id="end-positions-tbody">
              <tr><td colspan="9" style="color:var(--muted);">Loading open positions...</td></tr>
            </tbody>
          </table>
        </div>
      </section>
    </div>

    <!-- END REPORT SECTION 3: EXCHANGE FILLS LEDGER & WALLET TRANSACTIONS -->
    <section id="sec-end-fills" class="section-card">
      <div class="section-header">
        <h2>🧾 Complete Purchases &amp; Sellings Fill Ledger (Exchange Fills + Brokerage &amp; GST)</h2>
        <div class="filter-bar">
          <select id="fill-filter-symbol">
            <option value="ALL">All Symbols</option>
          </select>
          <select id="fill-filter-side">
            <option value="ALL">All (BUY &amp; SELL)</option>
            <option value="BUY">Purchases (BUY)</option>
            <option value="SELL">Sellings (SELL)</option>
          </select>
        </div>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Time (UTC)</th>
              <th>Time (IST)</th>
              <th>Symbol</th>
              <th>Side</th>
              <th>Source / SQL #</th>
              <th>Lots</th>
              <th>Fill Price</th>
              <th>Notional (USD)</th>
              <th>Lev</th>
              <th>Base Brokerage</th>
              <th>GST (18%)</th>
              <th>Total Brokerage</th>
              <th>Fee %</th>
              <th>Realized P&amp;L</th>
              <th>Net P&amp;L</th>
              <th>Order ID</th>
            </tr>
          </thead>
          <tbody id="end-fills-tbody">
            <tr><td colspan="16" style="color:var(--muted);">Loading executed fills...</td></tr>
          </tbody>
        </table>
      </div>
    </section>

    <div id="sec-end-audit" class="two-col">
      <section class="section-card">
        <div class="section-header">
          <h2>📒 Wallet Cashflow, Brokerage &amp; Funding Transactions</h2>
          <span id="wallet-tx-count" class="tag">0 Transactions</span>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Time (UTC)</th>
                <th>Type</th>
                <th>Symbol</th>
                <th>Amount (USD)</th>
                <th>Base / GST</th>
                <th>Balance After</th>
                <th>Details</th>
              </tr>
            </thead>
            <tbody id="end-wtx-tbody">
              <tr><td colspan="7" style="color:var(--muted);">Loading wallet transactions...</td></tr>
            </tbody>
          </table>
        </div>
      </section>

      <section class="section-card">
        <div class="section-header">
          <h2>🔍 SQL vs Exchange Reconciliation &amp; Error Audit</h2>
          <span id="recon-gap-tag" class="tag">Audit</span>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Audit Metric / Discrepancy / Error Code</th>
                <th>Count / Value</th>
                <th>Details</th>
              </tr>
            </thead>
            <tbody id="end-recon-tbody">
              <tr><td colspan="3" style="color:var(--muted);">Loading reconciliation audit...</td></tr>
            </tbody>
          </table>
        </div>
      </section>
    </div>

    <!-- SECTION 1: CASH BALANCE, BUYING POWER & BALANCE HISTORY -->
    <div id="sec-cash" class="two-col">
      <section class="section-card">
        <div class="section-header">
          <h2>💰 Live Wallet Balances &amp; Buying Power Matrix (Balance / 2 Rule)</h2>
          <span id="bal-source-tag" class="tag">Live Delta Wallet</span>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Symbol</th>
                <th>Live Price</th>
                <th>Contract Val</th>
                <th>Leverage</th>
                <th>1 Lot Notional</th>
                <th>Margin / Lot</th>
                <th>Allocated Bal</th>
                <th>Buying Power</th>
                <th>Lots @ Full Bal</th>
                <th>Est. Notional</th>
                <th>Max Lots @ 100%</th>
              </tr>
            </thead>
            <tbody id="buying-power-tbody">
              <tr><td colspan="11" style="color:var(--muted);">Loading live buying power...</td></tr>
            </tbody>
          </table>
        </div>
      </section>

      <section class="section-card">
        <div class="section-header">
          <h2>🏦 Wallet Assets &amp; Active Exchange Orders</h2>
          <span id="active-orders-count" class="tag">0 Active Orders</span>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Asset</th>
                <th>Total Balance</th>
                <th>Available Margin</th>
                <th>Allocated Balance</th>
                <th>Status / Source</th>
              </tr>
            </thead>
            <tbody id="wallet-assets-tbody">
              <tr><td colspan="5" style="color:var(--muted);">Loading wallet assets...</td></tr>
            </tbody>
          </table>
        </div>
      </section>
    </div>

    <!-- CASH BALANCE SNAPSHOT TRAIL -->
    <section id="sec-cash-history" class="section-card">
      <div class="section-header">
        <h2>🕒 Historical Cash Balance &amp; Lot-Sizing Audit Trail (<code>dbo.OrderDetails</code>)</h2>
        <span style="font-size:11px;color:var(--muted);">Captures Total Balance, Allocated Balance, Lot Price &amp; Calculated Lots at each order event</span>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>SQL ID</th>
              <th>Timestamp (UTC)</th>
              <th>Symbol</th>
              <th>Side</th>
              <th>Status</th>
              <th>Asset</th>
              <th>Total Balance</th>
              <th>Available Bal</th>
              <th>Allocated Bal</th>
              <th>Leverage</th>
              <th>Lot Price</th>
              <th>Margin / Lot</th>
              <th>Calc Lots</th>
              <th>Placed Lots</th>
              <th>Est. Order Value</th>
            </tr>
          </thead>
          <tbody id="balance-history-tbody">
            <tr><td colspan="15" style="color:var(--muted);">Loading historical balance trail...</td></tr>
          </tbody>
        </table>
      </div>
    </section>

    <!-- SECTION 2: PER-SYMBOL ORDER STATISTICS & FULL FILTERABLE ORDER LEDGER -->
    <section id="sec-orders-sym" class="section-card">
      <div class="section-header">
        <h2>📊 SQL Server Order Execution Statistics by Symbol (<code>dbo.OrderDetails</code>)</h2>
        <span style="font-size:11px;color:var(--muted);">Aggregated from SQL Server <code>dbo.OrderDetails</code></span>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Symbol</th>
              <th>Total Orders</th>
              <th>Placed</th>
              <th>Errors</th>
              <th>BUY Count</th>
              <th>SELL Count</th>
              <th>Total Placed Lots</th>
              <th>Total Notional (USD)</th>
              <th>Avg Order Price</th>
              <th>Avg Lot Price</th>
              <th>Min / Max Price</th>
              <th>Last Order (UTC)</th>
            </tr>
          </thead>
          <tbody id="symbol-orders-tbody">
            <tr><td colspan="12" style="color:var(--muted);">Loading symbol order statistics...</td></tr>
          </tbody>
        </table>
      </div>
    </section>

    <section id="sec-orders-ledger" class="section-card">
      <div class="section-header">
        <h2>📑 Complete SQL Order Execution Ledger (<code>dbo.OrderDetails</code>)</h2>
        <div class="filter-bar">
          <select id="filter-symbol">
            <option value="ALL">All Symbols</option>
            <option value="BTCUSD">BTCUSD</option>
            <option value="ETHUSD">ETHUSD</option>
          </select>
          <select id="filter-side">
            <option value="ALL">All Sides</option>
            <option value="BUY">BUY Only</option>
            <option value="SELL">SELL Only</option>
          </select>
          <select id="filter-status">
            <option value="ALL">All Statuses</option>
            <option value="placed">Placed Only</option>
            <option value="error">Errors Only</option>
          </select>
          <select id="filter-source">
            <option value="ALL">All Sources</option>
            <option value="manual">Manual</option>
            <option value="auto_signal">Auto-Signal</option>
            <option value="api">API</option>
          </select>
          <input id="filter-search" type="text" placeholder="Search Order ID / Symbol..." />
        </div>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>SQL #</th>
              <th>Time (UTC)</th>
              <th>Source</th>
              <th>Env</th>
              <th>Symbol</th>
              <th>Side</th>
              <th>Type</th>
              <th>Status</th>
              <th>Leverage</th>
              <th>Order Lots</th>
              <th>Order Price</th>
              <th>Lot Price</th>
              <th>Est. Value</th>
              <th>Brokerage Paid</th>
              <th>Total Bal</th>
              <th>Half Bal (Bal/2)</th>
              <th>Exchange Order ID</th>
              <th>State / Error</th>
            </tr>
          </thead>
          <tbody id="orders-ledger-tbody">
            <tr><td colspan="18" style="color:var(--muted);">Loading order ledger...</td></tr>
          </tbody>
        </table>
      </div>
    </section>

    <!-- SECTION 3: MARKET OHLCV & SIGNAL STATISTICAL REPORTS -->
    <div id="sec-stats" class="two-col">
      <section class="section-card">
        <div class="section-header">
          <h2>📈 7-Day Market OHLCV Statistical Report (<code>dbo.BybitKlineOHLCV</code>)</h2>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Symbol</th>
                <th>Candles</th>
                <th>Latest Close</th>
                <th>7D Low</th>
                <th>7D High</th>
                <th>7D Range %</th>
                <th>7D Avg Close</th>
                <th>Volatility (σ)</th>
                <th>7D Volume</th>
                <th>Latest Bar (UTC)</th>
              </tr>
            </thead>
            <tbody id="market-stats-tbody">
              <tr><td colspan="10" style="color:var(--muted);">Loading market OHLCV statistics...</td></tr>
            </tbody>
          </table>
        </div>
      </section>

      <section class="section-card">
        <div class="section-header">
          <h2>⚡ Signal Generation Statistical Report (<code>dbo.prGenerateSignal</code>)</h2>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Metric</th>
                <th>Value</th>
                <th>Description</th>
              </tr>
            </thead>
            <tbody id="signal-stats-tbody">
              <tr><td colspan="3" style="color:var(--muted);">Loading signal statistics...</td></tr>
            </tbody>
          </table>
        </div>
      </section>
    </div>
  </main>

  <script>
    let latestPayload = null;
    let autoRefresh = true;
    let timerId = null;

    function fmtNum(v, decimals = 2) {
      if (v === null || v === undefined || Number.isNaN(Number(v))) return "--";
      return Number(v).toLocaleString(undefined, {
        minimumFractionDigits: decimals,
        maximumFractionDigits: decimals,
      });
    }

    function fmtSigned(v, decimals = 4, suffix = "") {
      if (v === null || v === undefined || Number.isNaN(Number(v))) return "--";
      const n = Number(v);
      const sign = n > 0 ? "+" : (n < 0 ? "-" : "");
      return `${sign}${fmtNum(Math.abs(n), decimals)}${suffix}`;
    }

    function renderReports(data) {
      latestPayload = data;
      document.getElementById("sync-time").textContent = "Last synced: " + (data.generated_at_utc || "--");

      const env = data.environment || {};
      const envBadge = document.getElementById("env-badge");
      envBadge.textContent = env.is_testnet ? (env.gateway_degraded ? "TESTNET (504 FALLBACK)" : "TESTNET") : "LIVE";
      envBadge.className = "tag" + (env.gateway_degraded ? " warn" : "");

      const pb = data.primary_balance || {};
      const os = data.order_summary || {};
      const er = data.end_report || {};
      const cs = er.cash_summary || {};
      const pvs = er.purchases_vs_sellings || {};
      const buyS = pvs.purchases || {};
      const sellS = pvs.sellings || {};
      const totS = pvs.totals || {};
      const brk = er.brokerage_report || {};
      const asset = er.asset_symbol || pb.asset_symbol || "USD";

      // Top KPIs
      const pbInrStr = pb.total_balance_inr != null ? ` (₹${fmtNum(pb.total_balance_inr, 2)} INR)` : "";
      document.getElementById("kpi-total-bal").textContent = `${fmtNum(cs.opening_balance ?? pb.total_balance, 2)} → ${fmtNum(pb.net_equity_usd ?? cs.closing_balance ?? pb.total_balance, 4)} ${asset}${pbInrStr}`;
      document.getElementById("kpi-avail-bal").textContent =
        `Free Cash: ${fmtNum(pb.available_balance ?? cs.available_free_cash, 4)} ${asset} | INR Equity: ₹${fmtNum(pb.total_balance_inr ?? cs.closing_balance_inr, 2)}`;

      document.getElementById("kpi-cash-used").textContent = `${fmtNum(cs.cash_used_total ?? pb.locked_margin, 4)} ${asset}`;
      document.getElementById("kpi-util-bal").textContent =
        `Util: ${fmtNum(cs.cash_utilization_pct ?? pb.utilization_pct, 1)}% | Pos Margin: ${fmtNum(cs.position_margin_used, 2)} | Full Bal: ${fmtNum(pb.allocated_half_balance, 2)}`;

      document.getElementById("kpi-buy-sell-notional").textContent =
        `$${fmtNum(buyS.notional, 2)} / $${fmtNum(sellS.notional, 2)}`;
      document.getElementById("kpi-buy-sell").textContent =
        `BUY: ${buyS.fills ?? 0} fills (${buyS.lots ?? 0} lots) | SELL: ${sellS.fills ?? 0} fills (${sellS.lots ?? 0} lots)`;

      document.getElementById("kpi-brokerage").textContent = `-${fmtNum(brk.total_brokerage_paid ?? os.total_commission, 6)} ${asset}`;
      document.getElementById("kpi-brokerage-sub").textContent =
        `Base: ${fmtNum(brk.brokerage_excl_gst, 4)} | GST: ${fmtNum(brk.gst_amount, 4)} (${fmtNum(brk.effective_fee_bps, 2)} bps)`;

      const netAllIn = Number(cs.net_pnl_after_brokerage_and_funding ?? 0);
      const netEl = document.getElementById("kpi-net-pnl");
      netEl.textContent = `${fmtSigned(netAllIn, 4)} ${asset} (${fmtSigned(cs.account_return_pct, 2)}%)`;
      netEl.className = "value " + (netAllIn >= 0 ? "green" : "red");
      document.getElementById("kpi-pnl-sub").textContent =
        `Realized: ${fmtSigned(cs.realized_cashflow, 4)} | Open: ${fmtSigned(cs.unrealized_pnl, 4)} | Funding: ${fmtSigned(cs.net_funding_paid, 4)}`;

      document.getElementById("kpi-total-orders").textContent = `${os.total_orders ?? 0} (${fmtNum(os.total_notional_value, 2)} ${asset})`;
      document.getElementById("kpi-order-rate").textContent =
        `Placed: ${os.placed_orders ?? 0} | Errors: ${os.error_orders ?? 0} (${fmtNum(os.success_rate_pct, 1)}%)`;

      // End Report: Cash Reconciliation
      const reconDiff = Number(cs.reconciliation_diff ?? 0);
      const reconBadge = document.getElementById("recon-badge");
      reconBadge.textContent = `Recon Diff: ${fmtNum(reconDiff, 8)} ${asset}`;
      reconBadge.className = "tag " + (Math.abs(reconDiff) < 0.0001 ? "ok" : "warn");

      document.getElementById("end-cash-tbody").innerHTML = `
        <tr><td><b>Opening Wallet Cash Balance</b></td><td class="blue"><b>${fmtNum(cs.opening_balance, 8)} ${asset}</b></td><td>Reconstructed initial balance before 1st trade</td></tr>
        <tr><td><b>Realized Trading Cashflow (Gross P&amp;L)</b></td><td class="${(cs.realized_cashflow ?? 0) >= 0 ? 'green' : 'red'}"><b>${fmtSigned(cs.realized_cashflow, 8)} ${asset}</b></td><td>Sum of closed/partial-exit cashflows</td></tr>
        <tr><td><b>Total Brokerage Paid (incl. 18% GST)</b></td><td class="red"><b>-${fmtNum(cs.total_brokerage_paid, 8)} ${asset}</b></td><td>Base: -${fmtNum(cs.brokerage_excl_gst, 6)} | GST: -${fmtNum(cs.brokerage_gst, 6)}</td></tr>
        <tr><td><b>Net Perpetual Funding Fees</b></td><td class="${(cs.net_funding_paid ?? 0) >= 0 ? 'green' : 'red'}"><b>${fmtSigned(cs.net_funding_paid, 8)} ${asset}</b></td><td>8-hourly perpetual funding settlements</td></tr>
        <tr><td><b>Closing Wallet Balance (Cash Equity)</b></td><td class="green"><b>${fmtNum(cs.closing_balance, 8)} ${asset}</b></td><td>INR equiv: ₹${fmtNum(cs.closing_balance_inr, 2)} (Net Δ: ${fmtSigned(cs.net_cash_change, 8)})</td></tr>
        <tr><td><b>Cash Used — Position Margin Locked</b></td><td class="amber"><b>${fmtNum(cs.position_margin_used, 8)} ${asset}</b></td><td>Margin backing open positions</td></tr>
        <tr><td><b>Cash Used — Open Order Margin</b></td><td>${fmtNum(cs.order_margin_used, 8)} ${asset}</td><td>Margin reserved on active limit orders</td></tr>
        <tr><td><b>Cash Used — Pending Commission Reserve</b></td><td>${fmtNum(cs.pending_commission_reserve, 8)} ${asset}</td><td>Reserved exit/entry commission on open positions</td></tr>
        <tr><td><b>Total Cash Used / Blocked Margin</b></td><td class="amber"><b>${fmtNum(cs.cash_used_total, 8)} ${asset}</b></td><td>${fmtNum(cs.cash_utilization_pct, 2)}% of closing wallet balance</td></tr>
        <tr><td><b>Available Free Cash (Unused)</b></td><td class="green"><b>${fmtNum(cs.available_free_cash, 8)} ${asset}</b></td><td>INR equiv: ₹${fmtNum(cs.available_balance_inr, 2)}</td></tr>
        <tr><td><b>Open Unrealized P&amp;L (Mark-to-Market)</b></td><td class="${(cs.unrealized_pnl ?? 0) >= 0 ? 'green' : 'red'}"><b>${fmtSigned(cs.unrealized_pnl, 8)} ${asset}</b></td><td>Exposure: $${fmtNum(cs.open_notional_exposure, 4)}</td></tr>
        <tr><td><b>Net Mark-to-Market Account Equity</b></td><td class="blue"><b>${fmtNum(cs.net_mark_to_market_equity, 8)} ${asset}</b></td><td>All-in Net Return: <b class="${netAllIn >= 0 ? 'green' : 'red'}">${fmtSigned(netAllIn, 6)} (${fmtSigned(cs.account_return_pct, 2)}%)</b></td></tr>
      `;

      // End Report: Brokerage Breakdown
      document.getElementById("fee-rate-badge").textContent =
        `Eff. Rate: ${fmtNum(brk.effective_fee_rate_pct, 4)}% (${fmtNum(brk.effective_fee_bps, 2)} bps)`;
      const byRole = brk.by_role || {};
      const taker = byRole.taker || { fills: 0, notional: 0, commission: 0 };
      const maker = byRole.maker || { fills: 0, notional: 0, commission: 0 };
      document.getElementById("end-brokerage-tbody").innerHTML = `
        <tr><td><b>Total Brokerage Paid (All Fills)</b></td><td class="red"><b>${fmtNum(brk.total_brokerage_paid, 8)} ${asset}</b></td><td>100.0% of trading fees across ${totS.fills ?? 0} fills</td></tr>
        <tr><td><b>Base Brokerage (Excl. GST)</b></td><td>${fmtNum(brk.brokerage_excl_gst, 8)} ${asset}</td><td>Net exchange fee before tax</td></tr>
        <tr><td><b>GST Paid on Brokerage</b></td><td class="amber">${fmtNum(brk.gst_amount, 8)} ${asset}</td><td>${fmtNum(brk.gst_rate_pct, 2)}% GST on base brokerage</td></tr>
        <tr><td><b>Purchases (BUY) Brokerage</b></td><td>${fmtNum(brk.buy_brokerage, 8)} ${asset}</td><td>Across ${buyS.fills ?? 0} BUY fills ($${fmtNum(buyS.notional, 2)} notional)</td></tr>
        <tr><td><b>Sellings (SELL) Brokerage</b></td><td>${fmtNum(brk.sell_brokerage, 8)} ${asset}</td><td>Across ${sellS.fills ?? 0} SELL fills ($${fmtNum(sellS.notional, 2)} notional)</td></tr>
        <tr><td><b>Taker vs Maker Brokerage</b></td><td>${fmtNum(taker.commission, 6)} / ${fmtNum(maker.commission, 6)}</td><td>Taker: ${taker.fills} fills | Maker: ${maker.fills} fills</td></tr>
        <tr><td><b>Total Trading Turnover</b></td><td class="blue"><b>$${fmtNum(totS.total_turnover, 4)}</b></td><td>Eff. brokerage cost: ${fmtNum(brk.effective_fee_rate_pct, 4)}%</td></tr>
        <tr><td><b>Pending Trading Fee Credit</b></td><td class="green">${fmtNum(brk.pending_trading_fee_credit, 8)} ${asset}</td><td>Unvested/pending fee rebate credit</td></tr>
        <tr><td><b>Brokerage Share of Account Drawdown</b></td><td>${fmtNum(cs.net_cash_change ? (Math.abs(brk.total_brokerage_paid) / Math.abs(cs.net_cash_change)) * 100 : 0, 2)}%</td><td>Brokerage impact vs net cash change</td></tr>
      `;

      // End Report: Purchases vs Sellings by Symbol
      const symBS = pvs.by_symbol || [];
      const symBSTbody = document.getElementById("end-symbol-buysell-tbody");
      document.getElementById("buysell-period-tag").textContent =
        er.period_start_utc ? `${er.period_start_utc} → ${er.period_end_utc} UTC` : "All Executed Fills";
      if (!symBS.length) {
        symBSTbody.innerHTML = `<tr><td colspan="14" style="color:var(--muted);">No exchange fills available.</td></tr>`;
      } else {
        symBSTbody.innerHTML = symBS.map(s => `
          <tr>
            <td><b>${s.symbol}</b> <small style="color:var(--muted);">(cv:${s.contract_value})</small></td>
            <td class="green">${s.buy_fills} / <b>${s.buy_lots}</b></td>
            <td class="green"><b>$${fmtNum(s.buy_notional, 4)}</b></td>
            <td>${fmtNum(s.avg_buy_price, 2)}</td>
            <td>${fmtNum(s.buy_commission, 6)}</td>
            <td class="red">${s.sell_fills} / <b>${s.sell_lots}</b></td>
            <td class="red"><b>$${fmtNum(s.sell_notional, 4)}</b></td>
            <td>${fmtNum(s.avg_sell_price, 2)}</td>
            <td>${fmtNum(s.sell_commission, 6)}</td>
            <td class="amber"><b>${s.net_open_lots}</b></td>
            <td class="${s.realized_pnl >= 0 ? 'green' : 'red'}"><b>${fmtSigned(s.realized_pnl, 6)}</b></td>
            <td class="red">-${fmtNum(s.total_commission, 6)} <small style="color:var(--muted);">(${fmtNum(s.commission_excl_gst, 4)} + ${fmtNum(s.gst, 4)})</small></td>
            <td class="${s.net_pnl_after_brokerage >= 0 ? 'green' : 'red'}"><b>${fmtSigned(s.net_pnl_after_brokerage, 6)}</b></td>
            <td class="${s.unrealized_pnl >= 0 ? 'green' : 'red'}">${fmtSigned(s.unrealized_pnl, 6)}</td>
          </tr>
        `).join("") + `
          <tr style="background:#101726;font-weight:700;">
            <td>TOTAL (ALL SYMBOLS)</td>
            <td class="green">${buyS.fills ?? 0} / ${buyS.lots ?? 0}</td>
            <td class="green">$${fmtNum(buyS.notional, 4)}</td>
            <td>--</td>
            <td>${fmtNum(buyS.commission, 6)}</td>
            <td class="red">${sellS.fills ?? 0} / ${sellS.lots ?? 0}</td>
            <td class="red">$${fmtNum(sellS.notional, 4)}</td>
            <td>--</td>
            <td>${fmtNum(sellS.commission, 6)}</td>
            <td class="amber">${(buyS.lots ?? 0) - (sellS.lots ?? 0)}</td>
            <td class="${(totS.realized_pnl ?? 0) >= 0 ? 'green' : 'red'}">${fmtSigned(totS.realized_pnl, 6)}</td>
            <td class="red">-${fmtNum(totS.total_commission, 6)}</td>
            <td class="${(totS.net_realized_after_brokerage ?? 0) >= 0 ? 'green' : 'red'}">${fmtSigned(totS.net_realized_after_brokerage, 6)}</td>
            <td class="${(cs.unrealized_pnl ?? 0) >= 0 ? 'green' : 'red'}">${fmtSigned(cs.unrealized_pnl, 6)}</td>
          </tr>
        `;
      }

      // End Report: Daily Report
      const dailyList = pvs.by_date || [];
      const dailyTbody = document.getElementById("end-daily-tbody");
      if (!dailyList.length) {
        dailyTbody.innerHTML = `<tr><td colspan="8" style="color:var(--muted);">No daily fill activity recorded.</td></tr>`;
      } else {
        dailyTbody.innerHTML = dailyList.map(d => `
          <tr>
            <td><b>${d.date_utc}</b></td>
            <td class="green">${d.buy_lots} lots ($${fmtNum(d.buy_notional, 2)})</td>
            <td class="red">${d.sell_lots} lots ($${fmtNum(d.sell_notional, 2)})</td>
            <td>$${fmtNum(d.total_turnover, 2)}</td>
            <td class="${d.realized_pnl >= 0 ? 'green' : 'red'}">${fmtSigned(d.realized_pnl, 6)}</td>
            <td class="red">-${fmtNum(d.total_commission, 6)} <small style="color:var(--muted);">(GST ${fmtNum(d.gst, 4)})</small></td>
            <td class="${d.funding >= 0 ? 'green' : 'red'}">${fmtSigned(d.funding, 6)}</td>
            <td class="${d.net_pnl_after_fees >= 0 ? 'green' : 'red'}"><b>${fmtSigned(d.net_pnl_after_fees, 6)}</b></td>
          </tr>
        `).join("");
      }

      // End Report: Open Positions
      const posList = er.open_positions || [];
      document.getElementById("open-pos-count").textContent = `${posList.length} Open Position${posList.length === 1 ? "" : "s"}`;
      const posTbody = document.getElementById("end-positions-tbody");
      if (!posList.length) {
        posTbody.innerHTML = `<tr><td colspan="9" style="color:var(--muted);">No open margined positions.</td></tr>`;
      } else {
        posTbody.innerHTML = posList.map(p => `
          <tr>
            <td><b>${p.symbol}</b></td>
            <td><span class="pill ${p.side === 'LONG' ? 'buy' : 'sell'}">${p.side} x${p.size}</span></td>
            <td>${fmtNum(p.entry_price, 2)}</td>
            <td>${fmtNum(p.mark_price, 2)}</td>
            <td>$${fmtNum(p.notional_usd, 4)}</td>
            <td class="amber"><b>${fmtNum(p.margin_used, 4)}</b> (${p.effective_leverage}x)</td>
            <td class="${p.unrealized_pnl >= 0 ? 'green' : 'red'}"><b>${fmtSigned(p.unrealized_pnl, 6)}</b> (${fmtSigned(p.roe_pct, 2)}%)</td>
            <td>${fmtNum(p.liquidation_price, 2)} / ${fmtNum(p.bankruptcy_price, 2)}</td>
            <td class="red">${fmtSigned(p.realized_funding, 6)}</td>
          </tr>
        `).join("");
      }

      // Populate fill symbol filter options dynamically
      const fillSymSel = document.getElementById("fill-filter-symbol");
      const prevFillSym = fillSymSel.value;
      const uniqSyms = Array.from(new Set((er.fills_ledger || []).map(x => x.symbol).filter(Boolean))).sort();
      fillSymSel.innerHTML = `<option value="ALL">All Symbols</option>` + uniqSyms.map(s => `<option value="${s}">${s}</option>`).join("");
      if (uniqSyms.includes(prevFillSym)) fillSymSel.value = prevFillSym;
      renderFilteredFills();

      // Wallet Transactions Ledger
      const wtxList = er.wallet_transactions || [];
      document.getElementById("wallet-tx-count").textContent = `${wtxList.length} Transactions`;
      const wtxTbody = document.getElementById("end-wtx-tbody");
      if (!wtxList.length) {
        wtxTbody.innerHTML = `<tr><td colspan="7" style="color:var(--muted);">No wallet transactions returned.</td></tr>`;
      } else {
        wtxTbody.innerHTML = wtxList.map(w => `
          <tr>
            <td>${w.created_at_utc}</td>
            <td><span class="pill ${w.transaction_type === 'commission' ? 'err' : (w.transaction_type === 'funding' ? 'warn' : 'ok')}">${w.transaction_type}</span></td>
            <td><b>${w.symbol}</b></td>
            <td class="${w.amount >= 0 ? 'green' : 'red'}"><b>${fmtSigned(w.amount, 8)}</b></td>
            <td>${w.base_amount !== null ? `${fmtNum(w.base_amount, 6)} / ${fmtNum(w.gst_amount, 6)}` : '--'}</td>
            <td><b>${fmtNum(w.balance_after, 8)}</b></td>
            <td style="color:var(--muted);">${w.details}</td>
          </tr>
        `).join("");
      }

      // Reconciliation & Error Audit
      const rec = er.reconciliation || {};
      const errList = data.sql_error_breakdown || [];
      const recRows = [
        `<tr><td><b>Exchange Orders (History)</b></td><td><b>${rec.exchange_total_orders ?? 0}</b></td><td>Filled: ${rec.exchange_filled_orders ?? 0} | Cancelled: ${rec.exchange_cancelled_orders ?? 0} | Fills: ${rec.exchange_total_fills ?? 0}</td></tr>`,
        `<tr><td><b>SQL <code>dbo.OrderDetails</code> Rows</b></td><td><b>${rec.sql_total_rows ?? 0}</b></td><td>Placed: ${rec.sql_placed_orders ?? 0} | Failed/Errors: ${rec.sql_error_orders ?? 0}</td></tr>`,
        `<tr><td><b>Matched Exchange ↔ SQL Orders</b></td><td class="green"><b>${rec.matched_orders_count ?? 0}</b></td><td>Exchange-Only (not in SQL): <b class="amber">${rec.exchange_only_orders_count ?? 0}</b></td></tr>`,
        `<tr><td><b>Brokerage: Exchange vs SQL Ledger</b></td><td>${fmtNum(rec.exchange_commission_total, 6)} vs ${fmtNum(rec.sql_commission_total, 6)}</td><td>Difference (Exchange-Only fees): <b class="amber">${fmtNum(rec.commission_gap_exchange_minus_sql, 6)} ${asset}</b></td></tr>`,
      ];
      for (const e of errList) {
        recRows.push(`<tr><td><span class="pill err">SQL ERROR</span> <b>${e.error_code}</b></td><td class="red"><b>${e.count}x</b> (${e.attempted_lots} lots)</td><td>Attempted Notional: $${fmtNum(e.attempted_notional, 2)}</td></tr>`);
      }
      for (const eo of (rec.exchange_only_orders || [])) {
        recRows.push(`<tr><td><span class="pill warn">EXCHANGE ONLY</span> <b>${eo.symbol} ${eo.side}</b> (${eo.created_at_utc})</td><td>x${eo.size} (${eo.state})</td><td>ID ${eo.exchange_order_id} | Comm: ${fmtNum(eo.paid_commission, 6)} | P&amp;L: ${fmtSigned(eo.realized_pnl, 4)}${eo.cancellation_reason ? ' | ' + eo.cancellation_reason : ''}</td></tr>`);
      }
      document.getElementById("end-recon-tbody").innerHTML = recRows.join("");
      document.getElementById("recon-gap-tag").textContent = `${rec.matched_orders_count ?? 0} Matched / ${rec.exchange_only_orders_count ?? 0} Ex-Only`;

      // Buying Power Matrix
      const bpTbody = document.getElementById("buying-power-tbody");
      const bpList = data.buying_power_matrix || [];
      if (bpList.length && bpList[0].leverage) {
        const levSel = document.getElementById("reports-leverage-select");
        if (levSel) {
          const curLev = String(Math.round(Number(bpList[0].leverage)));
          if (!Array.from(levSel.options).some(o => o.value === curLev)) {
            const opt = document.createElement("option");
            opt.value = curLev;
            opt.textContent = curLev + "x";
            levSel.appendChild(opt);
          }
          levSel.value = curLev;
        }
      }
      if (!bpList.length) {
        bpTbody.innerHTML = `<tr><td colspan="11" style="color:var(--muted);">No buying power rows available.</td></tr>`;
      } else {
        bpTbody.innerHTML = bpList.map(r => `
          <tr>
            <td><b>${r.symbol}</b> <small style="color:var(--muted);">(#${r.product_id || "--"})</small></td>
            <td>${fmtNum(r.market_price, 2)} <small style="color:var(--muted);">(${r.price_source || "live"})</small></td>
            <td>${r.contract_value}</td>
            <td class="amber"><b>${r.leverage ?? 1}x</b></td>
            <td>${fmtNum(r.lot_price, 4)} ${asset}</td>
            <td class="amber"><b>${fmtNum(r.margin_per_lot, 4)} ${asset}</b></td>
            <td class="blue"><b>${fmtNum(r.half_balance, 4)} ${asset}</b></td>
            <td class="blue">${fmtNum(r.buying_power ?? (r.half_balance * (r.leverage || 1)), 4)} ${asset}</td>
            <td class="green"><b>${r.lots_at_half_balance} lots</b></td>
            <td>${fmtNum(r.notional_at_half_balance, 4)} ${asset}</td>
            <td>${r.lots_at_full_balance} lots (${fmtNum(r.notional_at_full_balance, 2)} ${asset})</td>
          </tr>
        `).join("");
      }

      // Wallet Assets
      const waTbody = document.getElementById("wallet-assets-tbody");
      const wList = data.wallet_balances || [];
      const balTag = document.getElementById("bal-source-tag");
      balTag.textContent = pb.is_fallback ? "Testnet 504 Fallback Balance" : "Live Delta Wallet";
      balTag.className = "tag" + (pb.is_fallback ? " warn" : "");
      document.getElementById("active-orders-count").textContent = `${(data.active_orders || []).length} Active Orders`;

      if (!wList.length) {
        waTbody.innerHTML = `<tr><td colspan="5" style="color:var(--muted);">No wallet assets returned.</td></tr>`;
      } else {
        const sortedW = [...wList].sort((a, b) => Number(b.balance ?? 0) - Number(a.balance ?? 0));
        waTbody.innerHTML = sortedW.map(w => {
          const sym = w.asset_symbol || w.asset || "USD";
          const tot = Number(w.balance ?? w.available_balance ?? 0);
          const av = Number(w.available_balance ?? tot);
          const dec = (tot > 0 && tot < 0.001) ? 8 : 4;
          const inrNote = w.balance_inr && Number(w.balance_inr) > 0 && sym !== "INR" ? ` (₹${fmtNum(w.balance_inr, 2)})` : "";
          return `
            <tr>
              <td><b>${sym}</b></td>
              <td class="green"><b>${fmtNum(tot, dec)}${inrNote}</b></td>
              <td>${fmtNum(av, dec)}</td>
              <td class="blue">${fmtNum(tot / 2, dec)}</td>
              <td>${w.is_fallback ? '<span class="pill err">Testnet 504 Fallback</span>' : '<span class="pill ok">Live Wallet</span>'}</td>
            </tr>
          `;
        }).join("");
      }

      // Historical Cash Balance Trail
      const bhTbody = document.getElementById("balance-history-tbody");
      const bhList = data.balance_history || [];
      if (!bhList.length) {
        bhTbody.innerHTML = `<tr><td colspan="15" style="color:var(--muted);">No balance snapshots recorded in dbo.OrderDetails yet.</td></tr>`;
      } else {
        bhTbody.innerHTML = bhList.map(b => `
          <tr>
            <td>#${b.order_detail_id}</td>
            <td>${b.created_at_utc || "--"}</td>
            <td><b>${b.symbol}</b></td>
            <td><span class="pill ${b.side === 'SELL' ? 'sell' : 'buy'}">${b.side}</span></td>
            <td><span class="pill ${b.status === 'placed' ? 'ok' : 'err'}">${b.status}</span></td>
            <td>${b.asset}</td>
            <td>${fmtNum(b.total_balance, 4)}</td>
            <td>${fmtNum(b.available_balance, 4)}</td>
            <td class="blue"><b>${fmtNum(b.allocated_balance, 4)}</b></td>
            <td class="amber"><b>${b.leverage ?? 1}x</b></td>
            <td>${fmtNum(b.lot_price, 4)}</td>
            <td>${fmtNum(b.margin_per_lot, 4)}</td>
            <td>${b.calculated_lots ?? "--"}</td>
            <td><b>${b.order_lots}</b></td>
            <td>${fmtNum(b.estimated_order_value, 4)}</td>
          </tr>
        `).join("");
      }

      // Per-Symbol Order Breakdown
      const symTbody = document.getElementById("symbol-orders-tbody");
      const symList = data.orders_by_symbol || [];
      if (!symList.length) {
        symTbody.innerHTML = `<tr><td colspan="12" style="color:var(--muted);">No orders recorded in dbo.OrderDetails yet.</td></tr>`;
      } else {
        symTbody.innerHTML = symList.map(s => `
          <tr>
            <td><b>${s.symbol}</b></td>
            <td><b>${s.total_orders}</b></td>
            <td class="green">${s.placed_orders}</td>
            <td class="red">${s.error_orders}</td>
            <td class="green">${s.buy_count}</td>
            <td class="red">${s.sell_count}</td>
            <td class="amber"><b>${s.total_lots}</b></td>
            <td><b>${fmtNum(s.total_notional, 4)}</b></td>
            <td>${fmtNum(s.avg_order_price, 2)}</td>
            <td>${fmtNum(s.avg_lot_price, 4)}</td>
            <td>${fmtNum(s.min_order_price, 2)} / ${fmtNum(s.max_order_price, 2)}</td>
            <td>${s.last_order_utc || "--"}</td>
          </tr>
        `).join("");
      }

      // Market OHLCV Stats
      const mktTbody = document.getElementById("market-stats-tbody");
      const mktList = data.market_ohlcv_stats || [];
      if (!mktList.length) {
        mktTbody.innerHTML = `<tr><td colspan="10" style="color:var(--muted);">No OHLCV rows found in dbo.BybitKlineOHLCV.</td></tr>`;
      } else {
        mktTbody.innerHTML = mktList.map(m => `
          <tr>
            <td><b>${m.symbol}</b></td>
            <td>${m.candle_count.toLocaleString()}</td>
            <td class="green"><b>${fmtNum(m.latest_close, 2)}</b></td>
            <td>${fmtNum(m.period_low, 2)}</td>
            <td>${fmtNum(m.period_high, 2)}</td>
            <td class="amber">${fmtNum(m.range_pct, 2)}%</td>
            <td>${fmtNum(m.avg_close, 2)}</td>
            <td>${fmtNum(m.volatility_std, 2)}</td>
            <td>${fmtNum(m.total_volume, 2)}</td>
            <td>${m.latest_candle_utc || "--"}</td>
          </tr>
        `).join("");
      }

      // Signal Stats
      const sig = data.signal_stats || {};
      const sigTbody = document.getElementById("signal-stats-tbody");
      sigTbody.innerHTML = `
        <tr><td><b>Total Signals Generated</b></td><td><b>${sig.total_signals ?? 0}</b></td><td>Total signals from <code>dbo.prGenerateSignal</code></td></tr>
        <tr><td><b>BUY Signals</b></td><td class="green"><b>${sig.buy_signals ?? 0} (${fmtNum(sig.buy_ratio_pct, 1)}%)</b></td><td>Upward momentum triggers</td></tr>
        <tr><td><b>SELL Signals</b></td><td class="red"><b>${sig.sell_signals ?? 0}</b></td><td>Downward momentum triggers</td></tr>
        <tr><td><b>Average Signal Price</b></td><td>${fmtNum(sig.avg_signal_price, 2)}</td><td>Mean candle close across triggered signals</td></tr>
        <tr><td><b>Average 3s Bucket Price Δ</b></td><td>${fmtNum(sig.avg_price_change, 4)}</td><td>Mean 3-second bucket price delta</td></tr>
        <tr><td><b>Min / Max Bucket Price Δ</b></td><td>${fmtNum(sig.min_price_change, 4)} / ${fmtNum(sig.max_price_change, 4)}</td><td>Extreme 3-second bucket price movements</td></tr>
        <tr><td><b>Total Signal Bucket Volume</b></td><td>${fmtNum(sig.total_bucket_qty, 4)}</td><td>Cumulative trade quantity in signal buckets</td></tr>
      `;

      renderFilteredLedger();
    }

    function renderFilteredFills() {
      if (!latestPayload) return;
      const symF = document.getElementById("fill-filter-symbol").value;
      const sideF = document.getElementById("fill-filter-side").value;
      const rows = ((latestPayload.end_report || {}).fills_ledger || []).filter(r => {
        if (symF !== "ALL" && r.symbol !== symF) return false;
        if (sideF !== "ALL" && r.side !== sideF) return false;
        return true;
      });
      const tbody = document.getElementById("end-fills-tbody");
      if (!rows.length) {
        tbody.innerHTML = `<tr><td colspan="16" style="color:var(--muted);">No matching fills found.</td></tr>`;
        return;
      }
      tbody.innerHTML = rows.map(r => `
        <tr>
          <td>${r.created_at_utc}</td>
          <td style="color:var(--muted);">${r.created_at_ist}</td>
          <td><b>${r.symbol}</b></td>
          <td><span class="pill ${r.side === 'SELL' ? 'sell' : 'buy'}">${r.side}</span></td>
          <td>${r.source}${r.sql_order_detail_id ? ` (#${r.sql_order_detail_id})` : ''}</td>
          <td><b>${r.lots}</b></td>
          <td>${fmtNum(r.fill_price, 2)}</td>
          <td><b>$${fmtNum(r.notional_usd, 4)}</b></td>
          <td class="amber">${r.leverage}x</td>
          <td>${fmtNum(r.commission_excl_gst, 6)}</td>
          <td>${fmtNum(r.gst, 6)}</td>
          <td class="red"><b>-${fmtNum(r.total_commission, 6)}</b></td>
          <td>${fmtNum(r.effective_fee_pct, 4)}%</td>
          <td class="${r.realized_pnl >= 0 ? 'green' : 'red'}">${fmtSigned(r.realized_pnl, 6)}</td>
          <td class="${r.net_pnl >= 0 ? 'green' : 'red'}"><b>${fmtSigned(r.net_pnl, 6)}</b></td>
          <td>${r.order_id}</td>
        </tr>
      `).join("");
    }

    function renderFilteredLedger() {
      if (!latestPayload) return;
      const symF = document.getElementById("filter-symbol").value;
      const sideF = document.getElementById("filter-side").value;
      const statusF = document.getElementById("filter-status").value;
      const srcF = document.getElementById("filter-source").value;
      const q = document.getElementById("filter-search").value.trim().toLowerCase();

      const rows = (latestPayload.orders || []).filter(r => {
        if (symF !== "ALL" && r.delta_symbol !== symF) return false;
        if (sideF !== "ALL" && r.side !== sideF) return false;
        if (statusF !== "ALL" && r.order_status !== statusF) return false;
        if (srcF !== "ALL" && r.source !== srcF) return false;
        if (q) {
          const hay = `${r.order_detail_id} ${r.delta_symbol} ${r.exchange_order_id || ""} ${r.client_order_id || ""} ${r.exchange_state || ""}`.toLowerCase();
          if (!hay.includes(q)) return false;
        }
        return true;
      });

      const tbody = document.getElementById("orders-ledger-tbody");
      if (!rows.length) {
        tbody.innerHTML = `<tr><td colspan="18" style="color:var(--muted);">No matching orders in dbo.OrderDetails.</td></tr>`;
        return;
      }
      tbody.innerHTML = rows.map(r => `
        <tr>
          <td><b>#${r.order_detail_id}</b></td>
          <td>${r.created_at_utc || "--"}</td>
          <td>${r.source}</td>
          <td>${r.environment}</td>
          <td><b>${r.delta_symbol}</b></td>
          <td><span class="pill ${r.side === 'SELL' ? 'sell' : 'buy'}">${r.side}</span></td>
          <td>${r.order_type}</td>
          <td><span class="pill ${r.order_status === 'placed' ? 'ok' : 'err'}">${r.order_status}</span></td>
          <td class="amber"><b>${r.leverage ?? 1}x</b></td>
          <td><b>${r.order_lots}</b> <small style="color:var(--muted);">(calc:${r.calculated_lots ?? "--"})</small></td>
          <td>${fmtNum(r.order_price, 2)}</td>
          <td>${fmtNum(r.lot_price, 4)}</td>
          <td><b>${fmtNum(r.estimated_order_value, 4)}</b></td>
          <td class="red">${r.paid_commission !== null && r.paid_commission !== undefined ? fmtNum(r.paid_commission, 6) : "--"}</td>
          <td>${fmtNum(r.total_balance, 4)}</td>
          <td class="blue">${fmtNum(r.allocated_balance, 4)}</td>
          <td>${r.exchange_order_id || "--"}</td>
          <td>${r.error_message ? `<span class="red">${r.error_message.slice(0, 42)}</span>` : (r.exchange_state || "OK")}</td>
        </tr>
      `).join("");
    }

    async function loadReports() {
      try {
        const res = await fetch("/api/reports/summary", { cache: "no-store" });
        const data = await res.json();
        if (!res.ok || data.error) throw new Error(data.error || ("HTTP " + res.status));
        renderReports(data);
      } catch (err) {
        document.getElementById("sync-time").textContent = "Error: " + err.message;
      }
    }

    function downloadBlob(content, filename, mimeType) {
      const blob = new Blob([content], { type: mimeType });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = filename;
      a.click();
      URL.revokeObjectURL(url);
    }

    function exportFillsCsv() {
      const fills = ((latestPayload || {}).end_report || {}).fills_ledger || [];
      if (!fills.length) {
        alert("No exchange fill records available to export yet.");
        return;
      }
      const headers = [
        "FillId","OrderId","SqlOrderDetailId","Source","CreatedAtUtc","CreatedAtIst",
        "Symbol","Side","TradeType","Role","OrderType","Lots","FillPrice","ContractValue",
        "NotionalUsd","Leverage","BaseBrokerageExclGst","Gst18Pct","TotalBrokerage",
        "EffectiveFeePct","RealizedPnl","Cashflow","NetPnl","ResultingPosSize","ClientOrderId"
      ];
      const csvRows = [headers.join(",")];
      for (const r of fills) {
        csvRows.push([
          r.fill_id, r.order_id, r.sql_order_detail_id ?? "", r.source, r.created_at_utc, r.created_at_ist,
          r.symbol, r.side, r.trade_type, r.role, r.order_type, r.lots, r.fill_price, r.contract_value,
          r.notional_usd, r.leverage, r.commission_excl_gst, r.gst, r.total_commission,
          r.effective_fee_pct, r.realized_pnl, r.cashflow, r.net_pnl, r.resulting_pos_size ?? "",
          `"${String(r.client_order_id || "").replace(/"/g, '""')}"`
        ].join(","));
      }
      downloadBlob(
        csvRows.join("\n"),
        `end_report_fills_brokerage_${new Date().toISOString().slice(0,19).replace(/[:T]/g,"-")}.csv`,
        "text/csv;charset=utf-8;"
      );
    }

    function exportLedgerCsv() {
      if (!latestPayload || !latestPayload.orders || !latestPayload.orders.length) {
        alert("No order records available to export yet.");
        return;
      }
      const headers = [
        "OrderDetailId","CreatedAtUtc","Source","Environment","DeltaSymbol","Side","OrderType",
        "OrderStatus","Leverage","OrderLots","CalculatedLots","OrderPrice","LotPrice","MarginPerLot",
        "EstimatedOrderValue","EstimatedMarginRequired","PaidCommission","TotalBalance","AvailableBalance",
        "AllocatedBalance","ExchangeOrderId","ExchangeState","ErrorMessage"
      ];
      const csvRows = [headers.join(",")];
      for (const r of latestPayload.orders) {
        const vals = [
          r.order_detail_id, r.created_at_utc, r.source, r.environment, r.delta_symbol, r.side, r.order_type,
          r.order_status, r.leverage ?? 1, r.order_lots, r.calculated_lots ?? "", r.order_price ?? "",
          r.lot_price ?? "", r.margin_per_lot ?? "", r.estimated_order_value ?? "",
          r.estimated_margin_required ?? "", r.paid_commission ?? "", r.total_balance ?? "", r.available_balance ?? "",
          r.allocated_balance ?? "", r.exchange_order_id ?? "", r.exchange_state ?? "",
          `"${String(r.error_message || "").replace(/"/g, '""')}"`
        ];
        csvRows.push(vals.join(","));
      }
      downloadBlob(
        csvRows.join("\n"),
        `order_details_report_${new Date().toISOString().slice(0,19).replace(/[:T]/g,"-")}.csv`,
        "text/csv;charset=utf-8;"
      );
    }

    function exportFullJson() {
      if (!latestPayload) {
        alert("Report data not loaded yet.");
        return;
      }
      downloadBlob(
        JSON.stringify(latestPayload, null, 2),
        `end_report_${new Date().toISOString().slice(0,19).replace(/[:T]/g,"-")}.json`,
        "application/json;charset=utf-8;"
      );
    }

    // Tab switching
    document.querySelectorAll(".tab-btn").forEach(btn => {
      btn.addEventListener("click", () => {
        document.querySelectorAll(".tab-btn").forEach(b => b.classList.remove("active"));
        btn.classList.add("active");
        const tab = btn.dataset.tab;
        const showEnd = tab === "all" || tab === "end-report";
        const showCash = tab === "all" || tab === "cash";
        const showOrders = tab === "all" || tab === "orders";
        const showStats = tab === "all" || tab === "stats";
        ["sec-end-summary", "sec-end-buysell", "sec-end-daily-pos", "sec-end-fills", "sec-end-audit"].forEach(id => {
          document.getElementById(id).classList.toggle("hidden", !showEnd);
        });
        document.getElementById("sec-cash").classList.toggle("hidden", !showCash);
        document.getElementById("sec-cash-history").classList.toggle("hidden", !showCash);
        document.getElementById("sec-orders-sym").classList.toggle("hidden", !showOrders);
        document.getElementById("sec-orders-ledger").classList.toggle("hidden", !showOrders);
        document.getElementById("sec-stats").classList.toggle("hidden", !showStats);
      });
    });

    ["fill-filter-symbol", "fill-filter-side"].forEach(id => {
      document.getElementById(id).addEventListener("change", renderFilteredFills);
    });
    ["filter-symbol", "filter-side", "filter-status", "filter-source"].forEach(id => {
      document.getElementById(id).addEventListener("change", renderFilteredLedger);
    });
    document.getElementById("filter-search").addEventListener("input", renderFilteredLedger);
    document.getElementById("refresh-btn").addEventListener("click", loadReports);
    document.getElementById("export-fills-csv-btn").addEventListener("click", exportFillsCsv);
    document.getElementById("export-csv-btn").addEventListener("click", exportLedgerCsv);
    document.getElementById("export-json-btn").addEventListener("click", exportFullJson);
    document.getElementById("auto-refresh-btn").addEventListener("click", (ev) => {
      autoRefresh = !autoRefresh;
      ev.target.textContent = `Auto-Refresh (10s): ${autoRefresh ? "ON" : "OFF"}`;
    });

    document.getElementById("reports-leverage-select").addEventListener("change", async (ev) => {
      const lev = Number(ev.target.value) || 1;
      try {
        await fetch("/api/delta/leverage", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ leverage: lev, sync_exchange: true }),
        });
      } catch {}
      loadReports();
    });

    loadReports();
    timerId = setInterval(() => {
      if (autoRefresh) loadReports();
    }, 10000);
  </script>
</body>
</html>
"""
