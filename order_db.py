"""
SQL Server persistence for Delta Exchange order execution details (dbo.OrderDetails).
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Any

import pyodbc

SQL_CONN_STR = os.getenv(
    "CRYPTO_SQL_CONN_STR",
    (
        "DRIVER={ODBC Driver 17 for SQL Server};"
        "SERVER=localhost;"
        "DATABASE=Crypto;"
        "Trusted_Connection=yes;"
    ),
)

CREATE_ORDER_DETAILS_SQL = """
IF OBJECT_ID('dbo.OrderDetails', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.OrderDetails (
        OrderDetailId           BIGINT IDENTITY(1,1) NOT NULL PRIMARY KEY,
        CreatedAtUtc            DATETIME2(3) NOT NULL CONSTRAINT DF_OrderDetails_CreatedAtUtc DEFAULT SYSUTCDATETIME(),
        Source                  NVARCHAR(32) NOT NULL,
        Environment             NVARCHAR(16) NOT NULL,
        BaseUrl                 NVARCHAR(255) NULL,
        ChartSymbol             NVARCHAR(32) NULL,
        DeltaSymbol             NVARCHAR(32) NOT NULL,
        ProductId               INT NULL,
        Side                    NVARCHAR(10) NOT NULL,
        OrderType               NVARCHAR(20) NOT NULL,
        OrderStatus             NVARCHAR(32) NOT NULL,
        ExchangeOrderId         NVARCHAR(64) NULL,
        ClientOrderId           NVARCHAR(64) NULL,
        ExchangeState           NVARCHAR(32) NULL,
        BalanceAsset            NVARCHAR(20) NULL,
        TotalBalance            DECIMAL(18, 8) NULL,
        AvailableBalance        DECIMAL(18, 8) NULL,
        BalanceDivisor          DECIMAL(10, 4) NULL,
        AllocatedBalance        DECIMAL(18, 8) NULL,
        Leverage                DECIMAL(10, 2) NULL,
        MarketPrice             DECIMAL(18, 8) NULL,
        PriceSource             NVARCHAR(40) NULL,
        ContractValue           DECIMAL(18, 8) NULL,
        LotPrice                DECIMAL(18, 8) NULL,
        MarginPerLot            DECIMAL(18, 8) NULL,
        RequestedLots           INT NULL,
        CalculatedLots          INT NULL,
        OrderLots               INT NOT NULL,
        OrderPrice              DECIMAL(18, 8) NULL,
        EstimatedOrderValue     DECIMAL(18, 8) NULL,
        EstimatedMarginRequired DECIMAL(18, 8) NULL,
        LimitPrice              DECIMAL(18, 8) NULL,
        AverageFillPrice        DECIMAL(18, 8) NULL,
        UnfilledSize            INT NULL,
        PaidCommission          DECIMAL(18, 8) NULL,
        TimeInForce             NVARCHAR(20) NULL,
        ExchangeCreatedAt       NVARCHAR(64) NULL,
        SignalTimeUtc           DATETIME2(3) NULL,
        SignalPrice             DECIMAL(18, 8) NULL,
        ErrorMessage            NVARCHAR(MAX) NULL,
        RawOrderResponseJson    NVARCHAR(MAX) NULL,
        RawBalanceSnapshotJson  NVARCHAR(MAX) NULL
    );

    CREATE INDEX IX_OrderDetails_CreatedAtUtc
        ON dbo.OrderDetails (CreatedAtUtc DESC);

    CREATE INDEX IX_OrderDetails_DeltaSymbol_CreatedAtUtc
        ON dbo.OrderDetails (DeltaSymbol, CreatedAtUtc DESC);
END;

IF COL_LENGTH('dbo.OrderDetails', 'Leverage') IS NULL
    ALTER TABLE dbo.OrderDetails ADD Leverage DECIMAL(10, 2) NULL;

IF COL_LENGTH('dbo.OrderDetails', 'MarginPerLot') IS NULL
    ALTER TABLE dbo.OrderDetails ADD MarginPerLot DECIMAL(18, 8) NULL;

IF COL_LENGTH('dbo.OrderDetails', 'EstimatedMarginRequired') IS NULL
    ALTER TABLE dbo.OrderDetails ADD EstimatedMarginRequired DECIMAL(18, 8) NULL;
"""

CREATE_AUTO_TRADE_SETTINGS_SQL = """
IF OBJECT_ID('dbo.AutoTradeSettings', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.AutoTradeSettings (
        SettingId            INT NOT NULL PRIMARY KEY,
        AutoSellAfterBuy     BIT NOT NULL CONSTRAINT DF_AutoTradeSettings_AutoSellAfterBuy DEFAULT (0),
        AutoSellEnabledAtUtc DATETIME2(3) NULL,
        UpdatedAtUtc         DATETIME2(3) NOT NULL CONSTRAINT DF_AutoTradeSettings_UpdatedAtUtc DEFAULT SYSUTCDATETIME()
    );
END;

IF NOT EXISTS (SELECT 1 FROM dbo.AutoTradeSettings WHERE SettingId = 1)
BEGIN
    INSERT INTO dbo.AutoTradeSettings (SettingId, AutoSellAfterBuy, AutoSellEnabledAtUtc, UpdatedAtUtc)
    VALUES (1, 0, NULL, SYSUTCDATETIME());
END;
"""

INSERT_ORDER_DETAIL_SQL = """
INSERT INTO dbo.OrderDetails (
    CreatedAtUtc,
    Source,
    Environment,
    BaseUrl,
    ChartSymbol,
    DeltaSymbol,
    ProductId,
    Side,
    OrderType,
    OrderStatus,
    ExchangeOrderId,
    ClientOrderId,
    ExchangeState,
    BalanceAsset,
    TotalBalance,
    AvailableBalance,
    BalanceDivisor,
    AllocatedBalance,
    Leverage,
    MarketPrice,
    PriceSource,
    ContractValue,
    LotPrice,
    MarginPerLot,
    RequestedLots,
    CalculatedLots,
    OrderLots,
    OrderPrice,
    EstimatedOrderValue,
    EstimatedMarginRequired,
    LimitPrice,
    AverageFillPrice,
    UnfilledSize,
    PaidCommission,
    TimeInForce,
    ExchangeCreatedAt,
    SignalTimeUtc,
    SignalPrice,
    ErrorMessage,
    RawOrderResponseJson,
    RawBalanceSnapshotJson
)
OUTPUT INSERTED.OrderDetailId
VALUES (
    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
    ?
);
"""


def _to_float_or_none(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _to_int_or_none(val: Any) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return None


def _to_str_or_none(val: Any, max_len: int | None = None) -> str | None:
    if val is None:
        return None
    text = str(val)
    return text[:max_len] if max_len is not None else text


def _to_json_or_none(val: Any) -> str | None:
    if val is None:
        return None
    if isinstance(val, str):
        return val
    try:
        return json.dumps(val, default=str)
    except Exception:
        return str(val)


def _to_naive_utc(val: Any) -> datetime | None:
    if val is None or val == "":
        return None
    if isinstance(val, datetime):
        if val.tzinfo is not None:
            return val.astimezone(timezone.utc).replace(tzinfo=None)
        return val
    if isinstance(val, (int, float)):
        ts = val / 1000.0 if val > 1e11 else val
        return datetime.fromtimestamp(ts, tz=timezone.utc).replace(tzinfo=None)
    if isinstance(val, str):
        text = val.strip().replace("Z", "")
        for fmt in (
            "%Y-%m-%d %H:%M:%S.%f",
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%dT%H:%M:%S.%f",
            "%Y-%m-%dT%H:%M:%S",
        ):
            try:
                return datetime.strptime(text, fmt)
            except ValueError:
                continue
    return None


def ensure_order_details_table(conn: pyodbc.Connection | None = None) -> None:
    """Create dbo.OrderDetails table and indexes if they do not already exist."""
    owns_conn = conn is None
    if owns_conn:
        conn = pyodbc.connect(SQL_CONN_STR, autocommit=True)
    try:
        cursor = conn.cursor()
        try:
            cursor.execute(CREATE_ORDER_DETAILS_SQL)
            if not getattr(conn, "autocommit", True):
                conn.commit()
        finally:
            cursor.close()
    finally:
        if owns_conn and conn is not None:
            conn.close()


def ensure_auto_trade_settings_table(conn: pyodbc.Connection | None = None) -> None:
    """Create dbo.AutoTradeSettings singleton table and seed SettingId=1 if missing."""
    owns_conn = conn is None
    if owns_conn:
        conn = pyodbc.connect(SQL_CONN_STR, autocommit=True)
    try:
        cursor = conn.cursor()
        try:
            cursor.execute(CREATE_AUTO_TRADE_SETTINGS_SQL)
            if not getattr(conn, "autocommit", True):
                conn.commit()
        finally:
            cursor.close()
    finally:
        if owns_conn and conn is not None:
            conn.close()


def get_auto_trade_settings(
    conn: pyodbc.Connection | None = None,
    default_auto_sell: bool = False,
) -> dict[str, Any]:
    """Read persisted Auto-Trade settings from dbo.AutoTradeSettings (SettingId=1)."""
    owns_conn = conn is None
    if owns_conn:
        conn = pyodbc.connect(SQL_CONN_STR, autocommit=True)
    try:
        ensure_auto_trade_settings_table(conn)
        cursor = conn.cursor()
        try:
            row = cursor.execute(
                """
                SELECT TOP (1) AutoSellAfterBuy, AutoSellEnabledAtUtc, UpdatedAtUtc
                FROM dbo.AutoTradeSettings WITH (NOLOCK)
                WHERE SettingId = 1;
                """
            ).fetchone()
        finally:
            cursor.close()

        if not row:
            return {
                "auto_sell_after_buy": bool(default_auto_sell),
                "auto_sell_enabled_at_utc": None,
                "updated_at_utc": None,
            }
        return {
            "auto_sell_after_buy": bool(row[0]),
            "auto_sell_enabled_at_utc": row[1],
            "updated_at_utc": row[2],
        }
    finally:
        if owns_conn and conn is not None:
            conn.close()


def get_auto_sell_after_buy(
    conn: pyodbc.Connection | None = None,
    default: bool = False,
) -> bool:
    """Return True if automatic Sell-After-Buy execution is enabled, else False."""
    settings = get_auto_trade_settings(conn=conn, default_auto_sell=default)
    return bool(settings.get("auto_sell_after_buy", default))


def set_auto_trade_settings(
    auto_sell_after_buy: bool,
    conn: pyodbc.Connection | None = None,
) -> dict[str, Any]:
    """Persist AutoSellAfterBuy flag and activation timestamp in dbo.AutoTradeSettings."""
    owns_conn = conn is None
    if owns_conn:
        conn = pyodbc.connect(SQL_CONN_STR, autocommit=True)
    try:
        ensure_auto_trade_settings_table(conn)
        flag = 1 if auto_sell_after_buy else 0
        cursor = conn.cursor()
        try:
            cursor.execute(
                """
                UPDATE dbo.AutoTradeSettings
                SET
                    AutoSellAfterBuy = ?,
                    AutoSellEnabledAtUtc = CASE
                        WHEN ? = 1 AND AutoSellAfterBuy = 0 THEN SYSUTCDATETIME()
                        WHEN ? = 0 THEN NULL
                        ELSE AutoSellEnabledAtUtc
                    END,
                    UpdatedAtUtc = SYSUTCDATETIME()
                WHERE SettingId = 1;
                """,
                (flag, flag, flag),
            )
            if not getattr(conn, "autocommit", True):
                conn.commit()
        finally:
            cursor.close()
        return get_auto_trade_settings(conn=conn, default_auto_sell=bool(flag))
    finally:
        if owns_conn and conn is not None:
            conn.close()


def insert_order_detail(
    record: dict[str, Any],
    conn: pyodbc.Connection | None = None,
) -> int:
    """Insert a single order execution record into dbo.OrderDetails and return OrderDetailId."""
    owns_conn = conn is None
    if owns_conn:
        conn = pyodbc.connect(SQL_CONN_STR, autocommit=True)
    try:
        ensure_order_details_table(conn)
        created_at = _to_naive_utc(record.get("created_at_utc")) or datetime.now(
            timezone.utc
        ).replace(tzinfo=None)

        params = (
            created_at,
            _to_str_or_none(record.get("source") or "manual", 32),
            _to_str_or_none(record.get("environment") or "TESTNET", 16),
            _to_str_or_none(record.get("base_url"), 255),
            _to_str_or_none(record.get("chart_symbol"), 32),
            _to_str_or_none(record.get("delta_symbol") or "", 32),
            _to_int_or_none(record.get("product_id")),
            _to_str_or_none(str(record.get("side") or "").upper(), 10),
            _to_str_or_none(str(record.get("order_type") or "market").lower(), 20),
            _to_str_or_none(record.get("order_status") or "placed", 32),
            _to_str_or_none(record.get("exchange_order_id"), 64),
            _to_str_or_none(record.get("client_order_id"), 64),
            _to_str_or_none(record.get("exchange_state"), 32),
            _to_str_or_none(record.get("balance_asset"), 20),
            _to_float_or_none(record.get("total_balance")),
            _to_float_or_none(record.get("available_balance")),
            _to_float_or_none(record.get("balance_divisor")),
            _to_float_or_none(record.get("allocated_balance")),
            _to_float_or_none(record.get("leverage")),
            _to_float_or_none(record.get("market_price")),
            _to_str_or_none(record.get("price_source"), 40),
            _to_float_or_none(record.get("contract_value")),
            _to_float_or_none(record.get("lot_price")),
            _to_float_or_none(record.get("margin_per_lot")),
            _to_int_or_none(record.get("requested_lots")),
            _to_int_or_none(record.get("calculated_lots")),
            int(record.get("order_lots") or 0),
            _to_float_or_none(record.get("order_price")),
            _to_float_or_none(record.get("estimated_order_value")),
            _to_float_or_none(record.get("estimated_margin_required")),
            _to_float_or_none(record.get("limit_price")),
            _to_float_or_none(record.get("average_fill_price")),
            _to_int_or_none(record.get("unfilled_size")),
            _to_float_or_none(record.get("paid_commission")),
            _to_str_or_none(record.get("time_in_force"), 20),
            _to_str_or_none(record.get("exchange_created_at"), 64),
            _to_naive_utc(record.get("signal_time_utc")),
            _to_float_or_none(record.get("signal_price")),
            _to_str_or_none(record.get("error_message")),
            _to_json_or_none(record.get("raw_order_response")),
            _to_json_or_none(record.get("raw_balance_snapshot")),
        )

        cursor = conn.cursor()
        row = cursor.execute(INSERT_ORDER_DETAIL_SQL, params).fetchone()
        if not getattr(conn, "autocommit", True):
            conn.commit()
        return int(row[0])
    finally:
        if owns_conn and conn is not None:
            conn.close()


def fetch_recent_order_details(
    limit: int = 25,
    conn: pyodbc.Connection | None = None,
) -> list[dict[str, Any]]:
    """Fetch the most recent rows from dbo.OrderDetails."""
    limit = max(1, min(1000, int(limit)))
    owns_conn = conn is None
    if owns_conn:
        conn = pyodbc.connect(SQL_CONN_STR, autocommit=True)
    try:
        ensure_order_details_table(conn)
        cursor = conn.cursor()
        rows = cursor.execute(
            f"""
            SELECT TOP ({limit})
                OrderDetailId,
                CreatedAtUtc,
                Source,
                Environment,
                ChartSymbol,
                DeltaSymbol,
                ProductId,
                Side,
                OrderType,
                OrderStatus,
                ExchangeOrderId,
                ClientOrderId,
                ExchangeState,
                BalanceAsset,
                TotalBalance,
                AvailableBalance,
                BalanceDivisor,
                AllocatedBalance,
                Leverage,
                MarketPrice,
                PriceSource,
                ContractValue,
                LotPrice,
                MarginPerLot,
                RequestedLots,
                CalculatedLots,
                OrderLots,
                OrderPrice,
                EstimatedOrderValue,
                EstimatedMarginRequired,
                LimitPrice,
                AverageFillPrice,
                UnfilledSize,
                PaidCommission,
                TimeInForce,
                ExchangeCreatedAt,
                SignalTimeUtc,
                SignalPrice,
                ErrorMessage
            FROM dbo.OrderDetails WITH (NOLOCK)
            ORDER BY OrderDetailId DESC;
            """
        ).fetchall()

        results: list[dict[str, Any]] = []
        for r in rows:
            created_ts = (
                int(r.CreatedAtUtc.replace(tzinfo=timezone.utc).timestamp())
                if r.CreatedAtUtc
                else None
            )
            signal_ts = (
                int(r.SignalTimeUtc.replace(tzinfo=timezone.utc).timestamp())
                if r.SignalTimeUtc
                else None
            )
            results.append({
                "order_detail_id": int(r.OrderDetailId),
                "created_at_utc": r.CreatedAtUtc.strftime("%Y-%m-%d %H:%M:%S") if r.CreatedAtUtc else None,
                "created_ts": created_ts,
                "signal_time_utc": r.SignalTimeUtc.strftime("%Y-%m-%d %H:%M:%S") if r.SignalTimeUtc else None,
                "signal_ts": signal_ts,
                "signal_price": float(r.SignalPrice) if r.SignalPrice is not None else None,
                "source": r.Source,
                "environment": r.Environment,
                "chart_symbol": r.ChartSymbol,
                "delta_symbol": r.DeltaSymbol,
                "product_id": int(r.ProductId) if r.ProductId is not None else None,
                "side": r.Side,
                "order_type": r.OrderType,
                "order_status": r.OrderStatus,
                "exchange_order_id": r.ExchangeOrderId,
                "client_order_id": r.ClientOrderId,
                "exchange_state": r.ExchangeState,
                "balance_asset": r.BalanceAsset,
                "total_balance": float(r.TotalBalance) if r.TotalBalance is not None else None,
                "available_balance": float(r.AvailableBalance) if r.AvailableBalance is not None else None,
                "balance_divisor": float(r.BalanceDivisor) if r.BalanceDivisor is not None else None,
                "allocated_balance": float(r.AllocatedBalance) if r.AllocatedBalance is not None else None,
                "leverage": float(r.Leverage) if r.Leverage is not None else None,
                "market_price": float(r.MarketPrice) if r.MarketPrice is not None else None,
                "price_source": r.PriceSource,
                "contract_value": float(r.ContractValue) if r.ContractValue is not None else None,
                "lot_price": float(r.LotPrice) if r.LotPrice is not None else None,
                "margin_per_lot": float(r.MarginPerLot) if r.MarginPerLot is not None else None,
                "requested_lots": int(r.RequestedLots) if r.RequestedLots is not None else None,
                "calculated_lots": int(r.CalculatedLots) if r.CalculatedLots is not None else None,
                "order_lots": int(r.OrderLots),
                "order_price": float(r.OrderPrice) if r.OrderPrice is not None else None,
                "estimated_order_value": float(r.EstimatedOrderValue) if r.EstimatedOrderValue is not None else None,
                "estimated_margin_required": float(r.EstimatedMarginRequired) if r.EstimatedMarginRequired is not None else None,
                "limit_price": float(r.LimitPrice) if r.LimitPrice is not None else None,
                "average_fill_price": float(r.AverageFillPrice) if r.AverageFillPrice is not None else None,
                "unfilled_size": int(r.UnfilledSize) if r.UnfilledSize is not None else None,
                "paid_commission": float(r.PaidCommission) if r.PaidCommission is not None else None,
                "time_in_force": r.TimeInForce,
                "exchange_created_at": r.ExchangeCreatedAt,
                "error_message": r.ErrorMessage,
            })
        return results
    finally:
        if owns_conn and conn is not None:
            conn.close()


def fetch_order_and_market_statistics(
    conn: pyodbc.Connection | None = None,
) -> dict[str, Any]:
    """
    Compute comprehensive SQL Server statistical reports across dbo.OrderDetails
    (order counts, win/success rates, buy/sell breakdown, per-symbol volume/notional,
    cash balance snapshots) and dbo.BybitKlineOHLCV (7-day market OHLCV statistics).
    """
    owns_conn = conn is None
    if owns_conn:
        conn = pyodbc.connect(SQL_CONN_STR, autocommit=True)
    try:
        ensure_order_details_table(conn)
        cursor = conn.cursor()

        # 1. Overall Order Summary KPIs
        kpi_row = cursor.execute(
            """
            SELECT
                COUNT(1) AS TotalOrders,
                SUM(CASE WHEN OrderStatus = 'placed' THEN 1 ELSE 0 END) AS PlacedOrders,
                SUM(CASE WHEN OrderStatus <> 'placed' THEN 1 ELSE 0 END) AS ErrorOrders,
                SUM(CASE WHEN Side = 'BUY' THEN 1 ELSE 0 END) AS BuyOrders,
                SUM(CASE WHEN Side = 'SELL' THEN 1 ELSE 0 END) AS SellOrders,
                SUM(CASE WHEN Source = 'manual' THEN 1 ELSE 0 END) AS ManualOrders,
                SUM(CASE WHEN Source = 'auto_signal' THEN 1 ELSE 0 END) AS AutoOrders,
                SUM(CASE WHEN Source NOT IN ('manual', 'auto_signal') THEN 1 ELSE 0 END) AS ApiOrders,
                ISNULL(SUM(CASE WHEN OrderStatus = 'placed' THEN OrderLots ELSE 0 END), 0) AS TotalPlacedLots,
                ISNULL(SUM(CASE WHEN OrderStatus = 'placed' AND Side = 'BUY' THEN OrderLots ELSE 0 END), 0) AS BuyPlacedLots,
                ISNULL(SUM(CASE WHEN OrderStatus = 'placed' AND Side = 'SELL' THEN OrderLots ELSE 0 END), 0) AS SellPlacedLots,
                ISNULL(SUM(CASE WHEN OrderStatus = 'placed' THEN ISNULL(EstimatedOrderValue, OrderLots * ISNULL(LotPrice, 0)) ELSE 0 END), 0) AS TotalNotionalValue,
                ISNULL(AVG(CASE WHEN OrderStatus = 'placed' THEN ISNULL(EstimatedOrderValue, OrderLots * ISNULL(LotPrice, 0)) ELSE NULL END), 0) AS AvgOrderValue,
                ISNULL(MAX(CASE WHEN OrderStatus = 'placed' THEN ISNULL(EstimatedOrderValue, OrderLots * ISNULL(LotPrice, 0)) ELSE 0 END), 0) AS MaxOrderValue,
                ISNULL(SUM(ISNULL(PaidCommission, 0)), 0) AS TotalCommission
            FROM dbo.OrderDetails WITH (NOLOCK);
            """
        ).fetchone()

        total_orders = int(kpi_row.TotalOrders or 0)
        placed_orders = int(kpi_row.PlacedOrders or 0)
        error_orders = int(kpi_row.ErrorOrders or 0)
        success_rate = round((placed_orders / total_orders) * 100.0, 2) if total_orders > 0 else 100.0

        order_summary = {
            "total_orders": total_orders,
            "placed_orders": placed_orders,
            "error_orders": error_orders,
            "success_rate_pct": success_rate,
            "buy_orders": int(kpi_row.BuyOrders or 0),
            "sell_orders": int(kpi_row.SellOrders or 0),
            "manual_orders": int(kpi_row.ManualOrders or 0),
            "auto_signal_orders": int(kpi_row.AutoOrders or 0),
            "api_orders": int(kpi_row.ApiOrders or 0),
            "total_placed_lots": int(kpi_row.TotalPlacedLots or 0),
            "buy_placed_lots": int(kpi_row.BuyPlacedLots or 0),
            "sell_placed_lots": int(kpi_row.SellPlacedLots or 0),
            "total_notional_value": round(float(kpi_row.TotalNotionalValue or 0.0), 4),
            "avg_order_value": round(float(kpi_row.AvgOrderValue or 0.0), 4),
            "max_order_value": round(float(kpi_row.MaxOrderValue or 0.0), 4),
            "total_commission": round(float(kpi_row.TotalCommission or 0.0), 6),
        }

        # 2. Per-Symbol Order Breakdown
        sym_rows = cursor.execute(
            """
            SELECT
                DeltaSymbol,
                COUNT(1) AS TotalOrders,
                SUM(CASE WHEN OrderStatus = 'placed' THEN 1 ELSE 0 END) AS PlacedOrders,
                SUM(CASE WHEN OrderStatus <> 'placed' THEN 1 ELSE 0 END) AS ErrorOrders,
                SUM(CASE WHEN Side = 'BUY' THEN 1 ELSE 0 END) AS BuyCount,
                SUM(CASE WHEN Side = 'SELL' THEN 1 ELSE 0 END) AS SellCount,
                ISNULL(SUM(CASE WHEN OrderStatus = 'placed' THEN OrderLots ELSE 0 END), 0) AS TotalLots,
                ISNULL(SUM(CASE WHEN OrderStatus = 'placed' THEN ISNULL(EstimatedOrderValue, OrderLots * ISNULL(LotPrice, 0)) ELSE 0 END), 0) AS TotalNotional,
                AVG(OrderPrice) AS AvgOrderPrice,
                AVG(LotPrice) AS AvgLotPrice,
                MIN(OrderPrice) AS MinOrderPrice,
                MAX(OrderPrice) AS MaxOrderPrice,
                MAX(CreatedAtUtc) AS LastOrderUtc
            FROM dbo.OrderDetails WITH (NOLOCK)
            GROUP BY DeltaSymbol
            ORDER BY TotalOrders DESC, DeltaSymbol ASC;
            """
        ).fetchall()

        by_symbol: list[dict[str, Any]] = []
        for sr in sym_rows:
            by_symbol.append({
                "symbol": sr.DeltaSymbol,
                "total_orders": int(sr.TotalOrders or 0),
                "placed_orders": int(sr.PlacedOrders or 0),
                "error_orders": int(sr.ErrorOrders or 0),
                "buy_count": int(sr.BuyCount or 0),
                "sell_count": int(sr.SellCount or 0),
                "total_lots": int(sr.TotalLots or 0),
                "total_notional": round(float(sr.TotalNotional or 0.0), 4),
                "avg_order_price": round(float(sr.AvgOrderPrice), 2) if sr.AvgOrderPrice is not None else None,
                "avg_lot_price": round(float(sr.AvgLotPrice), 4) if sr.AvgLotPrice is not None else None,
                "min_order_price": round(float(sr.MinOrderPrice), 2) if sr.MinOrderPrice is not None else None,
                "max_order_price": round(float(sr.MaxOrderPrice), 2) if sr.MaxOrderPrice is not None else None,
                "last_order_utc": sr.LastOrderUtc.strftime("%Y-%m-%d %H:%M:%S") if sr.LastOrderUtc else None,
            })

        # 3. Historical Cash Balance Trail from dbo.OrderDetails
        bal_rows = cursor.execute(
            """
            SELECT TOP (50)
                OrderDetailId,
                CreatedAtUtc,
                DeltaSymbol,
                Side,
                OrderStatus,
                BalanceAsset,
                TotalBalance,
                AvailableBalance,
                BalanceDivisor,
                AllocatedBalance,
                Leverage,
                LotPrice,
                MarginPerLot,
                CalculatedLots,
                OrderLots,
                EstimatedOrderValue,
                EstimatedMarginRequired
            FROM dbo.OrderDetails WITH (NOLOCK)
            WHERE TotalBalance IS NOT NULL
            ORDER BY OrderDetailId DESC;
            """
        ).fetchall()

        balance_history: list[dict[str, Any]] = []
        for br in bal_rows:
            balance_history.append({
                "order_detail_id": int(br.OrderDetailId),
                "created_at_utc": br.CreatedAtUtc.strftime("%Y-%m-%d %H:%M:%S") if br.CreatedAtUtc else None,
                "symbol": br.DeltaSymbol,
                "side": br.Side,
                "status": br.OrderStatus,
                "asset": br.BalanceAsset or "USD",
                "total_balance": round(float(br.TotalBalance), 4) if br.TotalBalance is not None else None,
                "available_balance": round(float(br.AvailableBalance), 4) if br.AvailableBalance is not None else None,
                "balance_divisor": float(br.BalanceDivisor) if br.BalanceDivisor is not None else 1.0,
                "allocated_balance": round(float(br.AllocatedBalance), 4) if br.AllocatedBalance is not None else None,
                "leverage": float(br.Leverage) if br.Leverage is not None else 1.0,
                "lot_price": round(float(br.LotPrice), 4) if br.LotPrice is not None else None,
                "margin_per_lot": round(float(br.MarginPerLot), 4) if br.MarginPerLot is not None else None,
                "calculated_lots": int(br.CalculatedLots) if br.CalculatedLots is not None else None,
                "order_lots": int(br.OrderLots or 0),
                "estimated_order_value": round(float(br.EstimatedOrderValue), 4) if br.EstimatedOrderValue is not None else None,
                "estimated_margin_required": round(float(br.EstimatedMarginRequired), 4) if br.EstimatedMarginRequired is not None else None,
            })

        # 4. Market OHLCV Statistics (Last 7 Days from dbo.BybitKlineOHLCV)
        market_stats: list[dict[str, Any]] = []
        try:
            mkt_rows = cursor.execute(
                """
                SELECT
                    Symbol,
                    COUNT(1) AS CandleCount,
                    MIN(LowPrice) AS PeriodLow,
                    MAX(HighPrice) AS PeriodHigh,
                    AVG(ClosePrice) AS AvgClose,
                    STDEV(ClosePrice) AS StdDevClose,
                    SUM(Volume) AS TotalVolume,
                    MAX(OpenTimeUtc) AS LatestCandleUtc
                FROM dbo.BybitKlineOHLCV WITH (NOLOCK)
                WHERE OpenTimeUtc >= DATEADD(DAY, -7, SYSUTCDATETIME())
                GROUP BY Symbol
                ORDER BY Symbol ASC;
                """
            ).fetchall()

            for mr in mkt_rows:
                latest_row = cursor.execute(
                    """
                    SELECT TOP (1) ClosePrice
                    FROM dbo.BybitKlineOHLCV WITH (NOLOCK)
                    WHERE Symbol = ?
                    ORDER BY OpenTimeUtc DESC;
                    """,
                    (mr.Symbol,),
                ).fetchone()
                latest_close = float(latest_row[0]) if latest_row and latest_row[0] is not None else None
                p_low = float(mr.PeriodLow) if mr.PeriodLow is not None else None
                p_high = float(mr.PeriodHigh) if mr.PeriodHigh is not None else None
                range_pct = round(((p_high - p_low) / p_low) * 100.0, 2) if (p_low and p_high and p_low > 0) else 0.0

                market_stats.append({
                    "symbol": mr.Symbol,
                    "candle_count": int(mr.CandleCount or 0),
                    "latest_close": round(latest_close, 2) if latest_close is not None else None,
                    "period_low": round(p_low, 2) if p_low is not None else None,
                    "period_high": round(p_high, 2) if p_high is not None else None,
                    "range_pct": range_pct,
                    "avg_close": round(float(mr.AvgClose), 2) if mr.AvgClose is not None else None,
                    "volatility_std": round(float(mr.StdDevClose), 2) if mr.StdDevClose is not None else 0.0,
                    "total_volume": round(float(mr.TotalVolume or 0.0), 4),
                    "latest_candle_utc": mr.LatestCandleUtc.strftime("%Y-%m-%d %H:%M:%S") if mr.LatestCandleUtc else None,
                })
        except Exception:
            pass

        # 5. Detailed SQL Purchases (BUY) vs Sellings (SELL) Breakdown (by Symbol & Overall)
        side_rows = cursor.execute(
            """
            SELECT
                DeltaSymbol,
                UPPER(Side) AS Side,
                SUM(CASE WHEN OrderStatus = 'placed' THEN 1 ELSE 0 END) AS PlacedOrders,
                SUM(CASE WHEN OrderStatus <> 'placed' THEN 1 ELSE 0 END) AS ErrorOrders,
                ISNULL(SUM(CASE WHEN OrderStatus = 'placed' THEN OrderLots ELSE 0 END), 0) AS PlacedLots,
                ISNULL(SUM(CASE WHEN OrderStatus <> 'placed' THEN OrderLots ELSE 0 END), 0) AS ErrorLots,
                ISNULL(SUM(CASE WHEN OrderStatus = 'placed' THEN ISNULL(OrderLots * ISNULL(AverageFillPrice, OrderPrice) * ContractValue, ISNULL(EstimatedOrderValue, 0)) ELSE 0 END), 0) AS FilledNotional,
                ISNULL(SUM(CASE WHEN OrderStatus = 'placed' THEN ISNULL(EstimatedOrderValue, OrderLots * ISNULL(LotPrice, 0)) ELSE 0 END), 0) AS EstimatedNotional,
                ISNULL(SUM(CASE WHEN OrderStatus <> 'placed' THEN ISNULL(EstimatedOrderValue, OrderLots * ISNULL(LotPrice, 0)) ELSE 0 END), 0) AS FailedAttemptNotional,
                SUM(CASE WHEN OrderStatus = 'placed' AND ISNULL(AverageFillPrice, OrderPrice) IS NOT NULL THEN CAST(OrderLots AS DECIMAL(18, 4)) * ISNULL(AverageFillPrice, OrderPrice) ELSE 0 END) AS WeightedPriceNum,
                ISNULL(SUM(ISNULL(PaidCommission, 0)), 0) AS TotalCommission
            FROM dbo.OrderDetails WITH (NOLOCK)
            GROUP BY DeltaSymbol, UPPER(Side)
            ORDER BY DeltaSymbol ASC, UPPER(Side) ASC;
            """
        ).fetchall()

        sql_side_breakdown: list[dict[str, Any]] = []
        sql_totals_by_side: dict[str, dict[str, Any]] = {
            "BUY": {"placed_orders": 0, "error_orders": 0, "placed_lots": 0, "error_lots": 0, "filled_notional": 0.0, "estimated_notional": 0.0, "failed_attempt_notional": 0.0, "total_commission": 0.0},
            "SELL": {"placed_orders": 0, "error_orders": 0, "placed_lots": 0, "error_lots": 0, "filled_notional": 0.0, "estimated_notional": 0.0, "failed_attempt_notional": 0.0, "total_commission": 0.0},
        }
        for sr in side_rows:
            side_u = str(sr.Side or "").upper()
            p_lots = int(sr.PlacedLots or 0)
            w_num = float(sr.WeightedPriceNum or 0.0)
            w_avg_px = round(w_num / p_lots, 4) if p_lots > 0 and w_num > 0 else None
            entry = {
                "symbol": sr.DeltaSymbol,
                "side": side_u,
                "placed_orders": int(sr.PlacedOrders or 0),
                "error_orders": int(sr.ErrorOrders or 0),
                "placed_lots": p_lots,
                "error_lots": int(sr.ErrorLots or 0),
                "filled_notional": round(float(sr.FilledNotional or 0.0), 4),
                "estimated_notional": round(float(sr.EstimatedNotional or 0.0), 4),
                "failed_attempt_notional": round(float(sr.FailedAttemptNotional or 0.0), 4),
                "weighted_avg_price": w_avg_px,
                "total_commission": round(float(sr.TotalCommission or 0.0), 8),
            }
            sql_side_breakdown.append(entry)
            if side_u in sql_totals_by_side:
                agg = sql_totals_by_side[side_u]
                agg["placed_orders"] += entry["placed_orders"]
                agg["error_orders"] += entry["error_orders"]
                agg["placed_lots"] += entry["placed_lots"]
                agg["error_lots"] += entry["error_lots"]
                agg["filled_notional"] = round(agg["filled_notional"] + entry["filled_notional"], 4)
                agg["estimated_notional"] = round(agg["estimated_notional"] + entry["estimated_notional"], 4)
                agg["failed_attempt_notional"] = round(agg["failed_attempt_notional"] + entry["failed_attempt_notional"], 4)
                agg["total_commission"] = round(agg["total_commission"] + entry["total_commission"], 8)

        # 6. Daily Order & Brokerage Summary from dbo.OrderDetails
        daily_rows = cursor.execute(
            """
            SELECT
                CONVERT(VARCHAR(10), CreatedAtUtc, 23) AS OrderDateUtc,
                COUNT(1) AS TotalOrders,
                SUM(CASE WHEN OrderStatus = 'placed' THEN 1 ELSE 0 END) AS PlacedOrders,
                SUM(CASE WHEN OrderStatus <> 'placed' THEN 1 ELSE 0 END) AS ErrorOrders,
                SUM(CASE WHEN OrderStatus = 'placed' AND Side = 'BUY' THEN 1 ELSE 0 END) AS BuyOrders,
                SUM(CASE WHEN OrderStatus = 'placed' AND Side = 'SELL' THEN 1 ELSE 0 END) AS SellOrders,
                ISNULL(SUM(CASE WHEN OrderStatus = 'placed' AND Side = 'BUY' THEN OrderLots ELSE 0 END), 0) AS BuyLots,
                ISNULL(SUM(CASE WHEN OrderStatus = 'placed' AND Side = 'SELL' THEN OrderLots ELSE 0 END), 0) AS SellLots,
                ISNULL(SUM(CASE WHEN OrderStatus = 'placed' AND Side = 'BUY' THEN ISNULL(OrderLots * ISNULL(AverageFillPrice, OrderPrice) * ContractValue, ISNULL(EstimatedOrderValue, 0)) ELSE 0 END), 0) AS BuyNotional,
                ISNULL(SUM(CASE WHEN OrderStatus = 'placed' AND Side = 'SELL' THEN ISNULL(OrderLots * ISNULL(AverageFillPrice, OrderPrice) * ContractValue, ISNULL(EstimatedOrderValue, 0)) ELSE 0 END), 0) AS SellNotional,
                ISNULL(SUM(ISNULL(PaidCommission, 0)), 0) AS TotalCommission
            FROM dbo.OrderDetails WITH (NOLOCK)
            GROUP BY CONVERT(VARCHAR(10), CreatedAtUtc, 23)
            ORDER BY OrderDateUtc DESC;
            """
        ).fetchall()

        sql_daily_summary = [
            {
                "date_utc": dr.OrderDateUtc,
                "total_orders": int(dr.TotalOrders or 0),
                "placed_orders": int(dr.PlacedOrders or 0),
                "error_orders": int(dr.ErrorOrders or 0),
                "buy_orders": int(dr.BuyOrders or 0),
                "sell_orders": int(dr.SellOrders or 0),
                "buy_lots": int(dr.BuyLots or 0),
                "sell_lots": int(dr.SellLots or 0),
                "buy_notional": round(float(dr.BuyNotional or 0.0), 4),
                "sell_notional": round(float(dr.SellNotional or 0.0), 4),
                "total_commission": round(float(dr.TotalCommission or 0.0), 8),
            }
            for dr in daily_rows
        ]

        # 7. Failed/Error Order Audit Breakdown
        err_rows = cursor.execute(
            """
            SELECT
                OrderDetailId,
                CreatedAtUtc,
                Source,
                DeltaSymbol,
                Side,
                OrderLots,
                EstimatedOrderValue,
                ErrorMessage
            FROM dbo.OrderDetails WITH (NOLOCK)
            WHERE OrderStatus <> 'placed'
            ORDER BY OrderDetailId DESC;
            """
        ).fetchall()

        err_groups: dict[str, dict[str, Any]] = {}
        for er in err_rows:
            msg = str(er.ErrorMessage or "Unknown error")
            if "insufficient_margin" in msg:
                code = "insufficient_margin"
            elif "invalid_contract" in msg:
                code = "invalid_contract"
            elif "gateway" in msg.lower() or "504" in msg:
                code = "gateway_timeout"
            else:
                code = msg[:60]
            grp = err_groups.setdefault(code, {
                "error_code": code,
                "count": 0,
                "attempted_lots": 0,
                "attempted_notional": 0.0,
                "sample_message": msg[:180],
            })
            grp["count"] += 1
            grp["attempted_lots"] += int(er.OrderLots or 0)
            grp["attempted_notional"] = round(grp["attempted_notional"] + float(er.EstimatedOrderValue or 0.0), 4)

        sql_error_breakdown = sorted(err_groups.values(), key=lambda x: x["count"], reverse=True)

        # 8. Signal Tables & Execution Log Health (dbo.Orders & dbo.SignalOrderExecutionLog)
        signal_tables_summary: dict[str, Any] = {"signal_buckets_by_symbol": [], "execution_log": []}
        try:
            ord_sig_rows = cursor.execute(
                """
                SELECT
                    Symbol,
                    UPPER(Side) AS Side,
                    COUNT(1) AS SignalCount,
                    ISNULL(SUM(TotalQuantity), 0) AS TotalQty,
                    MIN(BucketStartUtc) AS FirstUtc,
                    MAX(BucketStartUtc) AS LastUtc
                FROM dbo.Orders WITH (NOLOCK)
                GROUP BY Symbol, UPPER(Side)
                ORDER BY Symbol ASC, UPPER(Side) ASC;
                """
            ).fetchall()
            signal_tables_summary["signal_buckets_by_symbol"] = [
                {
                    "symbol": r.Symbol,
                    "side": r.Side,
                    "signal_count": int(r.SignalCount or 0),
                    "total_qty": round(float(r.TotalQty or 0.0), 4),
                    "first_utc": r.FirstUtc.strftime("%Y-%m-%d %H:%M:%S") if r.FirstUtc else None,
                    "last_utc": r.LastUtc.strftime("%Y-%m-%d %H:%M:%S") if r.LastUtc else None,
                }
                for r in ord_sig_rows
            ]
        except Exception:
            pass

        try:
            exec_log_rows = cursor.execute(
                """
                SELECT
                    Status,
                    COUNT(1) AS RunCount,
                    AVG(ExecutionTimeMs) AS AvgExecMs,
                    MIN(ExecutedAtUtc) AS FirstUtc,
                    MAX(ExecutedAtUtc) AS LastUtc
                FROM dbo.SignalOrderExecutionLog WITH (NOLOCK)
                GROUP BY Status;
                """
            ).fetchall()
            signal_tables_summary["execution_log"] = [
                {
                    "status": r.Status,
                    "run_count": int(r.RunCount or 0),
                    "avg_exec_ms": round(float(r.AvgExecMs or 0.0), 2),
                    "first_utc": r.FirstUtc.strftime("%Y-%m-%d %H:%M:%S") if r.FirstUtc else None,
                    "last_utc": r.LastUtc.strftime("%Y-%m-%d %H:%M:%S") if r.LastUtc else None,
                }
                for r in exec_log_rows
            ]
        except Exception:
            pass

        return {
            "order_summary": order_summary,
            "orders_by_symbol": by_symbol,
            "balance_history": balance_history,
            "market_ohlcv_stats": market_stats,
            "sql_purchases_vs_sellings": {
                "totals_by_side": sql_totals_by_side,
                "by_symbol_side": sql_side_breakdown,
            },
            "sql_daily_summary": sql_daily_summary,
            "sql_error_breakdown": sql_error_breakdown,
            "signal_tables_summary": signal_tables_summary,
        }
    finally:
        if owns_conn and conn is not None:
            conn.close()
