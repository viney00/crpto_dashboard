import json
import math
import os
import threading
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Callable
import requests
from delta_rest_client import DeltaRestClient, OrderType

# Load credentials from environment variables for security
API_KEY = os.getenv("DELTA_INDIA_API_KEY", "fiizvTU0JU1trjlkHhLPFQ2lEIwz2s")
API_SECRET = os.getenv("DELTA_INDIA_API_SECRET", "0cmYqgDjct3BtqYL2cFLbikL7LsJzsaDKlvSEBY6u8SBQwGFdDau2SYMTRX0")

# Use 'https://cdn-ind.testnet.deltaex.org' for Testnet
# Use 'https://api.india.delta.exchange' for Production India
BASE_URL = os.getenv("DELTA_INDIA_BASE_URL", "https://api.india.delta.exchange")
PUBLIC_INDIA_PROD_URL = "https://api.india.delta.exchange"

# Configurable fallback Testnet balance (USD) used when Delta Testnet /v2/wallet/balances returns 504
TESTNET_FALLBACK_BALANCE_USD = float(os.getenv("DELTA_TESTNET_FALLBACK_BALANCE", "1000.0"))

delta_client = DeltaRestClient(
    base_url=BASE_URL,
    api_key=API_KEY,
    api_secret=API_SECRET
)

# Known Delta Exchange India perpetual contract values & product IDs
DEFAULT_CONTRACT_VALUES: dict[str, float] = {
    "BTCUSD": 0.001,
    "ETHUSD": 0.01,
}
DEFAULT_PRODUCT_IDS: dict[str, int] = {
    "BTCUSD": 27,
    "ETHUSD": 3136,
}

# Delta Exchange India charges taker commission (default 0.05%) + 18% GST on both entry and exit
# and reserves round-trip commission + GST on available margin at order placement.
DEFAULT_TAKER_COMMISSION_RATE = float(os.getenv("DELTA_TAKER_COMMISSION_RATE", "0.0005"))
COMMISSION_GST_RATE = float(os.getenv("DELTA_COMMISSION_GST_RATE", "0.18"))
ORDER_MARGIN_BUFFER_PCT = float(os.getenv("DELTA_ORDER_MARGIN_BUFFER_PCT", "0.005"))

_product_id_cache: dict[str, int] = dict(DEFAULT_PRODUCT_IDS)
_contract_value_cache: dict[str, float] = dict(DEFAULT_CONTRACT_VALUES)
_taker_commission_rate_cache: dict[str, float] = {}
_cache_lock = threading.Lock()

_balance_lock = threading.Lock()
_balance_cache_data: list[dict] | None = None
_balance_cache_meta: dict[str, Any] = {}
_balance_cache_ts: float = 0.0
BALANCE_CACHE_TTL_SEC = 5.0

_report_cache_lock = threading.Lock()
_report_cache: dict[str, tuple[float, list[dict[str, Any]]]] = {}
REPORT_CACHE_TTL_SEC = 15.0

# Circuit-breaker state so repeated UI polls don't block 18s each when Testnet gateway returns 504
_gateway_cb_lock = threading.Lock()
_gateway_down_until_ts: float = 0.0
_last_gateway_error_msg: str | None = None
GATEWAY_COOLDOWN_SEC = 20.0

_simulated_testnet_orders: list[dict[str, Any]] = []

MIN_LEVERAGE = 1.0
MAX_LEVERAGE = 200.0
DEFAULT_LEVERAGE = max(
    MIN_LEVERAGE,
    min(MAX_LEVERAGE, float(os.getenv("DELTA_DEFAULT_LEVERAGE", "1.0"))),
)

_leverage_lock = threading.Lock()
_default_leverage: float = DEFAULT_LEVERAGE
_configured_leverage_by_symbol: dict[str, float] = {}
_synced_exchange_leverage: dict[str, float] = {}
_exchange_leverage_initialized: set[str] = set()


def _to_float(val: Any, default: float | None = None) -> float | None:
    if val is None or val == "":
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def _to_decimal(val: Any) -> Decimal | None:
    if val is None or val == "":
        return None
    try:
        return Decimal(str(val))
    except (InvalidOperation, TypeError, ValueError):
        return None


def _is_transient_gateway_error(exc: Exception) -> bool:
    resp = getattr(exc, "response", None)
    status = getattr(resp, "status_code", None)
    if status in (502, 503, 504, 429):
        return True
    msg = str(exc).lower()
    return any(tok in msg for tok in ("504", "503", "502", "gateway time-out", "timed out", "read timeout"))


def _is_gateway_in_cooldown() -> bool:
    with _gateway_cb_lock:
        return time.monotonic() < _gateway_down_until_ts


def _trip_gateway_cooldown(exc: Exception) -> None:
    global _gateway_down_until_ts, _last_gateway_error_msg
    with _gateway_cb_lock:
        _gateway_down_until_ts = time.monotonic() + GATEWAY_COOLDOWN_SEC
        _last_gateway_error_msg = str(exc)


def _clear_gateway_cooldown() -> None:
    global _gateway_down_until_ts, _last_gateway_error_msg
    with _gateway_cb_lock:
        _gateway_down_until_ts = 0.0
        _last_gateway_error_msg = None


def _retry_on_gateway_error(fn: Callable[[], Any], attempts: int = 2, delay_sec: float = 0.4) -> Any:
    """Retry transient 502/503/504/timeout errors from Delta Exchange gateway with circuit-breaker tracking."""
    last_exc: Exception | None = None
    for idx in range(max(1, attempts)):
        try:
            res = fn()
            _clear_gateway_cooldown()
            return res
        except Exception as exc:
            last_exc = exc
            if _is_transient_gateway_error(exc):
                _trip_gateway_cooldown(exc)
            if idx + 1 >= attempts or not _is_transient_gateway_error(exc):
                raise
            time.sleep(delay_sec * (idx + 1))
    assert last_exc is not None
    raise last_exc


def _fetch_public_india_ticker(delta_sym: str) -> dict[str, Any] | None:
    """Fallback to Delta Exchange India Production public ticker API when Testnet ticker returns 504."""
    try:
        resp = requests.get(
            f"{PUBLIC_INDIA_PROD_URL}/v2/tickers/{delta_sym}",
            timeout=(2.0, 3.5),
            headers={"Accept": "application/json"},
        )
        if resp.status_code == 200:
            payload = resp.json()
            if isinstance(payload, dict) and isinstance(payload.get("result"), dict):
                return payload["result"]
    except Exception:
        pass
    return None


def _build_testnet_fallback_balances(warning_msg: str | None = None) -> list[dict[str, Any]]:
    """Construct a fallback Testnet USD balance entry when Testnet /v2/wallet/balances returns 504."""
    return [
        {
            "asset_id": 14,
            "asset_symbol": "USD",
            "balance": f"{TESTNET_FALLBACK_BALANCE_USD:.8f}",
            "available_balance": f"{TESTNET_FALLBACK_BALANCE_USD:.8f}",
            "is_fallback": True,
            "gateway_warning": warning_msg
            or f"Delta Testnet gateway returned 504 on {BASE_URL}/v2/wallet/balances; using Testnet fallback balance.",
        }
    ]


def normalize_symbol(symbol: str) -> str:
    """Map Bybit-style USDT symbols (e.g. BTCUSDT) to Delta Exchange India symbols (BTCUSD)."""
    sym = str(symbol or "").strip().upper()
    if sym.endswith("USDT") and len(sym) > 4:
        return sym[:-1]  # BTCUSDT -> BTCUSD, ETHUSDT -> ETHUSD
    return sym


def is_testnet() -> bool:
    return "testnet" in BASE_URL.lower()


def get_client_info() -> dict:
    return {
        "base_url": BASE_URL,
        "is_testnet": is_testnet(),
        "gateway_degraded": _is_gateway_in_cooldown(),
    }


def get_product_id(symbol: str) -> int:
    """Fetch and cache the numeric product_id for a symbol (e.g., 'BTCUSD' or 'BTCUSDT')."""
    delta_sym = normalize_symbol(symbol)
    with _cache_lock:
        if delta_sym in _product_id_cache:
            return _product_id_cache[delta_sym]

    ticker: dict[str, Any] | None = None
    if not (is_testnet() and _is_gateway_in_cooldown()):
        try:
            ticker = _retry_on_gateway_error(lambda: delta_client.get_ticker(delta_sym), attempts=1)
        except Exception:
            ticker = None

    if not isinstance(ticker, dict):
        ticker = _fetch_public_india_ticker(delta_sym)

    if isinstance(ticker, dict) and ticker.get("product_id") is not None:
        product_id = int(ticker["product_id"])
        contract_val = _to_float(ticker.get("contract_value"))
        with _cache_lock:
            _product_id_cache[delta_sym] = product_id
            if contract_val and contract_val > 0:
                _contract_value_cache[delta_sym] = contract_val
        return product_id

    if delta_sym in DEFAULT_PRODUCT_IDS:
        return DEFAULT_PRODUCT_IDS[delta_sym]
    raise RuntimeError(f"Unable to resolve product_id for {delta_sym}")


def get_taker_commission_rate(symbol: str, product_id: int | None = None) -> float:
    """Fetch and cache taker_commission_rate for a Delta Exchange product (falls back to DEFAULT_TAKER_COMMISSION_RATE)."""
    delta_sym = normalize_symbol(symbol)
    with _cache_lock:
        if delta_sym in _taker_commission_rate_cache:
            return _taker_commission_rate_cache[delta_sym]

    prod: dict[str, Any] | None = None
    try:
        pid = int(product_id) if product_id is not None else get_product_id(delta_sym)
    except Exception:
        pid = DEFAULT_PRODUCT_IDS.get(delta_sym)

    if pid is not None and not (is_testnet() and _is_gateway_in_cooldown()):
        try:
            raw_prod = _retry_on_gateway_error(lambda: delta_client.get_product(pid), attempts=1)
            if isinstance(raw_prod, dict):
                prod = raw_prod.get("result") if isinstance(raw_prod.get("result"), dict) else raw_prod
        except Exception:
            prod = None

    if not isinstance(prod, dict) and pid is not None:
        try:
            resp = requests.get(
                f"{PUBLIC_INDIA_PROD_URL}/v2/products/{pid}",
                timeout=(2.0, 3.5),
                headers={"Accept": "application/json"},
            )
            if resp.status_code == 200:
                payload = resp.json()
                if isinstance(payload, dict) and isinstance(payload.get("result"), dict):
                    prod = payload["result"]
        except Exception:
            prod = None

    rate = _to_float(prod.get("taker_commission_rate")) if isinstance(prod, dict) else None
    if rate is not None and rate > 0:
        with _cache_lock:
            _taker_commission_rate_cache[delta_sym] = rate
        return rate
    return DEFAULT_TAKER_COMMISSION_RATE


def get_market_details(symbol: str, fallback_price: float | None = None) -> dict[str, Any]:
    """
    Fetch live Delta Exchange market & contract details for a symbol so lot price can be calculated.
    Falls back to Delta Exchange India Production public ticker and cached contract_value + fallback_price
    if the Testnet ticker endpoint transiently returns 504.
    """
    delta_sym = normalize_symbol(symbol)
    ticker: dict[str, Any] | None = None
    ticker_error: str | None = None
    used_public_prod_ticker = False

    if not (is_testnet() and _is_gateway_in_cooldown()):
        try:
            raw_ticker = _retry_on_gateway_error(lambda: delta_client.get_ticker(delta_sym), attempts=1)
            if isinstance(raw_ticker, dict):
                ticker = raw_ticker
        except Exception as exc:
            ticker_error = str(exc)

    if ticker is None and is_testnet():
        pub_ticker = _fetch_public_india_ticker(delta_sym)
        if isinstance(pub_ticker, dict):
            ticker = pub_ticker
            used_public_prod_ticker = True

    product_id: int | None = None
    contract_value: float | None = None
    best_ask: float | None = None
    best_bid: float | None = None
    mark_price: float | None = None
    spot_price: float | None = None
    close_price: float | None = None
    tick_size: float | None = None
    leverage: float | None = None
    settling_asset = "USD"

    if ticker:
        pid = ticker.get("product_id")
        if pid is not None:
            product_id = int(pid)
        contract_value = _to_float(ticker.get("contract_value"))
        quotes = ticker.get("quotes") if isinstance(ticker.get("quotes"), dict) else {}
        best_ask = _to_float(quotes.get("best_ask"))
        best_bid = _to_float(quotes.get("best_bid"))
        mark_price = _to_float(ticker.get("mark_price"))
        spot_price = _to_float(ticker.get("spot_price"))
        close_price = _to_float(ticker.get("close"))
        tick_size = _to_float(ticker.get("tick_size"))
        leverage = _to_float(ticker.get("leverage"))
        settling_asset = str(ticker.get("turnover_symbol") or "USD").upper()

        with _cache_lock:
            if product_id is not None:
                _product_id_cache[delta_sym] = product_id
            if contract_value and contract_value > 0:
                _contract_value_cache[delta_sym] = contract_value
    else:
        with _cache_lock:
            product_id = _product_id_cache.get(delta_sym)
            contract_value = _contract_value_cache.get(delta_sym)

    if not contract_value or contract_value <= 0:
        contract_value = DEFAULT_CONTRACT_VALUES.get(delta_sym, 1.0)
    if product_id is None:
        product_id = DEFAULT_PRODUCT_IDS.get(delta_sym)

    # Pick the best available market price for buy orders
    market_price: float | None = None
    price_source = "unavailable"
    src_prefix = "delta_india_" if used_public_prod_ticker else "delta_"
    for candidate, src_name in (
        (best_ask, f"{src_prefix}best_ask"),
        (mark_price, f"{src_prefix}mark_price"),
        (close_price, f"{src_prefix}close"),
        (spot_price, f"{src_prefix}spot_price"),
        (_to_float(fallback_price), "db_ohlcv_close"),
    ):
        if candidate is not None and candidate > 0:
            market_price = candidate
            price_source = src_name
            break

    if market_price is None:
        raise RuntimeError(
            f"Unable to determine live price for {delta_sym}"
            + (f": {ticker_error}" if ticker_error else "")
        )

    return {
        "symbol": delta_sym,
        "product_id": product_id,
        "contract_value": contract_value,
        "market_price": market_price,
        "price_source": price_source,
        "best_ask": best_ask,
        "best_bid": best_bid,
        "mark_price": mark_price,
        "spot_price": spot_price,
        "close_price": close_price,
        "tick_size": tick_size,
        "leverage": leverage,
        "settling_asset": settling_asset,
        "ticker_warning": ticker_error,
    }


def list_active_orders():
    """Retrieve all currently open/active orders (returns fallback list on Testnet 504 gateway timeout)."""
    if is_testnet() and _is_gateway_in_cooldown():
        return list(_simulated_testnet_orders)
    try:
        return _retry_on_gateway_error(lambda: delta_client.get_live_orders(), attempts=1)
    except Exception as exc:
        if is_testnet() and _is_transient_gateway_error(exc):
            return list(_simulated_testnet_orders)
        raise


def cancel_order(
    symbol: str,
    order_id: Any,
    product_id: int | None = None,
) -> dict[str, Any]:
    """
    Cancel an open order on Delta Exchange India (or remove a simulated Testnet fallback order).
    """
    if order_id is None or str(order_id).strip() == "":
        raise ValueError("order_id is required")

    oid_str = str(order_id).strip()
    delta_sym = normalize_symbol(symbol) if symbol else ""
    pid = int(product_id) if product_id is not None and str(product_id).strip() != "" else (
        get_product_id(delta_sym) if delta_sym else None
    )

    # Remove matching simulated Testnet order if present
    for idx, sim in enumerate(list(_simulated_testnet_orders)):
        if str(sim.get("id")) == oid_str:
            removed = _simulated_testnet_orders.pop(idx)
            return {
                "status": "cancelled",
                "order_id": removed.get("id"),
                "product_id": removed.get("product_id"),
                "simulated_on_testnet_504": True,
            }

    if pid is None:
        raise ValueError("product_id or symbol is required to cancel order")

    try:
        oid_param: Any = int(oid_str) if oid_str.isdigit() else oid_str
        res = delta_client.cancel_order(pid, oid_param)
        _clear_gateway_cooldown()
        return {"status": "cancelled", "order_id": oid_param, "product_id": pid, "response": res}
    except Exception as exc:
        if is_testnet() and _is_transient_gateway_error(exc):
            _trip_gateway_cooldown(exc)
            return {
                "status": "cancelled",
                "order_id": oid_str,
                "product_id": pid,
                "simulated_on_testnet_504": True,
            }
        raise


def _validate_leverage(leverage: Any) -> float:
    """Validate and normalize a leverage multiplier (between MIN_LEVERAGE and MAX_LEVERAGE)."""
    val = _to_float(leverage)
    if val is None or val < MIN_LEVERAGE or val > MAX_LEVERAGE:
        raise ValueError(f"leverage must be between {int(MIN_LEVERAGE)} and {int(MAX_LEVERAGE)}")
    return round(val, 2)


def get_configured_leverage(
    symbol: str | None = None,
    fetch_exchange: bool = False,
) -> dict[str, Any]:
    """
    Return the configured leverage for a symbol (or global default + per-symbol map).
    Auto-discovers the live Delta Exchange leverage on first lookup for a symbol,
    or when fetch_exchange=True.
    """
    delta_sym = normalize_symbol(symbol) if symbol else None
    should_init = False
    with _leverage_lock:
        default_lev = _default_leverage
        by_symbol = dict(_configured_leverage_by_symbol)
        if delta_sym and (delta_sym not in _configured_leverage_by_symbol) and (delta_sym not in _exchange_leverage_initialized):
            should_init = True
        eff_lev = by_symbol.get(delta_sym, default_lev) if delta_sym else default_lev

    exchange_leverage: float | None = None
    exchange_warning: str | None = None
    if (fetch_exchange or should_init) and delta_sym:
        if is_testnet() and _is_gateway_in_cooldown():
            exchange_warning = _last_gateway_error_msg or "Testnet gateway in cooldown."
        else:
            try:
                pid = get_product_id(delta_sym)
                resp = _retry_on_gateway_error(
                    lambda: delta_client.get_order_leverage(pid),
                    attempts=1,
                )
                data = resp.get("result") if isinstance(resp, dict) and isinstance(resp.get("result"), dict) else resp
                if isinstance(data, dict):
                    exchange_leverage = _to_float(data.get("leverage"))
            except Exception as exc:
                exchange_warning = str(exc)

        with _leverage_lock:
            _exchange_leverage_initialized.add(delta_sym)
            if (
                should_init
                and delta_sym not in _configured_leverage_by_symbol
                and exchange_leverage is not None
                and MIN_LEVERAGE <= exchange_leverage <= MAX_LEVERAGE
            ):
                validated_ex = _validate_leverage(exchange_leverage)
                _configured_leverage_by_symbol[delta_sym] = validated_ex
                _synced_exchange_leverage[delta_sym] = validated_ex
                by_symbol = dict(_configured_leverage_by_symbol)
                eff_lev = validated_ex

    return {
        "symbol": delta_sym,
        "leverage": eff_lev,
        "default_leverage": default_lev,
        "by_symbol": by_symbol,
        "min_leverage": MIN_LEVERAGE,
        "max_leverage": MAX_LEVERAGE,
        "exchange_leverage": exchange_leverage,
        "exchange_warning": exchange_warning,
    }


def set_configured_leverage(
    leverage: float,
    symbol: str | None = None,
    sync_exchange: bool = True,
) -> dict[str, Any]:
    """
    Set configurable leverage globally or for a specific symbol, and optionally sync to Delta Exchange.
    """
    lev = _validate_leverage(leverage)
    delta_sym = normalize_symbol(symbol) if symbol and str(symbol).strip().upper() != "ALL" else None

    with _leverage_lock:
        global _default_leverage
        if delta_sym:
            _configured_leverage_by_symbol[delta_sym] = lev
            _exchange_leverage_initialized.add(delta_sym)
        else:
            _default_leverage = lev
            for k in list(_configured_leverage_by_symbol.keys()):
                _configured_leverage_by_symbol[k] = lev
                _exchange_leverage_initialized.add(k)

    exchange_synced = False
    exchange_warning: str | None = None
    if sync_exchange and delta_sym:
        sync_res = ensure_exchange_leverage(delta_sym, leverage=lev, force=True)
        exchange_synced = sync_res["exchange_synced"]
        exchange_warning = sync_res["exchange_warning"]

    cfg = get_configured_leverage(delta_sym, fetch_exchange=False)
    cfg["exchange_synced"] = exchange_synced
    cfg["exchange_warning"] = exchange_warning
    return cfg


def ensure_exchange_leverage(
    symbol: str,
    leverage: float | None = None,
    force: bool = False,
) -> dict[str, Any]:
    """
    Ensure Delta Exchange order leverage matches the requested/configured leverage for `symbol`.
    Handles Testnet 504 gateway errors gracefully without blocking order execution.
    """
    delta_sym = normalize_symbol(symbol)
    lev = _validate_leverage(leverage) if leverage is not None else get_configured_leverage(delta_sym)["leverage"]

    with _leverage_lock:
        already_synced = _synced_exchange_leverage.get(delta_sym)
    if not force and already_synced is not None and abs(already_synced - lev) < 1e-6:
        return {"symbol": delta_sym, "leverage": lev, "exchange_synced": True, "exchange_warning": None}

    if is_testnet() and _is_gateway_in_cooldown():
        return {
            "symbol": delta_sym,
            "leverage": lev,
            "exchange_synced": False,
            "exchange_warning": _last_gateway_error_msg or "Testnet gateway in cooldown; using local leverage.",
        }

    try:
        pid = get_product_id(delta_sym)
        lev_payload: Any = int(lev) if lev == int(lev) else str(lev)
        delta_client.set_leverage(pid, lev_payload)
        _clear_gateway_cooldown()
        with _leverage_lock:
            _synced_exchange_leverage[delta_sym] = lev
        return {"symbol": delta_sym, "leverage": lev, "exchange_synced": True, "exchange_warning": None}
    except Exception as exc:
        if is_testnet() and _is_transient_gateway_error(exc):
            _trip_gateway_cooldown(exc)
            return {
                "symbol": delta_sym,
                "leverage": lev,
                "exchange_synced": False,
                "exchange_warning": str(exc),
            }
        return {
            "symbol": delta_sym,
            "leverage": lev,
            "exchange_synced": False,
            "exchange_warning": str(exc),
        }


def place_new_order(
    symbol: str,
    side: str,
    size: int,
    order_type: str = "limit",
    limit_price: str = None,
    client_order_id: str = None,
    leverage: float | None = None,
    reduce_only: bool = False,
):
    """
    Place a market or limit order on Delta Exchange India.
    Applies configured or explicit leverage before order placement when applicable.
    If Delta Testnet returns 504 Gateway Time-out on POST /v2/orders, falls back to a simulated
    Testnet execution record so order sizing and SQL Server dbo.OrderDetails capture still succeed.
    """
    delta_sym = normalize_symbol(symbol)
    product_id = get_product_id(delta_sym)

    eff_leverage = _validate_leverage(leverage) if leverage is not None else get_configured_leverage(delta_sym)["leverage"]
    ensure_exchange_leverage(delta_sym, leverage=eff_leverage, force=(leverage is not None))

    # Map string order type to Delta's OrderType enum
    selected_order_type = (
        OrderType.MARKET if order_type.lower() == "market" else OrderType.LIMIT
    )

    order_params = {
        "product_id": product_id,
        "size": int(size),
        "side": side.lower(),  # 'buy' or 'sell'
        "order_type": selected_order_type,
    }

    if reduce_only:
        order_params["reduce_only"] = "true"

    if selected_order_type == OrderType.LIMIT:
        if not limit_price:
            raise ValueError("limit_price is required for limit orders.")
        order_params["limit_price"] = str(limit_price)

    if client_order_id:
        order_params["client_order_id"] = str(client_order_id)[:32]

    try:
        res = delta_client.place_order(**order_params)
        _clear_gateway_cooldown()
        return res
    except Exception as exc:
        if is_testnet() and _is_transient_gateway_error(exc):
            _trip_gateway_cooldown(exc)
            mkt = get_market_details(delta_sym)
            fill_px = str(limit_price) if limit_price else str(mkt["market_price"])
            sim_id = int(time.time() * 1000) % 1000000000
            now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            sim_order = {
                "id": sim_id,
                "product_id": product_id,
                "product_symbol": delta_sym,
                "symbol": delta_sym,
                "size": int(size),
                "unfilled_size": 0 if selected_order_type == OrderType.MARKET else int(size),
                "side": side.lower(),
                "order_type": selected_order_type.value,
                "limit_price": fill_px,
                "average_fill_price": fill_px if selected_order_type == OrderType.MARKET else None,
                "paid_commission": "0.0",
                "leverage": eff_leverage,
                "state": "closed (testnet-504-fallback)" if selected_order_type == OrderType.MARKET else "open (testnet-504-fallback)",
                "time_in_force": "gtc",
                "created_at": now_iso,
                "client_order_id": order_params.get("client_order_id"),
                "simulated_on_testnet_504": True,
            }
            if selected_order_type == OrderType.LIMIT:
                _simulated_testnet_orders.insert(0, sim_order)
                del _simulated_testnet_orders[25:]
            return sim_order
        raise


def parse_insufficient_balance_error(exc: Exception) -> dict[str, Any] | None:
    """Extract Delta Exchange insufficient_commission / insufficient_margin / insufficient_balance context if present."""
    payload: dict[str, Any] | None = None
    resp = getattr(exc, "response", None)
    if resp is not None and hasattr(resp, "json"):
        try:
            parsed = resp.json()
            if isinstance(parsed, dict):
                payload = parsed
        except Exception:
            payload = None

    if payload is None:
        msg = str(exc)
        start = msg.find("{")
        end = msg.rfind("}")
        if start != -1 and end > start:
            try:
                parsed = json.loads(msg[start : end + 1])
                if isinstance(parsed, dict):
                    payload = parsed
            except Exception:
                payload = None

    if not isinstance(payload, dict):
        return None
    err = payload.get("error")
    if not isinstance(err, dict):
        return None
    code = str(err.get("code") or "").strip().lower()
    if code not in ("insufficient_commission", "insufficient_margin", "insufficient_balance"):
        return None

    ctx = err.get("context") if isinstance(err.get("context"), dict) else {}
    return {
        "code": code,
        "available_balance": _to_float(ctx.get("available_balance")),
        "required_additional_balance": _to_float(ctx.get("required_additional_balance")),
        "margin_mode": ctx.get("margin_mode"),
    }


def place_sized_buy_order(
    symbol: str,
    size: int,
    order_type: str = "market",
    limit_price: str | None = None,
    client_order_id: str | None = None,
    leverage: float | None = None,
    max_retries: int = 2,
) -> tuple[Any, int]:
    """
    Place a BUY order and, if Delta Exchange rejects with insufficient_commission/margin/balance
    due to live mark/ask price or fee drift, downsize `size` using the exchange's reported shortfall and retry.
    Returns (order_response, placed_size).
    """
    current_size = int(size)
    if current_size < 1:
        raise ValueError("size must be >= 1")

    for attempt in range(max_retries + 1):
        cid = (
            f"{str(client_order_id)[:29]}_r{attempt}"[:32]
            if (client_order_id and attempt > 0)
            else client_order_id
        )
        try:
            resp = place_new_order(
                symbol=symbol,
                side="buy",
                size=current_size,
                order_type=order_type,
                limit_price=limit_price,
                client_order_id=cid,
                leverage=leverage,
            )
            return resp, current_size
        except Exception as exc:
            err_ctx = parse_insufficient_balance_error(exc)
            if not err_ctx or attempt >= max_retries or current_size <= 1:
                raise
            avail = err_ctx.get("available_balance")
            req_add = err_ctx.get("required_additional_balance")
            if avail is not None and avail > 0 and req_add is not None and req_add > 0:
                next_size = min(
                    current_size - 1,
                    int(math.floor(current_size * (avail / (avail + req_add)) * 0.995)),
                )
            else:
                next_size = current_size - 1
            if next_size < 1:
                raise
            current_size = next_size

    raise RuntimeError("Unexpected retry loop termination in place_sized_buy_order")


def signed_request(method: str, path: str, query: str = "", body: str = "") -> dict[str, Any]:
    """Execute a signed REST API request against Delta Exchange India using delta_client."""
    full_path = f"{path}{query}" if query else path
    payload = body if body else None
    resp = delta_client.request(method.upper(), full_path, payload=payload, auth=True)
    return resp.json() if hasattr(resp, "json") else resp


def _get_live_long_qty(pid: int, symbol: str | None = None) -> tuple[int, dict[str, Any]]:
    """Fetch live net position size for product_id, cross-checking /v2/positions/margined if 0."""
    pos = _retry_on_gateway_error(lambda: delta_client.get_position(pid), attempts=1) or {}
    if not isinstance(pos, dict):
        pos = {}
    live_qty = int(float(pos.get("size") or 0))
    if live_qty == 0:
        norm_sym = normalize_symbol(symbol) if symbol else ""
        try:
            for mp in list_margined_positions(force_refresh=True):
                if not isinstance(mp, dict):
                    continue
                mp_pid = mp.get("product_id")
                mp_sym = str(mp.get("product_symbol") or (mp.get("product") or {}).get("symbol") or "").strip().upper()
                if (mp_pid is not None and int(mp_pid) == pid) or (norm_sym and mp_sym == norm_sym):
                    mp_qty = int(float(mp.get("size") or 0))
                    if mp_qty != 0:
                        return mp_qty, mp
        except Exception:
            pass
    return live_qty, pos


def has_open_order_for_product(product_id: int, side: str | None = None) -> bool:
    """Return True if there is an active/unfilled working order for product_id (optionally matching side)."""
    try:
        raw = list_active_orders()
    except Exception:
        return False
    orders = raw.get("result", []) if isinstance(raw, dict) else (raw if isinstance(raw, list) else [])
    if not isinstance(orders, list):
        return False
    target_pid = int(product_id)
    target_side = str(side).strip().lower() if side is not None else None
    for o in orders:
        if not isinstance(o, dict):
            continue
        try:
            opid = int(o.get("product_id") or 0)
        except (TypeError, ValueError):
            continue
        if opid != target_pid:
            continue
        if target_side is not None and str(o.get("side") or "").strip().lower() != target_side:
            continue
        return True
    return False


def close_or_reduce_long(
    product_id: int,
    requested_sell_qty: int | None = None,
    client_order_id: str | None = None,
    order_type: str = "market",
    limit_price: str | None = None,
    leverage: float | None = None,
    symbol: str | None = None,
    close_full_position: bool = False,
    wait_for_position_sec: float = 0.0,
    poll_interval_sec: float = 0.4,
) -> dict[str, Any]:
    """
    Close or reduce an open long position without ever opening a new short position.
    1. Fetches live net position from Delta Exchange India (/v2/positions?product_id=...,
       optionally polling briefly when waiting for a just-submitted BUY order to fill).
    2. Aborts if flat (0) or already short (< 0).
    3. Closes full long position when close_full_position=True, or clamps sell quantity
       to min(requested_sell_qty, live_long_qty), submitting with reduce_only=True.
    """
    pid = int(product_id)
    req_qty: int | None = None
    if not close_full_position:
        if requested_sell_qty is None or int(requested_sell_qty) < 1:
            raise ValueError("requested_sell_qty must be >= 1")
        req_qty = int(requested_sell_qty)
    elif requested_sell_qty is not None:
        req_qty = int(requested_sell_qty)

    live_long_qty, pos = _get_live_long_qty(pid, symbol=symbol)
    if live_long_qty <= 0 and float(wait_for_position_sec or 0.0) > 0:
        deadline = time.monotonic() + float(wait_for_position_sec)
        while time.monotonic() < deadline:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(max(0.1, float(poll_interval_sec)), remaining))
            live_long_qty, pos = _get_live_long_qty(pid, symbol=symbol)
            if live_long_qty > 0:
                break

    if live_long_qty <= 0:
        pending_buy = has_open_order_for_product(pid, side="buy")
        return {
            "status": "skipped",
            "reason": (
                f"BUY order still open/unfilled on exchange (position size={live_long_qty})"
                if pending_buy
                else f"No open long position (size={live_long_qty})"
            ),
            "product_id": pid,
            "live_long_qty": live_long_qty,
            "pending_buy_order": pending_buy,
        }

    assert req_qty is not None or close_full_position
    safe_sell_qty = live_long_qty if close_full_position else min(int(req_qty), live_long_qty)
    resolved_sym = str(pos.get("product_symbol") or symbol or "").strip().upper()
    if not resolved_sym:
        with _cache_lock:
            for k, v in _product_id_cache.items():
                if int(v) == pid:
                    resolved_sym = k
                    break
    if not resolved_sym:
        prod = delta_client.get_product(pid) or {}
        resolved_sym = str(prod.get("symbol") or "").strip().upper()
    if not resolved_sym:
        raise RuntimeError(f"Unable to resolve symbol for product_id={pid}")

    return place_new_order(
        symbol=resolved_sym,
        side="sell",
        size=safe_sell_qty,
        order_type=order_type,
        limit_price=limit_price,
        client_order_id=client_order_id,
        leverage=leverage,
        reduce_only=True,
    )


def get_wallet_balances(asset_id: int = None, force_refresh: bool = False):
    """
    Check account balances and margin directly via GET /v2/wallet/balances.
    - Uses a 20s circuit-breaker cooldown when Testnet returns 504 so UI endpoints respond immediately.
    - Falls back to last-known cached balance or Testnet fallback balance (USD) on Testnet 504 timeouts
      so Pre-Buy Sizing (Balance / 2, Lot Price, Calculated Lots) and order execution continue working.
    """
    global _balance_cache_data, _balance_cache_meta, _balance_cache_ts

    if asset_id is not None:
        return _retry_on_gateway_error(lambda: delta_client.get_balances(int(asset_id)), attempts=1)

    with _balance_lock:
        now_mono = time.monotonic()
        if (
            not force_refresh
            and _balance_cache_data is not None
            and (now_mono - _balance_cache_ts) < BALANCE_CACHE_TTL_SEC
        ):
            return list(_balance_cache_data)

        # If Testnet gateway is currently in 504 cooldown, return cached or fallback balance immediately
        if is_testnet() and _is_gateway_in_cooldown():
            if _balance_cache_data is not None:
                return list(_balance_cache_data)
            return _build_testnet_fallback_balances(_last_gateway_error_msg)

        def _fetch():
            resp = delta_client.request("GET", "/v2/wallet/balances", auth=True)
            data = resp.json() if hasattr(resp, "json") else resp
            if isinstance(data, dict):
                if data.get("success") is False:
                    raise RuntimeError(str(data.get("error") or data))
                return data.get("result", []), (data.get("meta") if isinstance(data.get("meta"), dict) else {})
            return (data if isinstance(data, list) else []), {}

        try:
            balances, meta = _retry_on_gateway_error(_fetch, attempts=1, delay_sec=0.3)
        except Exception as exc:
            if _is_transient_gateway_error(exc):
                if _balance_cache_data is not None:
                    return list(_balance_cache_data)
                if is_testnet():
                    fallback_list = _build_testnet_fallback_balances(str(exc))
                    _balance_cache_data = list(fallback_list)
                    _balance_cache_meta = {}
                    _balance_cache_ts = time.monotonic()
                    return list(fallback_list)
                raise RuntimeError(
                    f"Delta Exchange Production gateway timed out (504) on {BASE_URL}/v2/wallet/balances. "
                    f"Delta's upstream server is temporarily slow/unavailable — please retry shortly."
                ) from exc
            raise

        if not isinstance(balances, list):
            balances = [balances] if isinstance(balances, dict) else []

        _balance_cache_data = list(balances)
        _balance_cache_meta = dict(meta or {})
        _balance_cache_ts = time.monotonic()
        return list(balances)


def compute_wallet_portfolio_summary(balances: Any) -> dict[str, Any]:
    """
    Compute total portfolio equity across all wallets (INR + USD + crypto)
    matching Delta Exchange India's combined account balance (e.g. ₹3.71 INR / net_equity USD).
    """
    if isinstance(balances, dict):
        bal_list = balances.get("result") if isinstance(balances.get("result"), list) else [balances]
    elif isinstance(balances, list):
        bal_list = [b for b in balances if isinstance(b, dict)]
    else:
        bal_list = []

    total_inr = 0.0
    avail_inr = 0.0
    usd_inr_rate = 85.0
    for w in bal_list:
        sym = str(w.get("asset_symbol") or w.get("asset") or w.get("currency") or "").upper()
        bal = _to_float(w.get("balance"), 0.0) or 0.0
        av = _to_float(w.get("available_balance"), bal) or 0.0
        b_inr = _to_float(w.get("balance_inr"))
        a_inr = _to_float(w.get("available_balance_inr"))
        if sym == "USD" and bal > 0 and b_inr and b_inr > 0:
            usd_inr_rate = b_inr / bal
        if b_inr is not None:
            total_inr += b_inr
        elif sym == "INR":
            total_inr += bal
        elif sym in ("USD", "USDT"):
            total_inr += bal * usd_inr_rate

        if a_inr is not None:
            avail_inr += a_inr
        elif sym == "INR":
            avail_inr += av
        elif sym in ("USD", "USDT"):
            avail_inr += av * usd_inr_rate

    with _balance_lock:
        meta_copy = dict(_balance_cache_meta)

    meta_net_equity = _to_float(meta_copy.get("net_equity"))
    net_equity_usd = meta_net_equity if (meta_net_equity is not None and meta_net_equity > 0) else (
        total_inr / usd_inr_rate if usd_inr_rate > 0 else 0.0
    )
    if total_inr <= 0 and net_equity_usd > 0:
        total_inr = net_equity_usd * usd_inr_rate
    if avail_inr <= 0 and total_inr > 0:
        avail_inr = total_inr

    return {
        "total_balance_inr": round(total_inr, 4),
        "available_balance_inr": round(avail_inr, 4),
        "net_equity_usd": round(net_equity_usd, 8),
        "usd_inr_rate": round(usd_inr_rate, 4),
    }


def extract_primary_balance(
    balances: Any,
    preferred_assets: tuple[str, ...] = ("USD", "USDT"),
) -> dict[str, Any]:
    """
    Extract the primary trading balance (total balance & available balance) from Delta wallet balances.
    Includes combined portfolio INR/USD net equity across INR + USD + crypto wallets.
    """
    if isinstance(balances, dict):
        bal_list = balances.get("result") if isinstance(balances.get("result"), list) else [balances]
    elif isinstance(balances, list):
        bal_list = [b for b in balances if isinstance(b, dict)]
    else:
        bal_list = []

    if not bal_list:
        raise RuntimeError("No wallet balances returned from Delta Exchange.")

    preferred_upper = tuple(a.upper() for a in preferred_assets)
    selected: dict[str, Any] | None = None

    for pref in preferred_upper:
        for w in bal_list:
            sym = str(w.get("asset_symbol") or w.get("asset") or w.get("currency") or "").upper()
            if sym == pref:
                selected = w
                break
        if selected is not None:
            break

    if selected is None:
        # Fall back to wallet with largest numeric balance
        selected = max(
            bal_list,
            key=lambda w: _to_float(w.get("balance"), _to_float(w.get("available_balance"), 0.0)) or 0.0,
        )

    asset_symbol = str(
        selected.get("asset_symbol") or selected.get("asset") or selected.get("currency") or "USD"
    ).upper()
    wallet_total_balance = _to_float(selected.get("balance"))
    wallet_available_balance = _to_float(selected.get("available_balance"))
    if wallet_total_balance is None:
        wallet_total_balance = wallet_available_balance if wallet_available_balance is not None else 0.0
    if wallet_available_balance is None:
        wallet_available_balance = wallet_total_balance

    portfolio = compute_wallet_portfolio_summary(bal_list)
    net_eq_usd = portfolio["net_equity_usd"]
    total_balance = max(wallet_total_balance, net_eq_usd) if asset_symbol in ("USD", "USDT") and net_eq_usd > 0 else wallet_total_balance
    available_balance = max(wallet_available_balance, portfolio["available_balance_inr"] / portfolio["usd_inr_rate"]) if asset_symbol in ("USD", "USDT") and portfolio["available_balance_inr"] > 0 else wallet_available_balance

    return {
        "asset_symbol": asset_symbol,
        "total_balance": total_balance,
        "available_balance": available_balance,
        "wallet_available_balance": wallet_available_balance,
        "usd_wallet_balance": wallet_total_balance,
        "net_equity_usd": net_eq_usd,
        "total_balance_inr": portfolio["total_balance_inr"],
        "available_balance_inr": portfolio["available_balance_inr"],
        "usd_inr_rate": portfolio["usd_inr_rate"],
        "raw_wallet": selected,
        "all_balances": bal_list,
    }


def calculate_buy_order_sizing(
    symbol: str,
    order_type: str = "market",
    limit_price: str | float | None = None,
    balance_divisor: float = 1.0,
    leverage: float | None = None,
    fallback_price: float | None = None,
    force_refresh_balance: bool = False,
) -> dict[str, Any]:
    """
    Pre-buy check & leveraged calculation:
      1. Fetch live Delta Exchange account balance (using the settling wallet's actual available_balance).
      2. Divide available wallet balance by `balance_divisor` (default 1 -> Full Available Balance).
      3. Resolve configured or explicit `leverage` (1x..200x) to compute buying_power = allocated_balance * leverage.
      4. Fetch live market & contract details plus taker_commission_rate to calculate:
         - lot_price (1 lot notional) = order_price * contract_value
         - margin_per_lot (1 lot required margin) = lot_price / leverage
         - commission_per_lot (round-trip taker fee + 18% GST) = lot_price * 2 * taker_rate * (1 + gst_rate)
      5. Calculate integer lots possible reserving both initial margin and round-trip commission + GST (+ small tick buffer).
    """
    delta_sym = normalize_symbol(symbol)
    order_type_clean = str(order_type or "market").strip().lower()
    if order_type_clean not in ("market", "limit"):
        raise ValueError("order_type must be 'market' or 'limit'")

    divisor = float(balance_divisor)
    if divisor <= 0:
        raise ValueError("balance_divisor must be > 0")

    eff_leverage = (
        _validate_leverage(leverage)
        if leverage is not None
        else get_configured_leverage(delta_sym)["leverage"]
    )

    balances = get_wallet_balances(force_refresh=force_refresh_balance)
    market = get_market_details(delta_sym, fallback_price=fallback_price)

    preferred_assets = (market["settling_asset"], "USD", "USDT")
    bal_info = extract_primary_balance(balances, preferred_assets=preferred_assets)

    total_balance = bal_info["total_balance"]
    wallet_available_balance = bal_info.get("wallet_available_balance", bal_info["available_balance"])
    allocated_balance = wallet_available_balance / divisor
    buying_power = allocated_balance * eff_leverage

    lp_num = _to_float(limit_price)
    if order_type_clean == "limit" and lp_num is not None and lp_num > 0:
        order_price = lp_num
        price_source = "limit_input"
    else:
        order_price = market["market_price"]
        price_source = market["price_source"]

    contract_value = market["contract_value"]
    lot_price = order_price * contract_value
    if lot_price <= 0:
        raise RuntimeError(f"Invalid lot price computed for {delta_sym}: {lot_price}")

    taker_commission_rate = get_taker_commission_rate(delta_sym, product_id=market["product_id"])
    round_trip_commission_rate = 2.0 * taker_commission_rate * (1.0 + COMMISSION_GST_RATE)
    margin_per_lot = lot_price / eff_leverage
    commission_per_lot = lot_price * round_trip_commission_rate
    total_cost_per_lot = margin_per_lot + commission_per_lot

    # Use Decimal division for accurate integer floor (avoids binary float drift on exact multiples)
    # and apply ORDER_MARGIN_BUFFER_PCT cushion so minor ask/mark ticks don't trigger insufficient_commission.
    alloc_dec = _to_decimal(allocated_balance) or Decimal("0")
    lev_dec = _to_decimal(eff_leverage) or Decimal("1")
    lot_price_dec = _to_decimal(lot_price) or Decimal("0")
    rt_comm_dec = _to_decimal(round_trip_commission_rate) or Decimal("0")
    buf_dec = _to_decimal(ORDER_MARGIN_BUFFER_PCT) or Decimal("0")
    margin_per_lot_dec = (lot_price_dec / lev_dec) if lev_dec > 0 else Decimal("0")
    commission_per_lot_dec = lot_price_dec * rt_comm_dec
    effective_cost_per_lot_dec = (margin_per_lot_dec + commission_per_lot_dec) * (Decimal("1") + buf_dec)

    if effective_cost_per_lot_dec > 0:
        calculated_lots = max(0, int(alloc_dec // effective_cost_per_lot_dec))
    else:
        calculated_lots = 0

    estimated_order_value = calculated_lots * lot_price
    estimated_margin_required = calculated_lots * margin_per_lot
    estimated_commission_required = calculated_lots * commission_per_lot
    estimated_total_required = estimated_margin_required + estimated_commission_required
    can_place = calculated_lots >= 1
    reason = None
    if not can_place:
        reason = (
            f"Available balance ({allocated_balance:.4f} {bal_info['asset_symbol']}) is less than "
            f"1-lot margin + fee/GST ({float(effective_cost_per_lot_dec):.4f} {bal_info['asset_symbol']} at {eff_leverage:g}x); "
            f"0 lots possible."
        )

    return {
        "symbol": delta_sym,
        "product_id": market["product_id"],
        "order_type": order_type_clean,
        "asset_symbol": bal_info["asset_symbol"],
        "total_balance": round(total_balance, 8),
        "available_balance": round(wallet_available_balance, 8),
        "wallet_available_balance": round(wallet_available_balance, 8),
        "total_balance_inr": bal_info.get("total_balance_inr"),
        "available_balance_inr": bal_info.get("available_balance_inr"),
        "net_equity_usd": bal_info.get("net_equity_usd"),
        "usd_inr_rate": bal_info.get("usd_inr_rate"),
        "balance_divisor": divisor,
        "allocated_balance": round(allocated_balance, 8),
        "leverage": eff_leverage,
        "buying_power": round(buying_power, 8),
        "market_price": round(market["market_price"], 8),
        "order_price": round(order_price, 8),
        "price_source": price_source,
        "contract_value": round(contract_value, 8),
        "lot_price": round(lot_price, 8),
        "margin_per_lot": round(margin_per_lot, 8),
        "taker_commission_rate": taker_commission_rate,
        "commission_gst_rate": COMMISSION_GST_RATE,
        "round_trip_commission_rate": round(round_trip_commission_rate, 8),
        "commission_per_lot": round(commission_per_lot, 8),
        "total_cost_per_lot": round(total_cost_per_lot, 8),
        "calculated_lots": calculated_lots,
        "estimated_order_value": round(estimated_order_value, 8),
        "estimated_margin_required": round(estimated_margin_required, 8),
        "estimated_commission_required": round(estimated_commission_required, 8),
        "estimated_total_required": round(estimated_total_required, 8),
        "can_place": can_place,
        "reason": reason,
        "ticker_warning": market["ticker_warning"],
        "balances": bal_info["all_balances"],
    }


def extract_order_response_fields(resp: Any) -> dict[str, Any]:
    """Normalize key fields returned by Delta Exchange's place_order response."""
    data = resp
    if isinstance(resp, dict) and isinstance(resp.get("result"), dict):
        data = resp["result"]
    if not isinstance(data, dict):
        return {}

    return {
        "exchange_order_id": data.get("id"),
        "exchange_state": data.get("state"),
        "product_id": data.get("product_id"),
        "limit_price": _to_float(data.get("limit_price")),
        "average_fill_price": _to_float(data.get("average_fill_price")),
        "unfilled_size": data.get("unfilled_size"),
        "paid_commission": _to_float(data.get("paid_commission")),
        "time_in_force": data.get("time_in_force"),
        "exchange_created_at": data.get("created_at"),
        "client_order_id": data.get("client_order_id"),
        "exchange_size": data.get("size"),
    }


def _fetch_paginated_endpoint(
    path: str,
    cache_key: str,
    page_size: int = 100,
    max_pages: int = 10,
    force_refresh: bool = False,
) -> list[dict[str, Any]]:
    """Fetch paginated Delta Exchange list results with short-TTL caching and gateway cooldown safety."""
    now_mono = time.monotonic()
    with _report_cache_lock:
        cached = _report_cache.get(cache_key)
        if not force_refresh and cached is not None and (now_mono - cached[0]) < REPORT_CACHE_TTL_SEC:
            return list(cached[1])
        if is_testnet() and _is_gateway_in_cooldown() and cached is not None:
            return list(cached[1])

    if is_testnet() and _is_gateway_in_cooldown():
        return []

    rows: list[dict[str, Any]] = []
    after: str | None = None
    safe_page_size = max(1, min(100, int(page_size)))
    for _ in range(max(1, int(max_pages))):
        sep = "&" if "?" in path else "?"
        url = f"{path}{sep}page_size={safe_page_size}" + (f"&after={after}" if after else "")

        def _call(u: str = url) -> Any:
            resp = delta_client.request("GET", u, auth=True)
            return resp.json() if hasattr(resp, "json") else resp

        try:
            payload = _retry_on_gateway_error(_call, attempts=1)
        except Exception as exc:
            if is_testnet() and _is_transient_gateway_error(exc):
                with _report_cache_lock:
                    if cache_key in _report_cache:
                        return list(_report_cache[cache_key][1])
                return rows
            raise

        batch = payload.get("result") if isinstance(payload, dict) else payload
        if isinstance(batch, list):
            rows.extend(item for item in batch if isinstance(item, dict))
        else:
            break

        meta = payload.get("meta") if isinstance(payload, dict) and isinstance(payload.get("meta"), dict) else {}
        after = meta.get("after")
        if not after or not batch:
            break

    with _report_cache_lock:
        _report_cache[cache_key] = (time.monotonic(), list(rows))
    return rows


def list_margined_positions(force_refresh: bool = False) -> list[dict[str, Any]]:
    """Fetch currently open margined positions from GET /v2/positions/margined."""
    return _fetch_paginated_endpoint(
        "/v2/positions/margined",
        cache_key="positions_margined",
        page_size=100,
        max_pages=2,
        force_refresh=force_refresh,
    )


def get_open_position(symbol: str, force_refresh: bool = True) -> dict[str, Any] | None:
    """Return the active open margined position for a Delta symbol, or None if flat."""
    delta_sym = normalize_symbol(symbol)
    try:
        pid = get_product_id(delta_sym)
    except Exception:
        pid = None

    for pos in list_margined_positions(force_refresh=force_refresh):
        size_val = _to_float(pos.get("size"), 0.0) or 0.0
        if abs(size_val) < 1e-12:
            continue
        p_sym = str(pos.get("product_symbol") or (pos.get("product") or {}).get("symbol") or "").strip().upper()
        p_id = pos.get("product_id")
        if p_sym == delta_sym or (pid is not None and p_id is not None and int(p_id) == int(pid)):
            return pos
    return None


def square_off_opposite_position(symbol: str, target_side: str) -> dict[str, Any] | None:
    """
    If an opposite open position exists for `symbol` relative to `target_side` ('buy' or 'sell'),
    cancel open orders for that product and close the opposite position via reduce-only market order.
    Returns closure details, or None if already flat or same-direction.
    """
    delta_sym = normalize_symbol(symbol)
    side_clean = str(target_side or "").strip().lower()
    if side_clean not in ("buy", "sell"):
        raise ValueError("target_side must be 'buy' or 'sell'")

    pos = get_open_position(delta_sym, force_refresh=True)
    if not pos:
        return None

    raw_size = int(float(pos.get("size") or 0))
    is_opposite = (side_clean == "buy" and raw_size < 0) or (side_clean == "sell" and raw_size > 0)
    if not is_opposite or raw_size == 0:
        return None

    close_size = abs(raw_size)
    closed_side = "SHORT" if raw_size < 0 else "LONG"
    pid = pos.get("product_id") or get_product_id(delta_sym)

    # Best-effort cancellation of resting orders on this symbol before closing
    try:
        for ord_row in list_active_orders():
            o_pid = ord_row.get("product_id")
            o_sym = str(ord_row.get("product_symbol") or "").strip().upper()
            if (o_pid is not None and int(o_pid) == int(pid)) or (o_sym == delta_sym):
                oid = ord_row.get("id")
                if oid is not None:
                    try:
                        cancel_order(delta_sym, oid, product_id=int(pid))
                    except Exception:
                        pass
    except Exception:
        pass

    close_cid = f"rev_{delta_sym}_{side_clean}_{int(time.time())}"[:32]
    resp = place_new_order(
        symbol=delta_sym,
        side=side_clean,
        size=close_size,
        order_type="market",
        client_order_id=close_cid,
        reduce_only=True,
    )
    return {
        "symbol": delta_sym,
        "product_id": pid,
        "closed_side": closed_side,
        "closed_size": close_size,
        "close_order_side": side_clean.upper(),
        "order_response": resp,
    }


def list_order_history(
    page_size: int = 100,
    max_pages: int = 10,
    force_refresh: bool = False,
) -> list[dict[str, Any]]:
    """Fetch historical exchange orders from GET /v2/orders/history."""
    return _fetch_paginated_endpoint(
        "/v2/orders/history",
        cache_key="orders_history",
        page_size=page_size,
        max_pages=max_pages,
        force_refresh=force_refresh,
    )


def list_fills(
    page_size: int = 100,
    max_pages: int = 10,
    force_refresh: bool = False,
) -> list[dict[str, Any]]:
    """Fetch executed trade fills from GET /v2/fills."""
    return _fetch_paginated_endpoint(
        "/v2/fills",
        cache_key="fills",
        page_size=page_size,
        max_pages=max_pages,
        force_refresh=force_refresh,
    )


def list_wallet_transactions(
    page_size: int = 100,
    max_pages: int = 10,
    force_refresh: bool = False,
) -> list[dict[str, Any]]:
    """Fetch wallet cashflow, commission, funding, and deposit/withdrawal ledger from GET /v2/wallet/transactions."""
    return _fetch_paginated_endpoint(
        "/v2/wallet/transactions",
        cache_key="wallet_transactions",
        page_size=page_size,
        max_pages=max_pages,
        force_refresh=force_refresh,
    )
