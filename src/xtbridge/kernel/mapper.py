"""大 QMT 原始对象 <-> miniQMT 字段与枚举映射器。

关键字段口径约束：
- 清洗 C++ 极值哨兵（``>= 2147483647`` / ``1.7976931348623157e+308`` / NaN / Inf）
- ``CAccountDetail.m_strStatus`` 中文状态字符串映射为 ``ACCOUNT_STATUS_*``
- ``COrderDetail.strategy_name`` 取自 ``m_xtTag.m_strStrategyName``（严禁取 ``m_strOptName``）
- ``PassorderArguments``（``orderError_callback``）的 ``userOrderId`` 存放在 ``strategyName`` 字段
"""

from __future__ import annotations

import datetime
import math
import re
from typing import Any, TypedDict

from .. import xtconstant as _xtconst


class OrderDict(TypedDict):
    account_type: int
    account_id: str
    stock_code: str
    order_id: int
    order_sysid: str
    order_time: int
    order_type: int
    order_volume: int
    price_type: int
    price: float
    traded_volume: int
    traded_price: float
    order_status: int
    status_msg: str
    strategy_name: str
    order_remark: str
    direction: int
    offset_flag: int
    secu_account: str
    instrument_name: str


INT_SENTINEL = 2_147_483_647
FLOAT_SENTINEL = 1e100

SUPPORTED_STOCK_PRICE_TYPES: frozenset[int] = frozenset({5, 11, 42, 43, 44, 45, 46, 47, 48})
BROKER_PRICE_TYPE_TO_MINI: dict[int, int] = {
    49: _xtconst.LATEST_PRICE,
    50: _xtconst.FIX_PRICE,
}
CANCELABLE_ORDER_STATUSES: frozenset[int] = frozenset(
    {
        _xtconst.ORDER_UNREPORTED,
        _xtconst.ORDER_WAIT_REPORTING,
        _xtconst.ORDER_REPORTED,
        _xtconst.ORDER_PART_SUCC,
    }
)
TERMINAL_ORDER_STATUSES: frozenset[int] = frozenset(
    {
        _xtconst.ORDER_PART_CANCEL,
        _xtconst.ORDER_CANCELED,
        _xtconst.ORDER_SUCCEEDED,
        _xtconst.ORDER_JUNK,
    }
)

_OFFSET_TO_ORDER_TYPE: dict[int, int] = {
    _xtconst.OFFSET_FLAG_OPEN: _xtconst.STOCK_BUY,
    _xtconst.OFFSET_FLAG_CLOSE: _xtconst.STOCK_SELL,
}

_EXACT_ACCOUNT_STATUS: dict[str, int] = {
    "正常": _xtconst.ACCOUNT_STATUS_OK,
    "登录成功": _xtconst.ACCOUNT_STATUS_OK,
    "已登录": _xtconst.ACCOUNT_STATUS_OK,
    "连接中": _xtconst.ACCOUNT_STATUS_WAITING_LOGIN,
    "登录中": _xtconst.ACCOUNT_STATUSING,
    "登陆中": _xtconst.ACCOUNT_STATUSING,
    "登录失败": _xtconst.ACCOUNT_STATUS_FAIL,
    "失败": _xtconst.ACCOUNT_STATUS_FAIL,
    "断开": _xtconst.ACCOUNT_STATUS_FAIL,
    "初始化中": _xtconst.ACCOUNT_STATUS_INITING,
    "数据刷新校正中": _xtconst.ACCOUNT_STATUS_CORRECTING,
    "校正中": _xtconst.ACCOUNT_STATUS_CORRECTING,
    "收盘后": _xtconst.ACCOUNT_STATUS_CLOSED,
}

_KEYWORD_ACCOUNT_STATUS: tuple[tuple[tuple[str, ...], int], ...] = (
    (("失败", "断开"), _xtconst.ACCOUNT_STATUS_FAIL),
    (("校正",), _xtconst.ACCOUNT_STATUS_CORRECTING),
    (("初始化",), _xtconst.ACCOUNT_STATUS_INITING),
    (("登录中", "登陆中"), _xtconst.ACCOUNT_STATUSING),
    (("连接中",), _xtconst.ACCOUNT_STATUS_WAITING_LOGIN),
    (("收盘",), _xtconst.ACCOUNT_STATUS_CLOSED),
    (("正常", "成功", "已登录"), _xtconst.ACCOUNT_STATUS_OK),
)

_REMARK_RE = re.compile(r"^q(\d+)(?:\|(.*))?$", re.DOTALL)
_STOCK_CODE_RE = re.compile(r"^\d{6}\.(SH|SZ|BJ)$")


def safe_getattr(obj: Any, name: str, default: Any = None) -> Any:
    """安全读取属性，屏蔽缺失属性或 C++ getter 异常。"""
    if obj is None:
        return default
    try:
        val = getattr(obj, name, default)
    except Exception:
        return default
    return default if val is None else val


def clean_int(val: Any, default: int = 0) -> int:
    """清洗整型值，将 C++ 极值哨兵视为未设置。"""
    if val is None or isinstance(val, bool):
        return default
    try:
        iv = int(val)
    except (TypeError, ValueError):
        return default
    if iv >= INT_SENTINEL or iv <= -INT_SENTINEL:
        return default
    return iv


def clean_float(val: Any, default: float = 0.0) -> float:
    """清洗浮点值，过滤 NaN / Inf / C++ DBL_MAX 哨兵。"""
    if val is None or isinstance(val, bool):
        return default
    try:
        fv = float(val)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(fv) or abs(fv) > FLOAT_SENTINEL:
        return default
    return fv


def clean_str(val: Any, default: str = "") -> str:
    if val is None:
        return default
    try:
        return str(val)
    except Exception:
        return default


def _attr_str(obj: Any, name: str, default: str = "") -> str:
    return clean_str(safe_getattr(obj, name), default)


def _attr_int(obj: Any, name: str, default: int = 0) -> int:
    return clean_int(safe_getattr(obj, name), default)


def _attr_float(obj: Any, name: str, default: float = 0.0) -> float:
    return clean_float(safe_getattr(obj, name), default)


def _attr_stock_code(obj: Any) -> str:
    return normalize_stock_code(
        safe_getattr(obj, "m_strInstrumentID"),
        safe_getattr(obj, "m_strExchangeID"),
    )


def _first_attr(obj: Any, *names: str) -> Any:
    for name in names:
        val = safe_getattr(obj, name)
        if val is not None:
            return val
    return None


def _broker_account_type(acc_obj: Any) -> int:
    broker_type = _attr_int(acc_obj, "m_nBrokerType", _xtconst.SECURITY_ACCOUNT)
    return broker_type if broker_type > 0 else _xtconst.SECURITY_ACCOUNT


def is_valid_stock_code(stock_code: str) -> bool:
    return bool(_STOCK_CODE_RE.match(stock_code))


def normalize_stock_code(instrument_id: Any, exchange_id: Any) -> str:
    inst = clean_str(instrument_id).strip()
    exch = clean_str(exchange_id).strip()
    if not inst or "." in inst or not exch:
        return inst
    return f"{inst}.{exch}"


def market_from_stock_code(stock_code: str) -> int:
    if "." not in stock_code:
        return -1
    return _xtconst.MARKET_STR_TO_ENUM_MAPPING.get(stock_code.rsplit(".", 1)[1].upper(), -1)


def parse_market(raw_market: Any) -> int:
    if isinstance(raw_market, int) and not isinstance(raw_market, bool):
        return raw_market
    if isinstance(raw_market, str) and (cleaned := raw_market.strip()):
        return _xtconst.MARKET_STR_TO_ENUM_MAPPING.get(cleaned.upper(), -1)
    return -1


def parse_qmt_timestamp(date_val: Any, time_val: Any) -> int:
    """将 YYYYMMDD + HHMMSS 解析为本地时区 Unix 秒级时间戳，失败回退 0。"""
    d = clean_str(date_val).strip()
    t = clean_str(time_val).strip()
    if len(d) != 8 or not d.isdigit() or not t.isdigit():
        return 0
    t = t.zfill(6)
    if len(t) != 6:
        return 0
    try:
        dt = datetime.datetime(
            int(d[0:4]),
            int(d[4:6]),
            int(d[6:8]),
            int(t[0:2]),
            int(t[2:4]),
            int(t[4:6]),
        )
        return int(dt.timestamp())
    except ValueError:
        return 0


def encode_remark(order_id: int, order_remark: str = "") -> str:
    return f"q{order_id}|{order_remark}"


def decode_remark(raw_remark: Any) -> tuple[int | None, str]:
    text = clean_str(raw_remark)
    match = _REMARK_RE.match(text)
    if not match:
        return None, text
    return int(match.group(1)), match.group(2) or ""


def _resolve_remark(obj: Any, override: str | None) -> str:
    if override is not None:
        return override
    return decode_remark(safe_getattr(obj, "m_strRemark"))[1]


def map_account_status_str(raw_status: Any) -> int:
    """将大 QMT 中文账号状态字符串映射为 ``ACCOUNT_STATUS_*`` 整数常量。"""
    status_str = clean_str(raw_status).strip()
    if not status_str:
        return _xtconst.ACCOUNT_STATUS_INVALID
    if (exact := _EXACT_ACCOUNT_STATUS.get(status_str)) is not None:
        return exact
    for keywords, mapped in _KEYWORD_ACCOUNT_STATUS:
        if any(kw in status_str for kw in keywords):
            return mapped
    return _xtconst.ACCOUNT_STATUS_INVALID


def _map_order_type(obj: Any) -> int:
    op_type = _attr_int(obj, "m_nOpType", -1)
    if op_type in (_xtconst.STOCK_BUY, _xtconst.STOCK_SELL):
        return op_type
    offset = _attr_int(obj, "m_nOffsetFlag", -1)
    return _OFFSET_TO_ORDER_TYPE.get(offset, max(0, op_type))


def _extract_xt_tag_strategy_name(order_obj: Any) -> str:
    return _attr_str(safe_getattr(order_obj, "m_xtTag"), "m_strStrategyName")


def map_asset(acc_obj: Any) -> dict[str, Any]:
    available = _attr_float(acc_obj, "m_dAvailable")
    frozen_cash = _attr_float(acc_obj, "m_dFrozenCash")
    market_value = _attr_float(acc_obj, "m_dInstrumentValue")
    total_asset = _attr_float(acc_obj, "m_dBalance")
    fetch_balance = _attr_float(acc_obj, "m_dFetchBalance")

    # 部分券商（如中航证券大 QMT）挂单冻结期间 m_dAvailable 未扣减 m_dFrozenCash；
    # 对比总资产恒等式误差自动判断是否需要扣减，避免对已扣减券商重复扣减。
    cash = available
    if frozen_cash > 0.0 and total_asset > 0.0:
        err_not_deducted = abs((available + market_value) - total_asset)
        err_deducted = abs((available + frozen_cash + market_value) - total_asset)
        if err_not_deducted < err_deducted:
            cash = max(0.0, round(available - frozen_cash, 6))

    return {
        "account_type": _broker_account_type(acc_obj),
        "account_id": _attr_str(acc_obj, "m_strAccountID"),
        "cash": cash,
        "frozen_cash": frozen_cash,
        "market_value": market_value,
        "total_asset": total_asset,
        "fetch_balance": fetch_balance,
    }


def map_account_status(acc_obj: Any) -> dict[str, Any]:
    return {
        "account_type": _broker_account_type(acc_obj),
        "account_id": _attr_str(acc_obj, "m_strAccountID"),
        "status": map_account_status_str(safe_getattr(acc_obj, "m_strStatus")),
    }


def map_account_info(
    acc_obj: Any | None,
    *,
    account_id: str = "",
    fallback_status: int = _xtconst.ACCOUNT_STATUS_INVALID,
) -> dict[str, Any]:
    acct_type = _broker_account_type(acc_obj)
    login_status = (
        fallback_status
        if acc_obj is None
        else map_account_status_str(safe_getattr(acc_obj, "m_strStatus"))
    )
    return {
        "account_type": acct_type,
        "account_id": _attr_str(acc_obj, "m_strAccountID") or account_id,
        "broker_type": acct_type,
        "platform_id": _attr_int(acc_obj, "m_nPlatformID"),
        "account_classification": _attr_int(acc_obj, "m_nAccountClassification"),
        "login_status": login_status,
    }


def map_position(pos_obj: Any) -> dict[str, Any]:
    avg_price = _attr_float(pos_obj, "m_dOpenPrice")
    avg_open_price = _attr_float(pos_obj, "m_dAvgOpenPrice")
    return {
        "account_type": _xtconst.SECURITY_ACCOUNT,
        "account_id": _attr_str(pos_obj, "m_strAccountID"),
        "stock_code": _attr_stock_code(pos_obj),
        "volume": _attr_int(pos_obj, "m_nVolume"),
        "can_use_volume": _attr_int(pos_obj, "m_nCanUseVolume"),
        "open_price": avg_open_price if avg_open_price > 0.0 else avg_price,
        "market_value": clean_float(_first_attr(pos_obj, "m_dMarketValue", "m_dInstrumentValue")),
        "frozen_volume": _attr_int(pos_obj, "m_nFrozenVolume"),
        "on_road_volume": _attr_int(pos_obj, "m_nOnRoadVolume"),
        "yesterday_volume": _attr_int(pos_obj, "m_nYesterdayVolume"),
        "avg_price": avg_price,
        "direction": _attr_int(pos_obj, "m_nDirection", _xtconst.DIRECTION_FLAG_LONG),
        "last_price": _attr_float(pos_obj, "m_dLastPrice"),
        "profit_rate": _attr_float(pos_obj, "m_dProfitRate"),
        "secu_account": _attr_str(pos_obj, "m_strStockHolder"),
        "instrument_name": _attr_str(pos_obj, "m_strInstrumentName"),
        "float_profit": clean_float(_first_attr(pos_obj, "m_dFloatProfit", "m_dPositionProfit")),
        "open_date": _attr_str(pos_obj, "m_strOpenDate"),
        "position_profit": _attr_float(pos_obj, "m_dPositionProfit"),
    }


def map_order(
    order_obj: Any,
    *,
    order_id: int,
    order_remark: str | None = None,
    strategy_name: str | None = None,
    price_type: int | None = None,
) -> OrderDict:
    if price_type is None:
        broker_pt = _attr_int(order_obj, "m_nOrderPriceType", -1)
        price_type = BROKER_PRICE_TYPE_TO_MINI.get(broker_pt, broker_pt)

    return {
        "account_type": _xtconst.SECURITY_ACCOUNT,
        "account_id": _attr_str(order_obj, "m_strAccountID"),
        "stock_code": _attr_stock_code(order_obj),
        "order_id": order_id,
        "order_sysid": _attr_str(order_obj, "m_strOrderSysID"),
        "order_time": parse_qmt_timestamp(
            safe_getattr(order_obj, "m_strInsertDate"),
            safe_getattr(order_obj, "m_strInsertTime"),
        ),
        "order_type": _map_order_type(order_obj),
        "order_volume": _attr_int(order_obj, "m_nVolumeTotalOriginal"),
        "price_type": price_type,
        "price": _attr_float(order_obj, "m_dLimitPrice"),
        "traded_volume": _attr_int(order_obj, "m_nVolumeTraded"),
        "traded_price": _attr_float(order_obj, "m_dTradedPrice"),
        "order_status": _attr_int(order_obj, "m_nOrderStatus", _xtconst.ORDER_UNKNOWN),
        "status_msg": _attr_str(order_obj, "m_strCancelInfo")
        or _attr_str(order_obj, "m_strErrorMsg"),
        "strategy_name": (
            strategy_name if strategy_name is not None else _extract_xt_tag_strategy_name(order_obj)
        ),
        "order_remark": _resolve_remark(order_obj, order_remark),
        "direction": _attr_int(order_obj, "m_nDirection", _xtconst.DIRECTION_FLAG_LONG),
        "offset_flag": _attr_int(order_obj, "m_nOffsetFlag", _xtconst.OFFSET_FLAG_OPEN),
        "secu_account": "",
        "instrument_name": _attr_str(order_obj, "m_strInstrumentName"),
    }


def map_trade(
    deal_obj: Any,
    *,
    order_id: int,
    order_remark: str | None = None,
    strategy_name: str = "",
) -> dict[str, Any]:
    return {
        "account_type": _xtconst.SECURITY_ACCOUNT,
        "account_id": _attr_str(deal_obj, "m_strAccountID"),
        "stock_code": _attr_stock_code(deal_obj),
        "order_type": _map_order_type(deal_obj),
        "traded_id": _attr_str(deal_obj, "m_strTradeID"),
        "traded_time": parse_qmt_timestamp(
            safe_getattr(deal_obj, "m_strTradeDate"),
            safe_getattr(deal_obj, "m_strTradeTime"),
        ),
        "traded_price": _attr_float(deal_obj, "m_dPrice"),
        "traded_volume": _attr_int(deal_obj, "m_nVolume"),
        "traded_amount": _attr_float(deal_obj, "m_dTradeAmount"),
        "order_id": order_id,
        "order_sysid": _attr_str(deal_obj, "m_strOrderSysID"),
        "strategy_name": strategy_name or _extract_xt_tag_strategy_name(deal_obj),
        "order_remark": _resolve_remark(deal_obj, order_remark),
        "direction": _attr_int(deal_obj, "m_nDirection", _xtconst.DIRECTION_FLAG_LONG),
        "offset_flag": _attr_int(deal_obj, "m_nOffsetFlag", _xtconst.OFFSET_FLAG_OPEN),
        "commission": clean_float(_first_attr(deal_obj, "m_dCommission", "m_dComssion")),
        "secu_account": "",
        "instrument_name": _attr_str(deal_obj, "m_strInstrumentName"),
    }


def _decode_tagged_remark(raw: str) -> tuple[int | None, str]:
    order_id, remark = decode_remark(raw)
    if order_id is None and "_&&&_" in raw:
        _, suffix = raw.rsplit("_&&&_", 1)
        parsed_id, parsed_remark = decode_remark(suffix)
        if parsed_id is not None:
            return parsed_id, parsed_remark
    return order_id, remark


def extract_order_error_identity(pass_order_info: Any) -> tuple[str, int | None, str, str]:
    """从 ``orderError_callback`` 的 ``PassorderArguments`` 提取标识信息。

    大 QMT 实测存在两种 ``passOrderInfo.strategyName`` 形态：
    - 柜台拒单（``[COUNTER]``）：直接为 ``userOrderId``（即 ``q{order_id}|{remark}``）
    - 本地拦截（``[函数交易]`` 且策略名非空）：拼接为 ``{strategy_name}_&&&_q{order_id}|{remark}``
    """
    account_id = _attr_str(pass_order_info, "accountID")
    raw_user_order_id = _attr_str(pass_order_info, "strategyName")
    stock_code = _attr_str(pass_order_info, "orderCode")
    order_id, remark = _decode_tagged_remark(raw_user_order_id)
    return account_id, order_id, remark, stock_code


def extract_cancel_error_identity(cancel_info: Any) -> tuple[str, int | None, str, int]:
    """从 ``cancelError_callback`` 参数提取 ``(account_id, order_id, order_sysid, market)``。"""
    if isinstance(cancel_info, str):
        return "", None, cancel_info.strip(), -1

    account_id = clean_str(
        _first_attr(cancel_info, "m_strAccountID", "accountID", "account_id")
    ).strip()
    order_sysid = clean_str(
        _first_attr(
            cancel_info,
            "m_strOrderSysID",
            "orderSysID",
            "order_sysid",
            "orderId",
        )
    ).strip()

    raw_remark = clean_str(_first_attr(cancel_info, "m_strRemark", "strategyName"))
    order_id, _ = _decode_tagged_remark(raw_remark)
    if order_id is None:
        parsed = clean_int(_first_attr(cancel_info, "m_nOrderID", "order_id"), 0)
        if parsed > 0:
            order_id = parsed

    market = parse_market(_first_attr(cancel_info, "m_strExchangeID", "exchangeID", "market"))
    if market < 0:
        code = clean_str(_first_attr(cancel_info, "orderCode", "stock_code")).strip()
        market = market_from_stock_code(code or _attr_stock_code(cancel_info))

    return account_id, order_id, order_sysid, market


def map_order_error(
    *,
    account_id: str,
    order_id: int,
    error_msg: str,
    strategy_name: str = "",
    order_remark: str = "",
    error_id: int = -1,
    client_req_id: str = "",
) -> dict[str, Any]:
    return {
        "account_type": _xtconst.SECURITY_ACCOUNT,
        "account_id": account_id,
        "order_id": order_id,
        "error_id": error_id,
        "error_msg": error_msg,
        "strategy_name": strategy_name,
        "order_remark": order_remark,
        "client_req_id": client_req_id,
    }


def map_cancel_error(
    *,
    account_id: str,
    order_id: int,
    market: int,
    order_sysid: str,
    error_msg: str,
    error_id: int = -1,
    client_req_id: str = "",
) -> dict[str, Any]:
    return {
        "account_type": _xtconst.SECURITY_ACCOUNT,
        "account_id": account_id,
        "order_id": order_id,
        "market": market,
        "order_sysid": order_sysid,
        "error_id": error_id,
        "error_msg": error_msg,
        "client_req_id": client_req_id,
    }
