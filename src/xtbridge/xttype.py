"""数据对象定义，1:1 对齐 ``xtquant.xttype``（V1 股票主路径）。"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, ClassVar, Self

from . import xtconstant as _xtconst

_ACCOUNT_TYPE_STR_TO_INT: dict[str, int] = {
    str_type: int_type for int_type, str_type in _xtconst.ACCOUNT_TYPE_DICT.items()
}


class _XtStruct:
    """内部数据对象基类，统一实现 ``to_dict``、``__repr__`` 与 ``account_type`` 覆盖。"""

    _FIELDS: ClassVar[tuple[str, ...]] = ()
    _REPR_FIELDS: ClassVar[tuple[str, ...]] = ()
    account_type: int

    def to_dict(self) -> dict[str, Any]:
        return {name: getattr(self, name) for name in self._FIELDS}

    def _apply_account_type(self, data: Mapping[str, Any]) -> Self:
        if "account_type" in data:
            self.account_type = int(data["account_type"])
        return self

    def __repr__(self) -> str:
        attrs = ", ".join(f"{name}={getattr(self, name)!r}" for name in self._REPR_FIELDS)
        return f"{type(self).__name__}({attrs})"


class StockAccount:
    """定义证券账号类，用于证券账号的报撤单与查询。"""

    def __init__(self, account_id: str, account_type: str = "STOCK") -> None:
        if not isinstance(account_id, str):
            raise TypeError("资金账号必须为字符串类型")
        acct_type = account_type.upper()
        int_type = _ACCOUNT_TYPE_STR_TO_INT.get(acct_type)
        if int_type is None:
            raise ValueError(f"不支持的账号类型：{acct_type}！")
        self.account_type: int = int_type
        self.account_id: str = account_id

    def __repr__(self) -> str:
        return f"StockAccount(account_id={self.account_id!r}, account_type={self.account_type!r})"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, StockAccount):
            return NotImplemented
        return self.account_id == other.account_id and self.account_type == other.account_type

    def __hash__(self) -> int:
        return hash((self.account_id, self.account_type))


class XtAccountInfo(_XtStruct):
    """账号信息结构。"""

    _FIELDS: ClassVar[tuple[str, ...]] = (
        "account_type",
        "account_id",
        "broker_type",
        "platform_id",
        "account_classification",
        "login_status",
    )
    _REPR_FIELDS: ClassVar[tuple[str, ...]] = ("account_id", "account_type", "login_status")

    def __init__(
        self,
        account_id: str,
        account_type: int = _xtconst.SECURITY_ACCOUNT,
        *,
        broker_type: int | None = None,
        platform_id: int = 0,
        account_classification: int = 0,
        login_status: int = _xtconst.ACCOUNT_STATUS_INVALID,
    ) -> None:
        self.account_id = account_id
        self.account_type = account_type
        self.broker_type = account_type if broker_type is None else broker_type
        self.platform_id = platform_id
        self.account_classification = account_classification
        self.login_status = login_status

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Self:
        acct_type = int(data.get("account_type", _xtconst.SECURITY_ACCOUNT))
        return cls(
            account_id=str(data.get("account_id", "")),
            account_type=acct_type,
            broker_type=int(data.get("broker_type", acct_type)),
            platform_id=int(data.get("platform_id", 0)),
            account_classification=int(data.get("account_classification", 0)),
            login_status=int(data.get("login_status", _xtconst.ACCOUNT_STATUS_INVALID)),
        )


class XtAsset(_XtStruct):
    """股票账号资金结构。"""

    _FIELDS: ClassVar[tuple[str, ...]] = (
        "account_type",
        "account_id",
        "cash",
        "frozen_cash",
        "market_value",
        "total_asset",
        "fetch_balance",
    )
    _REPR_FIELDS: ClassVar[tuple[str, ...]] = (
        "account_id",
        "cash",
        "frozen_cash",
        "market_value",
        "total_asset",
        "fetch_balance",
    )

    def __init__(
        self,
        account_id: str,
        cash: float,
        frozen_cash: float,
        market_value: float,
        total_asset: float,
        fetch_balance: float,
    ) -> None:
        self.account_type: int = _xtconst.SECURITY_ACCOUNT
        self.account_id = account_id
        self.cash = cash
        self.frozen_cash = frozen_cash
        self.market_value = market_value
        self.total_asset = total_asset
        self.fetch_balance = fetch_balance

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Self:
        return cls(
            account_id=str(data.get("account_id", "")),
            cash=float(data.get("cash", 0.0)),
            frozen_cash=float(data.get("frozen_cash", 0.0)),
            market_value=float(data.get("market_value", 0.0)),
            total_asset=float(data.get("total_asset", 0.0)),
            fetch_balance=float(data.get("fetch_balance", 0.0)),
        )._apply_account_type(data)


class XtOrder(_XtStruct):
    """股票委托结构。"""

    _FIELDS: ClassVar[tuple[str, ...]] = (
        "account_type",
        "account_id",
        "stock_code",
        "order_id",
        "order_sysid",
        "order_time",
        "order_type",
        "order_volume",
        "price_type",
        "price",
        "traded_volume",
        "traded_price",
        "order_status",
        "status_msg",
        "strategy_name",
        "order_remark",
        "direction",
        "offset_flag",
        "secu_account",
        "instrument_name",
    )
    _REPR_FIELDS: ClassVar[tuple[str, ...]] = (
        "order_id",
        "order_sysid",
        "stock_code",
        "order_type",
        "order_volume",
        "traded_volume",
        "price",
        "order_status",
    )

    def __init__(
        self,
        account_id: str,
        stock_code: str,
        order_id: int,
        order_sysid: str,
        order_time: int,
        order_type: int,
        order_volume: int,
        price_type: int,
        price: float,
        traded_volume: int,
        traded_price: float,
        order_status: int,
        status_msg: str,
        strategy_name: str,
        order_remark: str,
        direction: int,
        offset_flag: int,
        secu_account: str,
        instrument_name: str,
    ) -> None:
        self.account_type: int = _xtconst.SECURITY_ACCOUNT
        self.account_id = account_id
        self.stock_code = stock_code
        self.order_id = order_id
        self.order_sysid = order_sysid
        self.order_time = order_time
        self.order_type = order_type
        self.order_volume = order_volume
        self.price_type = price_type
        self.price = price
        self.traded_volume = traded_volume
        self.traded_price = traded_price
        self.order_status = order_status
        self.status_msg = status_msg
        self.strategy_name = strategy_name
        self.order_remark = order_remark
        self.direction = direction
        self.offset_flag = offset_flag
        self.secu_account = secu_account
        self.instrument_name = instrument_name

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Self:
        return cls(
            account_id=str(data.get("account_id", "")),
            stock_code=str(data.get("stock_code", "")),
            order_id=int(data.get("order_id", -1)),
            order_sysid=str(data.get("order_sysid", "")),
            order_time=int(data.get("order_time", 0)),
            order_type=int(data.get("order_type", 0)),
            order_volume=int(data.get("order_volume", 0)),
            price_type=int(data.get("price_type", 0)),
            price=float(data.get("price", 0.0)),
            traded_volume=int(data.get("traded_volume", 0)),
            traded_price=float(data.get("traded_price", 0.0)),
            order_status=int(data.get("order_status", _xtconst.ORDER_UNKNOWN)),
            status_msg=str(data.get("status_msg", "")),
            strategy_name=str(data.get("strategy_name", "")),
            order_remark=str(data.get("order_remark", "")),
            direction=int(data.get("direction", _xtconst.DIRECTION_FLAG_LONG)),
            offset_flag=int(data.get("offset_flag", _xtconst.OFFSET_FLAG_OPEN)),
            secu_account=str(data.get("secu_account", "")),
            instrument_name=str(data.get("instrument_name", "")),
        )._apply_account_type(data)


class XtTrade(_XtStruct):
    """股票成交结构。"""

    _FIELDS: ClassVar[tuple[str, ...]] = (
        "account_type",
        "account_id",
        "stock_code",
        "order_type",
        "traded_id",
        "traded_time",
        "traded_price",
        "traded_volume",
        "traded_amount",
        "order_id",
        "order_sysid",
        "strategy_name",
        "order_remark",
        "direction",
        "offset_flag",
        "commission",
        "secu_account",
        "instrument_name",
    )
    _REPR_FIELDS: ClassVar[tuple[str, ...]] = (
        "traded_id",
        "order_id",
        "stock_code",
        "traded_volume",
        "traded_price",
    )

    def __init__(
        self,
        account_id: str,
        stock_code: str,
        order_type: int,
        traded_id: str,
        traded_time: int,
        traded_price: float,
        traded_volume: int,
        traded_amount: float,
        order_id: int,
        order_sysid: str,
        strategy_name: str,
        order_remark: str,
        direction: int,
        offset_flag: int,
        commission: float,
        secu_account: str,
        instrument_name: str,
    ) -> None:
        self.account_type: int = _xtconst.SECURITY_ACCOUNT
        self.account_id = account_id
        self.order_type = order_type
        self.stock_code = stock_code
        self.traded_id = traded_id
        self.traded_time = traded_time
        self.traded_price = traded_price
        self.traded_volume = traded_volume
        self.traded_amount = traded_amount
        self.order_id = order_id
        self.order_sysid = order_sysid
        self.strategy_name = strategy_name
        self.order_remark = order_remark
        self.direction = direction
        self.offset_flag = offset_flag
        self.commission = commission
        self.secu_account = secu_account
        self.instrument_name = instrument_name

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Self:
        return cls(
            account_id=str(data.get("account_id", "")),
            stock_code=str(data.get("stock_code", "")),
            order_type=int(data.get("order_type", 0)),
            traded_id=str(data.get("traded_id", "")),
            traded_time=int(data.get("traded_time", 0)),
            traded_price=float(data.get("traded_price", 0.0)),
            traded_volume=int(data.get("traded_volume", 0)),
            traded_amount=float(data.get("traded_amount", 0.0)),
            order_id=int(data.get("order_id", -1)),
            order_sysid=str(data.get("order_sysid", "")),
            strategy_name=str(data.get("strategy_name", "")),
            order_remark=str(data.get("order_remark", "")),
            direction=int(data.get("direction", _xtconst.DIRECTION_FLAG_LONG)),
            offset_flag=int(data.get("offset_flag", _xtconst.OFFSET_FLAG_OPEN)),
            commission=float(data.get("commission", 0.0)),
            secu_account=str(data.get("secu_account", "")),
            instrument_name=str(data.get("instrument_name", "")),
        )._apply_account_type(data)


class XtPosition(_XtStruct):
    """股票持仓结构。"""

    _FIELDS: ClassVar[tuple[str, ...]] = (
        "account_type",
        "account_id",
        "stock_code",
        "volume",
        "can_use_volume",
        "open_price",
        "market_value",
        "frozen_volume",
        "on_road_volume",
        "yesterday_volume",
        "avg_price",
        "direction",
        "last_price",
        "profit_rate",
        "secu_account",
        "instrument_name",
        "float_profit",
        "open_date",
        "position_profit",
    )
    _REPR_FIELDS: ClassVar[tuple[str, ...]] = (
        "stock_code",
        "volume",
        "can_use_volume",
        "market_value",
    )

    def __init__(
        self,
        account_id: str,
        stock_code: str,
        volume: int,
        can_use_volume: int,
        open_price: float,
        market_value: float,
        frozen_volume: int,
        on_road_volume: int,
        yesterday_volume: int,
        avg_price: float,
        direction: int,
        last_price: float,
        profit_rate: float,
        secu_account: str,
        instrument_name: str,
        *,
        float_profit: float = 0.0,
        open_date: str = "",
        position_profit: float = 0.0,
    ) -> None:
        self.account_type: int = _xtconst.SECURITY_ACCOUNT
        self.account_id = account_id
        self.stock_code = stock_code
        self.volume = volume
        self.can_use_volume = can_use_volume
        self.open_price = open_price
        self.market_value = market_value
        self.frozen_volume = frozen_volume
        self.on_road_volume = on_road_volume
        self.yesterday_volume = yesterday_volume
        self.avg_price = avg_price
        self.direction = direction
        self.last_price = last_price
        self.profit_rate = profit_rate
        self.secu_account = secu_account
        self.instrument_name = instrument_name
        # 新版 xtquant 文档附加字段（保留原 15 个位置参数签名不变）
        self.float_profit = float_profit
        self.open_date = open_date
        self.position_profit = position_profit

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Self:
        return cls(
            account_id=str(data.get("account_id", "")),
            stock_code=str(data.get("stock_code", "")),
            volume=int(data.get("volume", 0)),
            can_use_volume=int(data.get("can_use_volume", 0)),
            open_price=float(data.get("open_price", 0.0)),
            market_value=float(data.get("market_value", 0.0)),
            frozen_volume=int(data.get("frozen_volume", 0)),
            on_road_volume=int(data.get("on_road_volume", 0)),
            yesterday_volume=int(data.get("yesterday_volume", 0)),
            avg_price=float(data.get("avg_price", 0.0)),
            direction=int(data.get("direction", _xtconst.DIRECTION_FLAG_LONG)),
            last_price=float(data.get("last_price", 0.0)),
            profit_rate=float(data.get("profit_rate", 0.0)),
            secu_account=str(data.get("secu_account", "")),
            instrument_name=str(data.get("instrument_name", "")),
            float_profit=float(data.get("float_profit", 0.0)),
            open_date=str(data.get("open_date", "")),
            position_profit=float(data.get("position_profit", 0.0)),
        )._apply_account_type(data)


class XtOrderError(_XtStruct):
    """股票委托失败结构。"""

    _FIELDS: ClassVar[tuple[str, ...]] = (
        "account_type",
        "account_id",
        "order_id",
        "error_id",
        "error_msg",
        "strategy_name",
        "order_remark",
    )
    _REPR_FIELDS: ClassVar[tuple[str, ...]] = ("order_id", "error_id", "error_msg")

    def __init__(
        self,
        account_id: str,
        order_id: int,
        error_id: int | None = None,
        error_msg: str | None = None,
        strategy_name: str | None = None,
        order_remark: str | None = None,
    ) -> None:
        self.account_type: int = _xtconst.SECURITY_ACCOUNT
        self.account_id = account_id
        self.order_id = order_id
        self.error_id = error_id
        self.error_msg = error_msg
        self.strategy_name = strategy_name
        self.order_remark = order_remark

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Self:
        return cls(
            account_id=str(data.get("account_id", "")),
            order_id=int(data.get("order_id", -1)),
            error_id=data.get("error_id"),
            error_msg=data.get("error_msg"),
            strategy_name=data.get("strategy_name"),
            order_remark=data.get("order_remark"),
        )._apply_account_type(data)


class XtCancelError(_XtStruct):
    """股票撤单失败结构。"""

    _FIELDS: ClassVar[tuple[str, ...]] = (
        "account_type",
        "account_id",
        "order_id",
        "market",
        "order_sysid",
        "error_id",
        "error_msg",
    )
    _REPR_FIELDS: ClassVar[tuple[str, ...]] = ("order_id", "order_sysid", "error_msg")

    def __init__(
        self,
        account_id: str,
        order_id: int,
        market: int,
        order_sysid: str,
        error_id: int | None = None,
        error_msg: str | None = None,
    ) -> None:
        self.account_type: int = _xtconst.SECURITY_ACCOUNT
        self.account_id = account_id
        self.order_id = order_id
        self.market = market
        self.order_sysid = order_sysid
        self.error_id = error_id
        self.error_msg = error_msg

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Self:
        return cls(
            account_id=str(data.get("account_id", "")),
            order_id=int(data.get("order_id", -1)),
            market=int(data.get("market", -1)),
            order_sysid=str(data.get("order_sysid", "")),
            error_id=data.get("error_id"),
            error_msg=data.get("error_msg"),
        )._apply_account_type(data)


class XtOrderResponse(_XtStruct):
    """异步下单请求反馈结构。"""

    _FIELDS: ClassVar[tuple[str, ...]] = (
        "account_type",
        "account_id",
        "order_id",
        "strategy_name",
        "order_remark",
        "error_msg",
        "seq",
    )
    _REPR_FIELDS: ClassVar[tuple[str, ...]] = ("order_id", "seq", "error_msg")

    def __init__(
        self,
        account_id: str,
        order_id: int,
        strategy_name: str,
        order_remark: str,
        error_msg: str,
        seq: int,
    ) -> None:
        self.account_type: int = _xtconst.SECURITY_ACCOUNT
        self.account_id = account_id
        self.order_id = order_id
        self.strategy_name = strategy_name
        self.order_remark = order_remark
        self.error_msg = error_msg
        self.seq = seq

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Self:
        return cls(
            account_id=str(data.get("account_id", "")),
            order_id=int(data.get("order_id", -1)),
            strategy_name=str(data.get("strategy_name", "")),
            order_remark=str(data.get("order_remark", "")),
            error_msg=str(data.get("error_msg", "")),
            seq=int(data.get("seq", 0)),
        )._apply_account_type(data)


class XtCancelOrderResponse(_XtStruct):
    """异步撤单请求反馈结构。"""

    _FIELDS: ClassVar[tuple[str, ...]] = (
        "account_type",
        "account_id",
        "cancel_result",
        "order_id",
        "order_sysid",
        "seq",
        "error_msg",
    )
    _REPR_FIELDS: ClassVar[tuple[str, ...]] = ("cancel_result", "order_id", "order_sysid", "seq")

    def __init__(
        self,
        account_id: str,
        cancel_result: int,
        order_id: int,
        order_sysid: str,
        seq: int,
        error_msg: str,
    ) -> None:
        self.account_type: int = _xtconst.SECURITY_ACCOUNT
        self.account_id = account_id
        self.cancel_result = cancel_result
        self.order_id = order_id
        self.order_sysid = order_sysid
        self.seq = seq
        self.error_msg = error_msg

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Self:
        return cls(
            account_id=str(data.get("account_id", "")),
            cancel_result=int(data.get("cancel_result", -1)),
            order_id=int(data.get("order_id", -1)),
            order_sysid=str(data.get("order_sysid", "")),
            seq=int(data.get("seq", 0)),
            error_msg=str(data.get("error_msg", "")),
        )._apply_account_type(data)


class XtAccountStatus(_XtStruct):
    """账号状态结构。"""

    _FIELDS: ClassVar[tuple[str, ...]] = ("account_type", "account_id", "status")
    _REPR_FIELDS: ClassVar[tuple[str, ...]] = ("account_id", "account_type", "status")

    def __init__(self, account_id: str, account_type: int, status: int) -> None:
        self.account_type = account_type
        self.account_id = account_id
        self.status = status

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Self:
        return cls(
            account_id=str(data.get("account_id", "")),
            account_type=int(data.get("account_type", _xtconst.SECURITY_ACCOUNT)),
            status=int(data.get("status", _xtconst.ACCOUNT_STATUS_INVALID)),
        )
