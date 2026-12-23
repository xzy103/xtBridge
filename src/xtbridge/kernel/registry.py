"""订单状态机、号段分配、重启映射恢复、待撤队列与幂等缓存。"""

from __future__ import annotations

import collections
import datetime
import time
import zlib
from dataclasses import dataclass
from typing import Any, TypeGuard

from .. import xtconstant as _xtconst
from . import mapper

OWN_ORDER_ID_STEP = 10_000
FOREIGN_ORDER_ID_BASE = 900_000_000
FOREIGN_ORDER_ID_SPAN = 99_999_999  # 900_000_000 .. 999_999_998
MAX_IDEMPOTENCY_ENTRIES = 20_000
DEFAULT_PENDING_CANCEL_TIMEOUT = 10.0


@dataclass
class OrderRecord:
    """内核侧追踪的单笔委托记录（本网关下单或重启恢复）。"""

    order_id: int
    account_id: str
    stock_code: str
    order_type: int
    order_volume: int
    price_type: int
    price: float
    strategy_name: str
    order_remark: str
    order_time: int
    order_sysid: str = ""
    order_status: int = _xtconst.ORDER_WAIT_REPORTING
    traded_volume: int = 0
    traded_price: float = 0.0
    status_msg: str = ""
    direction: int = _xtconst.DIRECTION_FLAG_LONG
    offset_flag: int = _xtconst.OFFSET_FLAG_OPEN
    instrument_name: str = ""
    reported: bool = False
    is_own: bool = True
    client_req_id: str = ""

    def to_order_dict(self) -> dict[str, Any]:
        return {
            "account_type": _xtconst.SECURITY_ACCOUNT,
            "account_id": self.account_id,
            "stock_code": self.stock_code,
            "order_id": self.order_id,
            "order_sysid": self.order_sysid,
            "order_time": self.order_time,
            "order_type": self.order_type,
            "order_volume": self.order_volume,
            "price_type": self.price_type,
            "price": self.price,
            "traded_volume": self.traded_volume,
            "traded_price": self.traded_price,
            "order_status": self.order_status,
            "status_msg": self.status_msg,
            "strategy_name": self.strategy_name,
            "order_remark": self.order_remark,
            "direction": self.direction,
            "offset_flag": self.offset_flag,
            "secu_account": "",
            "instrument_name": self.instrument_name,
        }

    @classmethod
    def from_mapped(cls, mapped: dict[str, Any], *, is_own: bool) -> OrderRecord:
        return cls(
            order_id=mapped["order_id"],
            account_id=mapped["account_id"],
            stock_code=mapped["stock_code"],
            order_type=mapped["order_type"],
            order_volume=mapped["order_volume"],
            price_type=mapped["price_type"],
            price=mapped["price"],
            strategy_name=mapped["strategy_name"],
            order_remark=mapped["order_remark"],
            order_time=mapped["order_time"],
            order_sysid=mapped["order_sysid"],
            order_status=mapped["order_status"],
            traded_volume=mapped["traded_volume"],
            traded_price=mapped["traded_price"],
            status_msg=mapped["status_msg"],
            direction=mapped["direction"],
            offset_flag=mapped["offset_flag"],
            instrument_name=mapped["instrument_name"],
            reported=True,
            is_own=is_own,
        )


@dataclass
class PendingCancel:
    """尚未拿到 ``order_sysid`` 的提前撤单意图。"""

    order_id: int
    account_id: str
    stock_code: str
    market: int
    created_mono: float
    deadline_mono: float
    client_req_id: str = ""


@dataclass
class IdempotencyEntry:
    """按 ``client_req_id`` 缓存的下单幂等状态。"""

    order_id: int
    state: str  # "waiting" | "accepted" | "rejected"
    payload: dict[str, Any] | None = None
    error_code: str | None = None
    error_msg: str | None = None


def compute_boot_base(now_dt: datetime.datetime | None = None) -> int:
    """按启动时刻当日秒数计算起始号段，彻底避免未入柜台本地废单号重启复用。"""
    dt = now_dt if now_dt is not None else datetime.datetime.now()
    sec_of_day = dt.hour * 3600 + dt.minute * 60 + dt.second
    return (sec_of_day + 1) * OWN_ORDER_ID_STEP


def _is_valid_own_id(order_id: int | None) -> TypeGuard[int]:
    return order_id is not None and 0 < order_id < FOREIGN_ORDER_ID_BASE


class OrderRegistry:
    """大 QMT 无读文件权限下的单号分配与映射注册表。"""

    def __init__(
        self,
        *,
        pending_cancel_timeout: float = DEFAULT_PENDING_CANCEL_TIMEOUT,
        max_idempotency: int = MAX_IDEMPOTENCY_ENTRIES,
        now_dt: datetime.datetime | None = None,
    ) -> None:
        dt = now_dt if now_dt is not None else datetime.datetime.now()
        self.pending_cancel_timeout = pending_cancel_timeout
        self.max_idempotency = max_idempotency
        self.orders_by_id: dict[int, OrderRecord] = {}
        self.sysid_to_id: dict[str, int] = {}
        self.id_to_sysid: dict[int, str] = {}
        self.pending_cancels: dict[int, PendingCancel] = {}
        self.idempotency: collections.OrderedDict[str, IdempotencyEntry] = collections.OrderedDict()
        self.trading_date: datetime.date = dt.date()
        self.ready: bool = False
        self.boot_base: int = 0
        self.next_order_id: int = 1
        self.reset_for_new_day(dt.date(), now_dt=dt)

    def reset_for_new_day(
        self,
        today: datetime.date,
        now_dt: datetime.datetime | None = None,
    ) -> None:
        dt = now_dt if now_dt is not None else datetime.datetime.now()
        self.trading_date = today
        self.ready = False
        self.boot_base = compute_boot_base(dt)
        self.next_order_id = self.boot_base + 1
        self.orders_by_id.clear()
        self.sysid_to_id.clear()
        self.id_to_sysid.clear()
        self.pending_cancels.clear()
        self.idempotency.clear()

    def _allocate_foreign_id(self, sysid: str) -> int:
        existing = self.sysid_to_id.get(sysid)
        if existing is not None:
            return existing
        base_offset = zlib.crc32(sysid.encode("utf-8")) % FOREIGN_ORDER_ID_SPAN
        for step in range(FOREIGN_ORDER_ID_SPAN):
            candidate = FOREIGN_ORDER_ID_BASE + (base_offset + step) % FOREIGN_ORDER_ID_SPAN
            mapped_sysid = self.id_to_sysid.get(candidate)
            if mapped_sysid is None or mapped_sysid == sysid:
                return candidate
        return FOREIGN_ORDER_ID_BASE + base_offset

    def _bind_sysid(self, order_id: int, sysid: str) -> None:
        if not sysid:
            return
        self.id_to_sysid[order_id] = sysid
        self.sysid_to_id[sysid] = order_id

    def recover_from_orders(self, raw_orders: list[Any] | tuple[Any, ...]) -> int:
        """从当日委托列表重建 ``order_id <-> order_sysid`` 映射并开放恢复门控。"""
        max_own_id = 0
        recovered_own = 0

        for raw in raw_orders:
            order_id = self.resolve_order_id(raw)
            if order_id is None:
                continue
            is_own = _is_valid_own_id(order_id)
            if is_own:
                max_own_id = max(max_own_id, order_id)
                recovered_own += 1
            mapped = mapper.map_order(raw, order_id=order_id)
            self.orders_by_id[order_id] = OrderRecord.from_mapped(mapped, is_own=is_own)

        self.next_order_id = max(self.boot_base, max_own_id) + 1
        self.ready = True
        return recovered_own

    def allocate_order(
        self,
        *,
        account_id: str,
        stock_code: str,
        order_type: int,
        order_volume: int,
        price_type: int,
        price: float,
        strategy_name: str,
        order_remark: str,
        client_req_id: str = "",
        now_ts: float | None = None,
    ) -> OrderRecord:
        order_id = self.next_order_id
        self.next_order_id += 1
        offset_flag = (
            _xtconst.OFFSET_FLAG_OPEN
            if order_type == _xtconst.STOCK_BUY
            else _xtconst.OFFSET_FLAG_CLOSE
        )
        rec = OrderRecord(
            order_id=order_id,
            account_id=account_id,
            stock_code=stock_code,
            order_type=order_type,
            order_volume=order_volume,
            price_type=price_type,
            price=price,
            strategy_name=strategy_name,
            order_remark=order_remark,
            order_time=int(now_ts if now_ts is not None else time.time()),
            order_status=_xtconst.ORDER_WAIT_REPORTING,
            direction=_xtconst.DIRECTION_FLAG_LONG,
            offset_flag=offset_flag,
            reported=False,
            is_own=True,
            client_req_id=client_req_id,
        )
        self.orders_by_id[order_id] = rec
        return rec

    def resolve_order_id(self, raw_obj: Any) -> int | None:
        sysid = mapper.clean_str(mapper.safe_getattr(raw_obj, "m_strOrderSysID")).strip()
        own_id, _ = mapper.decode_remark(mapper.safe_getattr(raw_obj, "m_strRemark"))
        if _is_valid_own_id(own_id):
            self._bind_sysid(own_id, sysid)
            return own_id
        if not sysid:
            return None
        if (existing := self.sysid_to_id.get(sysid)) is not None:
            return existing
        foreign_id = self._allocate_foreign_id(sysid)
        self._bind_sysid(foreign_id, sysid)
        return foreign_id

    def map_and_record_order(self, raw_order: Any) -> dict[str, Any] | None:
        """将原始 ``COrderDetail`` 归一化并更新内部记录。"""
        order_id = self.resolve_order_id(raw_order)
        if order_id is None:
            return None

        existing = self.orders_by_id.get(order_id)
        mapped = mapper.map_order(
            raw_order,
            order_id=order_id,
            order_remark=existing.order_remark if existing and existing.is_own else None,
            strategy_name=(existing.strategy_name if existing and existing.strategy_name else None),
            price_type=(existing.price_type if existing and existing.is_own else None),
        )

        if existing is not None:
            existing.order_sysid = mapped["order_sysid"] or existing.order_sysid
            existing.order_status = mapped["order_status"]
            existing.traded_volume = mapped["traded_volume"]
            existing.traded_price = mapped["traded_price"]
            existing.status_msg = mapped["status_msg"] or existing.status_msg
            mapped["status_msg"] = existing.status_msg
            existing.order_time = mapped["order_time"] or existing.order_time
            existing.instrument_name = mapped["instrument_name"] or existing.instrument_name
            existing.strategy_name = existing.strategy_name or mapped["strategy_name"]
            existing.reported = True
        else:
            self.orders_by_id[order_id] = OrderRecord.from_mapped(
                mapped, is_own=_is_valid_own_id(order_id)
            )

        self._bind_sysid(order_id, mapped["order_sysid"])
        return mapped

    def map_trade(self, raw_deal: Any) -> dict[str, Any]:
        order_id = self.resolve_order_id(raw_deal)
        existing = self.orders_by_id.get(order_id) if order_id is not None else None
        return mapper.map_trade(
            raw_deal,
            order_id=order_id if order_id is not None else -1,
            order_remark=existing.order_remark if existing and existing.is_own else None,
            strategy_name=existing.strategy_name if existing else "",
        )

    def merge_orders_with_pending(
        self,
        raw_orders: list[Any] | tuple[Any, ...],
        *,
        order_id: int | None = None,
        cancelable_only: bool = False,
    ) -> list[dict[str, Any]]:
        """合并柜台委托与尚未收到回报的本地待报委托。"""
        result_by_id: dict[int, dict[str, Any]] = {}
        for raw in raw_orders:
            mapped = self.map_and_record_order(raw)
            if mapped is not None:
                result_by_id[mapped["order_id"]] = mapped

        for oid, rec in self.orders_by_id.items():
            if oid not in result_by_id and (
                not rec.reported or rec.order_status == _xtconst.ORDER_JUNK
            ):
                result_by_id[oid] = rec.to_order_dict()

        if order_id is not None:
            single = result_by_id.get(order_id)
            items = [single] if single is not None else []
        else:
            items = list(result_by_id.values())

        if cancelable_only:
            items = [
                item for item in items if item["order_status"] in mapper.CANCELABLE_ORDER_STATUSES
            ]
        items.sort(key=lambda item: (item["order_time"], item["order_id"]))
        return items

    def get_sysid(self, order_id: int) -> str:
        if sysid := self.id_to_sysid.get(order_id):
            return sysid
        rec = self.orders_by_id.get(order_id)
        return rec.order_sysid if rec is not None else ""

    def get_order_id_by_sysid(self, sysid: str) -> int:
        return self.sysid_to_id.get(sysid, -1)

    def enqueue_pending_cancel(
        self,
        order_id: int,
        now_mono: float,
        *,
        client_req_id: str = "",
    ) -> PendingCancel | None:
        rec = self.orders_by_id.get(order_id)
        if rec is None:
            return None
        existing = self.pending_cancels.get(order_id)
        if existing is not None:
            if client_req_id:
                existing.client_req_id = client_req_id
            return existing
        pc = PendingCancel(
            order_id=order_id,
            account_id=rec.account_id,
            stock_code=rec.stock_code,
            market=mapper.market_from_stock_code(rec.stock_code),
            created_mono=now_mono,
            deadline_mono=now_mono + self.pending_cancel_timeout,
            client_req_id=client_req_id,
        )
        self.pending_cancels[order_id] = pc
        return pc

    def pop_pending_cancel(self, order_id: int) -> PendingCancel | None:
        return self.pending_cancels.pop(order_id, None)

    def expire_pending_cancels(self, now_mono: float) -> list[PendingCancel]:
        expired_ids = [
            oid for oid, pc in self.pending_cancels.items() if now_mono >= pc.deadline_mono
        ]
        return [self.pending_cancels.pop(oid) for oid in expired_ids]

    def get_idempotency(self, client_req_id: str) -> IdempotencyEntry | None:
        return self.idempotency.get(client_req_id) if client_req_id else None

    def set_idempotency(self, client_req_id: str, entry: IdempotencyEntry) -> None:
        if not client_req_id:
            return
        if client_req_id in self.idempotency:
            self.idempotency.move_to_end(client_req_id)
        self.idempotency[client_req_id] = entry
        while len(self.idempotency) > self.max_idempotency:
            self.idempotency.popitem(last=False)
