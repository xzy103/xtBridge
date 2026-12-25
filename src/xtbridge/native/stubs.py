"""大 QMT 原生策略编辑期类型存根与全局内置函数声明。

在外部编辑器（如 VS Code）中可直接采用免 ``TYPE_CHECKING`` 便捷写法::

    from xtbridge.native import ContextInfo, passorder, get_trade_detail_data

    def init(ContextInfo: ContextInfo) -> None:
        ContextInfo.set_account("8880001")
        name = ContextInfo.get_stock_name("000001.SZ")

推送到大 QMT 热重载运行时，内核会自动将这些导入透明绑定为大 QMT 进程内的真实内置函数。
"""

from __future__ import annotations

import datetime
from collections.abc import Callable
from typing import Any


def _qmt_only(name: str) -> Any:
    raise RuntimeError(
        f"{name}() 仅可在大 QMT 原生策略环境中执行，"
        "请在策略脚本顶部调用 `xtbridge.native.run(...)` 推送至大 QMT 运行。"
    )


class ContextInfo:
    """大 QMT 策略上下文类型声明（基于大 QMT Python 3.12 实测方法与属性）。

    保留动态属性访问支持，允许策略代码直接挂载自定义状态（如 ``ContextInfo.my_state = {}``）。
    """

    barpos: int
    benchmark: str
    capital: float
    context: Any
    current_bar: int
    data_info_level: int
    dividend_type: str
    do_back_test: bool
    end: str
    market: str
    period: str
    refresh_rate: int
    request_id: str
    start: str
    stockcode: str
    subMap: dict[str, Any]
    time_tick_size: int
    account_id: str

    def __getattr__(self, name: str) -> Any:
        _qmt_only(f"ContextInfo.{name}")

    # 账户与回测设置
    def set_account(self, account_id: str, account_type: str = "") -> Any:
        """绑定交易资金账号以接收委托与成交回调。"""
        return _qmt_only("ContextInfo.set_account")

    def set_universe(self, universe: list[str]) -> Any:
        """设置策略股票池。"""
        return _qmt_only("ContextInfo.set_universe")

    def get_universe(self) -> list[str]:
        """获取当前策略股票池。"""
        return _qmt_only("ContextInfo.get_universe")

    def set_commission(self, comtype: Any, com: Any = "none") -> Any:
        """设置回测手续费模型。"""
        return _qmt_only("ContextInfo.set_commission")

    def get_commission(self) -> Any:
        """获取手续费设置。"""
        return _qmt_only("ContextInfo.get_commission")

    def set_slippage(self, b_flag: Any, slippage: Any = "none") -> Any:
        """设置回测滑点。"""
        return _qmt_only("ContextInfo.set_slippage")

    def get_slippage(self) -> Any:
        """获取滑点设置。"""
        return _qmt_only("ContextInfo.get_slippage")

    # 定时器与订阅
    def run_time(
        self,
        funcname: str,
        intervalday: str,
        time: str,
        exchange: str = "SH",
    ) -> Any:
        """注册按时间间隔触发的定时回调函数（按顶层函数名调度）。"""
        return _qmt_only("ContextInfo.run_time")

    def schedule_run(
        self,
        func: Callable[..., Any],
        time_point: datetime.datetime | str,
        repeat_times: int = 0,
        interval: datetime.timedelta | None = None,
        name: str = "",
    ) -> int | str:
        """注册可取消的定时回调（直接接收 Python 函数对象）。"""
        return _qmt_only("ContextInfo.schedule_run")

    def cancel_schedule_run(self, key: int | str) -> bool:
        """取消由 ``schedule_run`` 注册的定时器。"""
        return _qmt_only("ContextInfo.cancel_schedule_run")

    def subscribe_quote(
        self,
        stock_code: str,
        period: str = "follow",
        dividend_type: str = "follow",
        result_type: str = "",
        callback: Callable[..., Any] | None = None,
    ) -> int:
        """订阅单标的实时行情。"""
        return _qmt_only("ContextInfo.subscribe_quote")

    def subscribe_whole_quote(
        self,
        code_list: list[str],
        callback: Callable[..., Any] | None = None,
    ) -> int:
        """订阅全推快照行情。"""
        return _qmt_only("ContextInfo.subscribe_whole_quote")

    def unsubscribe_quote(self, subID: int) -> Any:
        """取消行情订阅。"""
        return _qmt_only("ContextInfo.unsubscribe_quote")

    def get_all_subscription(self) -> Any:
        """查询当前全部行情订阅。"""
        return _qmt_only("ContextInfo.get_all_subscription")

    # 行情与历史数据
    def get_full_tick(self, stock_code: list[str] | None = None) -> dict[str, Any]:
        """获取实时五档快照行情。"""
        return _qmt_only("ContextInfo.get_full_tick")

    def get_market_data_ex(
        self,
        fields: list[str] | None = None,
        stock_code: list[str] | None = None,
        period: str = "follow",
        start_time: str = "",
        end_time: str = "",
        count: int = -1,
        dividend_type: str = "follow",
        fill_data: bool = True,
        subscribe: bool = True,
    ) -> dict[str, Any]:
        """获取行情数据（推荐扩展版，返回 ``{code: DataFrame}``）。"""
        return _qmt_only("ContextInfo.get_market_data_ex")

    def get_market_data_ex_ori(
        self,
        fields: list[str] | None = None,
        stock_code: list[str] | None = None,
        period: str = "follow",
        start_time: str = "",
        end_time: str = "",
        count: int = -1,
        dividend_type: str = "follow",
        fill_data: bool = True,
        subscribe: bool = True,
    ) -> dict[str, Any]:
        """获取原始结构行情数据。"""
        return _qmt_only("ContextInfo.get_market_data_ex_ori")

    def get_market_data(
        self,
        fields: list[str],
        stock_code: list[str] | None = None,
        start_time: str = "",
        end_time: str = "",
        skip_paused: bool = True,
        period: str = "follow",
        dividend_type: str = "follow",
        count: int = -1,
    ) -> Any:
        """获取行情数据。"""
        return _qmt_only("ContextInfo.get_market_data")

    def get_local_data(
        self,
        stock_code: str = "",
        start_time: str = "19700101",
        end_time: str = "22010101",
        period: str = "follow",
        divid_type: str = "none",
        count: int = -1,
    ) -> Any:
        """读取本地缓存历史行情数据。"""
        return _qmt_only("ContextInfo.get_local_data")

    def get_history_data(
        self,
        length: int,
        period: str,
        field: str,
        dividend_type: str = "none",
        skip_paused: bool = True,
    ) -> Any:
        """获取指定长度历史数据。"""
        return _qmt_only("ContextInfo.get_history_data")

    def get_close_price(
        self,
        market: str,
        stockCode: str,
        realTimetag: int,
        period: int = 86400000,
        dividType: int = 0,
    ) -> float:
        return _qmt_only("ContextInfo.get_close_price")

    def get_last_close(self, stock: str) -> float:
        return _qmt_only("ContextInfo.get_last_close")

    def get_last_volume(self, stock: str) -> float:
        return _qmt_only("ContextInfo.get_last_volume")

    def get_bvol(self, stock: str) -> float:
        return _qmt_only("ContextInfo.get_bvol")

    def get_svol(self, stock: str) -> float:
        return _qmt_only("ContextInfo.get_svol")

    # 合约、板块、日历与基础信息
    def get_stock_name(self, stock: str) -> str:
        """获取证券中文名称。"""
        return _qmt_only("ContextInfo.get_stock_name")

    def get_stock_type(self, stock: str) -> Any:
        return _qmt_only("ContextInfo.get_stock_type")

    def get_instrumentdetail(self, marketCode: str) -> dict[str, Any]:
        """获取合约详情字典。"""
        return _qmt_only("ContextInfo.get_instrumentdetail")

    def get_instrument_detail(self, marketCode: str) -> dict[str, Any]:
        """获取合约详情字典（别名）。"""
        return _qmt_only("ContextInfo.get_instrument_detail")

    def get_trading_dates(
        self,
        stockcode: str,
        start_date: str,
        end_date: str,
        count: int,
        period: str = "1d",
    ) -> list[str]:
        """获取交易日历。"""
        return _qmt_only("ContextInfo.get_trading_dates")

    def get_divid_factors(self, marketAndStock: str, date: str = "") -> Any:
        """获取除权除息因子。"""
        return _qmt_only("ContextInfo.get_divid_factors")

    def get_stock_list_in_sector(self, sectorname: str, real_timetag: int = -1) -> list[str]:
        """获取板块成分股列表。"""
        return _qmt_only("ContextInfo.get_stock_list_in_sector")

    def get_sector(self, sectorname: str, real_timetag: int = -1) -> list[str]:
        return _qmt_only("ContextInfo.get_sector")

    def create_sector(self, sectorname: str, stocklist: list[str]) -> Any:
        return _qmt_only("ContextInfo.create_sector")

    def get_industry(self, industry_name: str, real_timetag: int = -1) -> Any:
        return _qmt_only("ContextInfo.get_industry")

    def get_weight_in_index(self, mtkindexcode: str, stockcode: str) -> float:
        return _qmt_only("ContextInfo.get_weight_in_index")

    def get_open_date(self, stock: str) -> Any:
        return _qmt_only("ContextInfo.get_open_date")

    def get_total_share(self, stockcode: str) -> float:
        return _qmt_only("ContextInfo.get_total_share")

    def get_float_caps(self, stockcode: str) -> float:
        return _qmt_only("ContextInfo.get_float_caps")

    def get_contract_expire_date(self, stock: str) -> Any:
        return _qmt_only("ContextInfo.get_contract_expire_date")

    def get_contract_multiplier(self, stockcode: str) -> float:
        return _qmt_only("ContextInfo.get_contract_multiplier")

    def get_main_contract(self, codemarket: str) -> str:
        return _qmt_only("ContextInfo.get_main_contract")

    def get_his_contract_list(self, market: str) -> list[str]:
        return _qmt_only("ContextInfo.get_his_contract_list")

    def get_his_index_data(self, stockCode: str) -> Any:
        return _qmt_only("ContextInfo.get_his_index_data")

    def get_his_st_data(self, stockCode: str) -> Any:
        return _qmt_only("ContextInfo.get_his_st_data")

    def is_stock(self, stock: str) -> bool:
        return _qmt_only("ContextInfo.is_stock")

    def is_fund(self, stock: str) -> bool:
        return _qmt_only("ContextInfo.is_fund")

    def is_future(self, market: str) -> bool:
        return _qmt_only("ContextInfo.is_future")

    def is_suspended_stock(self, stock: str, type: int = 0) -> bool:
        return _qmt_only("ContextInfo.is_suspended_stock")

    # 财务、因子与衍生品
    def get_financial_data(
        self,
        fieldList: list[str],
        stockList: list[str],
        startDate: str,
        endDate: str,
        report_type: str = "report_time",
        pos: int = -1,
    ) -> Any:
        return _qmt_only("ContextInfo.get_financial_data")

    def get_raw_financial_data(
        self,
        fieldList: list[str],
        stockList: list[str],
        startDate: str,
        endDate: str,
        report_type: str = "report_time",
        data_type: str = "dict",
    ) -> Any:
        return _qmt_only("ContextInfo.get_raw_financial_data")

    def get_finance(self, vStock: Any) -> Any:
        return _qmt_only("ContextInfo.get_finance")

    def get_factor_data(
        self,
        field_list: list[str],
        stock_list: list[str],
        start_date: str,
        end_date: str,
    ) -> Any:
        return _qmt_only("ContextInfo.get_factor_data")

    def get_turn_over_rate(self, stockcode: str) -> Any:
        return _qmt_only("ContextInfo.get_turn_over_rate")

    def get_turnover_rate(
        self,
        stock_code: list[str] | None = None,
        start_time: str = "19720101",
        end_time: str = "22010101",
    ) -> Any:
        return _qmt_only("ContextInfo.get_turnover_rate")

    def get_ETF_list(self, market: str, stockcode: str, typeList: list[Any] | None = None) -> Any:
        return _qmt_only("ContextInfo.get_ETF_list")

    def get_option_detail_data(self, stockcode: str) -> dict[str, Any]:
        return _qmt_only("ContextInfo.get_option_detail_data")

    def get_option_iv(self, opt_code: str) -> float:
        return _qmt_only("ContextInfo.get_option_iv")

    def get_option_list(
        self,
        target: str,
        dedate: str,
        opttype: str = "",
        isavailavle: bool = False,
    ) -> list[str]:
        return _qmt_only("ContextInfo.get_option_list")

    def get_option_undl(self, opt_code: str) -> str:
        return _qmt_only("ContextInfo.get_option_undl")

    def get_option_undl_data(self, undl_code_ref: str = "") -> Any:
        return _qmt_only("ContextInfo.get_option_undl_data")

    def bsm_iv(
        self,
        optType: str,
        targetPrice: float,
        strikePrice: float,
        optionPrice: float,
        riskFree: float,
        days: float,
        dividend: float = 0,
    ) -> float:
        return _qmt_only("ContextInfo.bsm_iv")

    def bsm_price(
        self,
        optType: str,
        targetPrice: float,
        strikePrice: float,
        riskFree: float,
        sigma: float,
        days: float,
        dividend: float = 0,
    ) -> float:
        return _qmt_only("ContextInfo.bsm_price")

    def get_hkt_details(self, stock_code: str) -> Any:
        return _qmt_only("ContextInfo.get_hkt_details")

    def get_hkt_statistics(self, stock_code: str) -> Any:
        return _qmt_only("ContextInfo.get_hkt_statistics")

    def get_holder_num(
        self,
        stock_list: list[str] | None = None,
        startTime: str = "",
        endTime: str = "",
        report_type: str = "report_time",
    ) -> Any:
        return _qmt_only("ContextInfo.get_holder_num")

    def get_top10_share_holder(
        self,
        stock_list: list[str],
        data_name: str,
        start_time: str,
        end_time: str,
        report_type: str = "report_time",
    ) -> Any:
        return _qmt_only("ContextInfo.get_top10_share_holder")

    def get_longhubang(
        self,
        stock_list: list[str] | None = None,
        startTime: str = "",
        endTime: str = "",
        count: int = -1,
    ) -> Any:
        return _qmt_only("ContextInfo.get_longhubang")

    def get_north_finance_change(self, period: str) -> Any:
        return _qmt_only("ContextInfo.get_north_finance_change")

    # K 线、时间与绘图
    def get_bar_timetag(self, index: int) -> int:
        return _qmt_only("ContextInfo.get_bar_timetag")

    def get_tick_timetag(self) -> int:
        return _qmt_only("ContextInfo.get_tick_timetag")

    def get_date_location(self, date: str) -> int:
        return _qmt_only("ContextInfo.get_date_location")

    def is_last_bar(self) -> bool:
        return _qmt_only("ContextInfo.is_last_bar")

    def is_new_bar(self) -> bool:
        return _qmt_only("ContextInfo.is_new_bar")

    def get_back_test_index(self) -> Any:
        return _qmt_only("ContextInfo.get_back_test_index")

    def get_net_value(self, barpositon: int) -> float:
        return _qmt_only("ContextInfo.get_net_value")

    def get_risk_free_rate(self, index: int) -> float:
        return _qmt_only("ContextInfo.get_risk_free_rate")

    def paint(
        self,
        name: str,
        data: Any,
        index: int,
        drawStyle: int,
        selectcolor: str = "",
        limit: str = "",
    ) -> Any:
        return _qmt_only("ContextInfo.paint")

    def draw_text(self, condition: bool, position: float, text: str, limit: str = "") -> Any:
        return _qmt_only("ContextInfo.draw_text")

    def draw_icon(self, condition: bool, position: float, type: Any, limit: str = "") -> Any:
        return _qmt_only("ContextInfo.draw_icon")

    def draw_number(
        self,
        cond: bool,
        price: float,
        number: float,
        precision: int,
        limit: str = "",
    ) -> Any:
        return _qmt_only("ContextInfo.draw_number")

    def draw_vertline(
        self,
        condition: bool,
        price1: float,
        price2: float,
        color: str = "",
        limit: str = "",
    ) -> Any:
        return _qmt_only("ContextInfo.draw_vertline")


# ======================== 大 QMT 常用全局结构体声明 ========================


class CAccountDetail:
    m_strAccountID: str
    m_nBrokerType: int
    m_strStatus: str
    m_dAvailable: float
    m_dFrozenCash: float
    m_dInstrumentValue: float
    m_dBalance: float
    m_dFetchBalance: float


class COrderDetail:
    m_strAccountID: str
    m_strInstrumentID: str
    m_strExchangeID: str
    m_strOrderSysID: str
    m_nOpType: int
    m_nOffsetFlag: int
    m_nDirection: int
    m_nOrderPriceType: int
    m_dLimitPrice: float
    m_nVolumeTotalOriginal: int
    m_nVolumeTraded: int
    m_dTradedPrice: float
    m_nOrderStatus: int
    m_strInsertDate: str
    m_strInsertTime: str
    m_strCancelInfo: str
    m_strErrorMsg: str
    m_strOptName: str
    m_strRemark: str


class CDealDetail:
    m_strAccountID: str
    m_strInstrumentID: str
    m_strExchangeID: str
    m_nOpType: int
    m_nOffsetFlag: int
    m_nDirection: int
    m_strTradeID: str
    m_strTradeDate: str
    m_strTradeTime: str
    m_dPrice: float
    m_nVolume: int
    m_dTradeAmount: float
    m_strOrderSysID: str
    m_strRemark: str
    m_dCommission: float


class CPositionDetail:
    m_strAccountID: str
    m_strInstrumentID: str
    m_strExchangeID: str
    m_nVolume: int
    m_nCanUseVolume: int
    m_dOpenPrice: float
    m_dMarketValue: float
    m_nFrozenVolume: int
    m_nOnRoadVolume: int
    m_nYesterdayVolume: int
    m_dAvgOpenPrice: float
    m_nDirection: int
    m_dLastPrice: float
    m_dProfitRate: float
    m_dFloatProfit: float
    m_dPositionProfit: float


# ======================== 大 QMT 常用全局内置函数声明 ========================


def snapshot(data: Any, label: str = "") -> None:
    """非阻塞变量快照探针：在大 QMT 策略中将局部变量（如 ``locals()``）实时输出至外部终端。"""
    _qmt_only("snapshot")


def passorder(
    opType: int,
    orderType: int,
    accountid: str,
    orderCode: str,
    prType: int,
    price: float,
    volume: int | float,
    strategyName: str,
    quickTrade: int,
    userOrderId: str,
    ContextInfo: ContextInfo,
) -> Any:
    """大 QMT 通用下单函数。"""
    return _qmt_only("passorder")


def cancel(
    orderId: str,
    accountId: str,
    accountType: str,
    ContextInfo: ContextInfo,
) -> Any:
    """大 QMT 撤单函数。"""
    return _qmt_only("cancel")


def cancel_task(taskId: Any, accountId: str, accountType: str, ContextInfo: ContextInfo) -> Any:
    """撤销算法单任务。"""
    return _qmt_only("cancel_task")


def get_trade_detail_data(
    accountId: str,
    accountType: str,
    dataType: str,
    strategyName: str = "",
) -> list[Any]:
    """查询资金/持仓/委托/成交明细（``account`` / ``position`` / ``order`` / ``deal``）。"""
    return _qmt_only("get_trade_detail_data")


def algo_passorder(*args: Any, **kwargs: Any) -> Any:
    """大 QMT 算法下单函数。"""
    return _qmt_only("algo_passorder")


def smart_algo_passorder(*args: Any, **kwargs: Any) -> Any:
    """大 QMT 智能算法下单函数。"""
    return _qmt_only("smart_algo_passorder")


def order(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("order")


def order_shares(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("order_shares")


def order_lots(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("order_lots")


def order_value(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("order_value")


def order_percent(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("order_percent")


def order_target_value(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("order_target_value")


def order_target_percent(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("order_target_percent")


def buy_open(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("buy_open")


def sell_open(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("sell_open")


def buy_close_tdayfirst(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("buy_close_tdayfirst")


def buy_close_ydayfirst(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("buy_close_ydayfirst")


def sell_close_tdayfirst(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("sell_close_tdayfirst")


def sell_close_ydayfirst(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("sell_close_ydayfirst")


def margincash_open(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("margincash_open")


def margincash_close(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("margincash_close")


def marginsec_open(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("marginsec_open")


def marginsec_close(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("marginsec_close")


def query_credit_account(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("query_credit_account")


def can_cancel_order(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("can_cancel_order")


def get_last_order_id(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("get_last_order_id")


def timetag_to_datetime(timetag: int, fmt: str = "%Y%m%d %H:%M:%S") -> str:
    """将大 QMT 毫秒时间戳转换为格式化日期时间字符串。"""
    return _qmt_only("timetag_to_datetime")


def download_history_data(*args: Any, **kwargs: Any) -> Any:
    """下载历史行情数据。"""
    return _qmt_only("download_history_data")


def get_sector_list() -> list[str]:
    return _qmt_only("get_sector_list")


def get_stock_list_in_sector(sector_name: str, real_timetag: int = -1) -> list[str]:
    return _qmt_only("get_stock_list_in_sector")


def get_industry_name_of_stock(industry_name: str, stock_code: str) -> Any:
    return _qmt_only("get_industry_name_of_stock")


def get_etf_info(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("get_etf_info")


def get_etf_iopv(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("get_etf_iopv")


def get_ipo_data(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("get_ipo_data")


def get_new_purchase_limit(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("get_new_purchase_limit")


def get_st_status(*args: Any, **kwargs: Any) -> Any:
    return _qmt_only("get_st_status")


__all__ = [
    "CAccountDetail",
    "CDealDetail",
    "COrderDetail",
    "CPositionDetail",
    "ContextInfo",
    "algo_passorder",
    "buy_close_tdayfirst",
    "buy_close_ydayfirst",
    "buy_open",
    "can_cancel_order",
    "cancel",
    "cancel_task",
    "download_history_data",
    "get_etf_info",
    "get_etf_iopv",
    "get_industry_name_of_stock",
    "get_ipo_data",
    "get_last_order_id",
    "get_new_purchase_limit",
    "get_sector_list",
    "get_st_status",
    "get_stock_list_in_sector",
    "get_trade_detail_data",
    "margincash_close",
    "margincash_open",
    "marginsec_close",
    "marginsec_open",
    "order",
    "order_lots",
    "order_percent",
    "order_shares",
    "order_target_percent",
    "order_target_value",
    "order_value",
    "passorder",
    "query_credit_account",
    "sell_close_tdayfirst",
    "sell_close_ydayfirst",
    "sell_open",
    "smart_algo_passorder",
    "snapshot",
    "timetag_to_datetime",
]
