
from dataclasses import dataclass
from enum import Enum
from typing import List
import datetime as dt

class WriteTypeDB(Enum):
    CHILD_PARENT = 1
    TRADE_LOG = 2
    DUST_ORDER = 3
    EXEC_REPORT_GROUPING = 4

@dataclass(frozen=True)
class DustOrderInfo:
    id: str
    symbol: str
    side: str
    sent_qty: float
    executed_qty: float
    price: float
    source: str

@dataclass(frozen=True)
class ExecReportGroupingInfo:
    signal_time: dt.datetime
    child_trading_model: str
    security_symbol: str
    avg_exec_price: float
    signal_id: str
    side: str
    sent_quantity: float
    executed_quantity: float
    order_type: str
    exec_purpose: str
    order_ids: List[str]
    trading_fee: float
    order_tag: str
