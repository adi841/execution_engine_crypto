
import random
import string
from dataclasses import dataclass
from utils.zmq_server_schema import SideEnum
from typing import List
import datetime as dt
import copy

def round_decimal(num_str):
    integer_part, decimal_part = num_str.split('.')
    return len(decimal_part.rstrip('0'))

def generate_secret_key(length=5):
    characters = string.ascii_letters + string.digits  # Includes uppercase, lowercase letters, and digits
    secret_key = ''.join(random.choices(characters, k=length))
    return secret_key

def symbol_order_key_check(symbol1_raw, symbol2_raw, order_key_raw):
    """
    Example: symbol1 = BTC-USDT.PERP, symbol2 = ETH-USDT.PERP
    Possible order keys:
        # Case 1:
            - BTC-USDT.PERP_ETH-USDT.PERP_BRK_C1
        # Case 2:
            - BTCUSDT_ETHUSDT_BRK_C1
        # Case 3:
            - BTCUSDT_ETHUSDT_BRK_C1
    """

    symbol1 = copy.deepcopy(symbol1_raw).lower()
    symbol2 = copy.deepcopy(symbol2_raw).lower()
    order_key = copy.deepcopy(order_key_raw).lower()

    # Case 1:
    if (symbol1 in order_key) and (symbol2 in order_key):
        return None
    
    # Case 2:
    if (symbol1.split("-")[0] in order_key) and (symbol2.split("-")[0] in order_key):
        return None

    # Case 3:
    if (symbol1.split(".")[0].replace("-", "") in order_key) and (symbol2.split(".")[0].replace("-", "") in order_key):
        return None

    txt = f"Symbol {symbol1} or {symbol2} not in order key {order_key}"
    return txt



def place_order_checks(symbol1, symbol2, order_param_key, account1, account_base):
    txt = symbol_order_key_check(symbol1, symbol2, order_param_key)
    if txt is not None:
        return txt
    
    if account_base is None: # Can't check since account_base is not available.
        return None
    
    elif account1 != account_base:
        return f"Account {account1} is not the same as account {account_base}"


##
@dataclass(frozen=True)
class ClientOrderInfoMleg: # Any changes to this class should be reflected in the redis_base.py file.
    client_order_id: str
    symbol1: str
    qty1: float
    side1: SideEnum
    symbol2: str
    qty2: float
    side2: SideEnum
    account: str

@dataclass
class MlegGroupingOrderInfo:
    symbol1: str
    qty1: float
    symbol2: str
    qty2: float
    account: str
    long_client_order_ids: List[str]  # When Leg2 is long
    short_client_order_ids: List[str] # When Leg1 is short
    order_param_key: str

@dataclass
class ParentOrderRetryTracker:
    parent_order_id: str
    last_retry_time: dt.datetime
    order_sent_time: dt.datetime
    symbol1: str
    side1: SideEnum
    qty1: float
    symbol2: str
    side2: SideEnum
    qty2: float
    order_param_key: str
    account: str
    logger_name: str
    retry_cnt: int = 0

@dataclass
class ChildOrderExecution:
    """Tracks execution details for a child order"""
    client_order_id: str
    symbol1: str
    symbol2: str
    executed_qty1: float = 0.0
    executed_qty2: float = 0.0
    avg_price1: float = 0.0
    avg_price2: float = 0.0
    fees1: float = 0.0
    fees2: float = 0.0
    is_netted: bool = False  # True if this order was netted against opposite side

