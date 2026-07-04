
from dataclasses import dataclass
import datetime as dt
from enum import Enum
from typing import List, Optional

class OrderType(Enum):
    LIMIT = 1
    MARKET = 2
    STOP_MARKET = 3
    STOP_LIMIT = 4
    TWAP = 5
    SCHEDULED_POST = 6
    SMART_POST = 7
    SMART_STOP = 8
    TIME_DURATION = 9
    SA_INIT_EXEC_1 = 10 # SINGLE ASSET INIT EXEC
    PAIRS_INIT_EXEC_1 = 11 # PAIR INIT EXEC
    PAIRS_PFT_TAKE_1 = 12 # PAIR PFT TAKE
    PAIRS_STOP_LOSS_1 = 13 # PAIR STOP LOSS

class TimeInForce(Enum):
    GTC = 1
    IOC = 2
    FOK = 3
    GTD = 4


####### SERVER SOCKET ########
class TradeObjectStatus(Enum):
    INIT = 1
    OPEN = 2
    CLOSED = 3
    TP_SL_EXECUTED = 4
    COMPLETED = 5
    CANCELLED = 6
    ERROR = 7

class ZmqServerReqMsgType(Enum):
    HEARTBEAT = 1
    PLACE_ORDER = 2
    GET_ORDER_DETAILS = 3
    CANCEL_ORDER = 4
    MODIFY_ORDER = 5
    GET_INSTRUMENT_STATUS = 6
    CANCEL_STALL_ORDER = 7
    MASS_CANCEL = 8

class ResponseStatus(Enum):
    SUCCESS = 1
    FAILED = 2
    RETRY = 3


## Recevied from the server
class OrderStatusState(Enum):
    OPEN = 1
    CLOSED = 2
    CANCELLED = 3
    ERROR = 4
    REJECTED = 5
    
class OrderExecType(Enum):
    NEW = 1
    PARTIALLY_FILLED = 2
    FILLED = 3
    DONE_FOR_DAY = 4
    CANCELLED = 5
    REPLACE = 6
    PENDING_CANCEL = 7
    STOPPED = 8
    REJECTED = 9
    PENDING_NEW = 10
    EXPIRED = 11
    PENDING_REPLACE = 12
    TRADE = 13
    TRADE_CANCEL = 14
    ORDER_STATUS = 15
    OPEN = 16
    CLOSED = 17
    ERROR = 18
    UNKNOWN = -1

class SideEnum(Enum):
    BUY = 1
    SELL = 2

class ExecutionLegs(Enum):
    SINGLE_LEG = 1
    MULTI_LEG = 2

class CancellationScope(Enum):
    MULTI_LEG = 1
    SINGLE_LEG = 2
    ALL = 3


class CancellationType(Enum):
    """
    Soft cancel and hard cancel will only work in trading hours. 
    Terminate will work in all cases.
    """
    SOFT_CANCEL = 1 # NORMAL CANCELLATION.
    HARD_CANCEL = 2 # HARD CANCELLATION. `cancel open order if any` no matter the order state
    TERMINATE = 3 # Directly pop the order from the open order dict.

class ExecPurpose(Enum):
    """
    If any changes made to this enum, please update the `exec_purpose` in `SIGNAL_MISMATCH_CONFIG` and also it may require code change in `EOD DAILY REPORT` and `SYSTEM WATCH LIVE EXECUTION MONITORING.`
    
    """
    SA_INIT_EXEC_ENTRY = 'sa_init_exec_entry'
    SA_INIT_EXEC_EXIT = 'sa_init_exec_exit' # For single asset init exec entry and exit.
    SA_PFT_TAKE_EXIT = 'sa_pft_take_exit'
    SA_STOP_LOSS_EXIT = 'sa_stop_loss_exit'
    SA_INIT_EXEC_2ND_ENTRY = 'sa_init_exec_2nd_entry' # For single asset init exec 2nd entry in case of reversal.
    SA_SL_MARKET_EXIT = 'sa_sl_market_exit' # For single asset stop loss market exit. This is when we cancel the stop loss order and then send a market order to exit.
    SA_TP_MARKET_EXIT = 'sa_tp_market_exit' # For single asset take profit market exit. This is when we cancel the take profit order and then send a market order to exit.
    SA_IMBALANCE_MARKET_EXIT = 'sa_imbalance_market_exit' # For single asset imbalance market exit. This is when we cancel the imbalance order and then send a market order to exit.

    PAIRS_INIT_EXEC_ENTRY = 'pairs_init_exec_entry' # For pairs init exec entry.
    PAIRS_INIT_EXEC_EXIT = 'pairs_init_exec_exit' # For pairs init exec exit.
    PAIRS_PFT_TAKE_EXIT = 'pairs_pft_take_exit' # For pairs pft take exit.
    PAIRS_STOP_LOSS_EXIT = 'pairs_stop_loss_exit' # For pairs stop loss exit.
    PAIRS_INIT_EXEC_2ND_ENTRY = 'pairs_init_exec_2nd_entry' # For pairs init exec 2nd entry in case of reversal.
    PAIRS_IMBALANCE_MARKET_EXIT = 'pairs_imbalance_market_exit' # For pairs imbalance market exit. This is when we cancel the imbalance order and then send a market order to exit.

class BasePlaceOrder:
    def __init__(self, client_id, symbol, qty, side, exchange, current_price, signal_id, account, child_trading_model, signal, signal_floor_time, exec_purpose):
        self.client_id = client_id
        self.symbol = symbol
        self.qty = qty
        self.side = side
        self.exchange = exchange
        self.current_price = current_price
        self.signal_id = signal_id
        self.account = account
        self.child_trading_model = child_trading_model
        self.signal = signal
        self.signal_floor_time = signal_floor_time
        self.exec_purpose = exec_purpose # entry/exit/roll
        
        assert isinstance(self.side, SideEnum), "Side should be of type SideEnum"

    def __str__(self):
        msg_ = f"Client ID: {self.client_id}, Symbol: {self.symbol}, Qty: {self.qty}, Side: {self.side}, Exchange: {self.exchange}, Current Price: {self.current_price}, Signal ID: {self.signal_id}, "
        msg_ += f"Account: {self.account}, Child Model: {self.child_trading_model}, Signal: {self.signal}, Signal Floor Time: {self.signal_floor_time}, Exec Purpose: {self.exec_purpose}"
        return msg_


##
class BasePlaceOrderMleg:
    def __init__(self, client_id, symbol1, symbol2, qty1, qty2, side1, side2, exchange, current_price, signal_id, account, child_trading_model, signal, signal_floor_time, exec_purpose, order_tag):
        self.client_id = client_id
        self.symbol1 = symbol1
        self.symbol2 = symbol2
        self.qty1 = qty1
        self.qty2 = qty2
        self.side1 = side1
        self.side2 = side2
        self.exchange = exchange
        self.current_price = current_price
        self.signal_id = signal_id
        self.account = account
        self.child_trading_model = child_trading_model
        self.signal = signal
        self.signal_floor_time = signal_floor_time
        self.exec_purpose = exec_purpose
        self.order_tag = order_tag

        assert isinstance(self.side1, SideEnum), "Side should be of type SideEnum"
        assert isinstance(self.side2, SideEnum), "Side should be of type SideEnum"

    def __str__(self):
        msg_ = f"Client ID: {self.client_id}, Symbol1: {self.symbol1}, Qty1: {self.qty1}, Side1: {self.side1}, Symbol2: {self.symbol2}, Qty2: {self.qty2}, Side2: {self.side2}, "
        msg_ += f"Exchange: {self.exchange}, Current Price: {self.current_price}, Signal ID: {self.signal_id}, Account: {self.account}, Child Model: {self.child_trading_model} "
        msg_ += f"Signal: {self.signal} Signal Floor Time: {self.signal_floor_time}, Exec Purpose: {self.exec_purpose}"
        return msg_


class MaghaSomOrder(BasePlaceOrder):
    def __init__(self, client_id, symbol, qty, side, exchange, current_price, signal_id, account, child_trading_model, aggression, post_only, ex_destination, signal, signal_floor_time, exec_purpose=None):
        super().__init__(client_id, symbol, qty, side, exchange, current_price, signal_id, account, child_trading_model, signal, signal_floor_time, exec_purpose)
        self.aggression = aggression
        self.post_only = post_only
        self.ex_destination = ex_destination
        self.stall_order = False

        self.print_str = f"Client ID: {self.client_id}, Symbol: {self.symbol}, Qty: {self.qty}, Side: {self.side}, Exchange: {self.exchange}, Current Price: {self.current_price}, Signal ID: {self.signal_id}, Account: {self.account}, Child Model: {self.child_trading_model}, Aggression: {self.aggression}, Post Only: {self.post_only}, Ex Destination: {self.ex_destination}, Signal: {self.signal}"

    def sa_init_exec_1(self, order_key: str):
        self.order_key = order_key
        self.order_type = OrderType.SA_INIT_EXEC_1
        self.print_str += f", Order Key: {self.order_key}, Order Type: {self.order_type}"

    def twap_order(self, end_offset, interval_sec):
        self.end_offset = end_offset
        self.interval_sec = interval_sec
        self.order_type = OrderType.TWAP
        self.print_str += f", End Offset: {self.end_offset}, Interval Sec: {self.interval_sec}, Order Type: {self.order_type}"
    
    def scheduled_post_order(self, end_offset, interval_sec):
        self.end_offset = end_offset
        self.interval_sec = interval_sec
        self.order_type = OrderType.SCHEDULED_POST
        self.print_str += f", End Offset: {self.end_offset}, Interval Sec: {self.interval_sec}, Order Type: {self.order_type}"
        
    def smart_post_order(self, limit_price=None):
        self.limit_price = limit_price
        self.order_type = OrderType.SMART_POST
        self.print_str += f", Limit Price: {self.limit_price}, Order Type: {self.order_type}"
        # self.stall_order = stall_order
        # self.stall_timeout = stall_timeout
        # self.stall_pct = stall_pct
        
    def smart_stop_order(self, stop_price):
        self.stop_price = stop_price
        self.order_type = OrderType.SMART_STOP
        self.print_str += f", Stop Price: {self.stop_price}, Order Type: {self.order_type}"
        # self.stall_order = stall_order
        # self.stall_timeout = stall_timeout
        # self.stall_pct = stall_pct
    
    def market_order(self):
        self.order_type = OrderType.MARKET
        self.print_str += f", Order Type: {self.order_type}"
    
    def __str__(self):
        return self.print_str
    

##
class PhalgunaMangalOrderMleg(BasePlaceOrderMleg):
    def __init__(self, client_id, symbol1, symbol2, qty1, qty2, side1, side2, exchange, current_price, signal_id, account, child_trading_model, signal, signal_floor_time, exec_purpose):
        super().__init__(client_id, symbol1, symbol2, qty1, qty2, side1, side2, exchange, current_price, signal_id, account, child_trading_model, signal, signal_floor_time, exec_purpose)
        self.leg1_info = BasePlaceOrder(client_id=client_id, symbol=symbol1, qty=qty1, side=side1, exchange=exchange, current_price=current_price, 
                                        signal_id=signal_id, account=account, child_trading_model=child_trading_model, signal=signal, signal_floor_time=signal_floor_time, exec_purpose=exec_purpose)
        
        self.leg2_info = BasePlaceOrder(client_id=client_id, symbol=symbol2, qty=qty2, side=side2, exchange=exchange, current_price=current_price,
                                        signal_id=signal_id, account=account, child_trading_model=child_trading_model, signal=signal, signal_floor_time=signal_floor_time, exec_purpose=exec_purpose)

    def pairs_init_exec_1(self, signal_price, init_update_interval, chunk_seconds, max_mvnt, max_timeout, leg1_aggression, leg2_aggression, 
                           max_timeout_order_update_interval, max_timeout_end_duration):

        self.signal_price = signal_price # raw arrival ratio as per the numba loop
        self.init_update_interval = init_update_interval # Modifying both legs order every x seconds to maintain the limit spread. 
        self.chunk_seconds = chunk_seconds
        self.max_mvnt = max_mvnt # Post this we do market on Leg1 for the remaining qty and start aggressive quoting on Leg2
        self.max_timeout = max_timeout # After this time, we will go market on Leg1 (remaining qty) and aggressive on Leg2
        self.leg1_aggression = leg1_aggression # 1 -> BA MID (else best BA) 2-> BEST BA 3-> BEST BA + 1 tick
        self.leg2_aggression = leg2_aggression # 1 -> BA MID (else best BA) 2-> BEST BA 3-> BEST BA + 1 tick
        self.max_timeout_order_update_interval = max_timeout_order_update_interval # After how much to update the order when we enter aggressive quoting.
        self.max_timeout_end_duration = max_timeout_end_duration # After this time, we go market on the remaining qty.

        self.order_type = OrderType.PAIRS_INIT_EXEC_1

    def pairs_pft_take_1(self, signal_price, init_update_interval, chunk_seconds, max_mvnt, max_timeout, leg1_aggression, leg2_aggression, 
                           max_timeout_order_update_interval, max_timeout_end_duration):

        """THIS IS FOR PAIRS PFT TAKE"""
        self.signal_price = signal_price # raw arrival ratio as per the numba loop
        self.init_update_interval = init_update_interval # Modifying both legs order every x seconds to maintain the limit spread. 
        self.chunk_seconds = chunk_seconds
        self.max_mvnt = max_mvnt # Post this we do market on Leg1 for the remaining qty and start aggressive quoting on Leg2
        self.max_timeout = max_timeout # After this time, we will go market on Leg1 (remaining qty) and aggressive on Leg2
        self.leg1_aggression = leg1_aggression # 1 -> BA MID (else best BA) 2-> BEST BA 3-> BEST BA + 1 tick
        self.leg2_aggression = leg2_aggression # 1 -> BA MID (else best BA) 2-> BEST BA 3-> BEST BA + 1 tick
        self.max_timeout_order_update_interval = max_timeout_order_update_interval # After how much to update the order when we enter aggressive quoting.
        self.max_timeout_end_duration = max_timeout_end_duration # After this time, we go market on the remaining qty.
        self.order_type = OrderType.PAIRS_PFT_TAKE_1

    def pairs_stop_loss_1(self, signal_price, init_update_interval, chunk_seconds, max_mvnt, max_timeout, leg1_aggression, leg2_aggression, 
                           max_timeout_order_update_interval, max_timeout_end_duration):

        """THIS IS FOR PAIRS STOP LOSS"""
        self.signal_price = signal_price # raw arrival ratio as per the numba loop
        self.init_update_interval = init_update_interval # Modifying both legs order every x seconds to maintain the limit spread. 
        self.chunk_seconds = chunk_seconds
        self.max_mvnt = max_mvnt # Post this we do market on Leg1 for the remaining qty and start aggressive quoting on Leg2
        self.max_timeout = max_timeout # After this time, we will go market on Leg1 (remaining qty) and aggressive on Leg2
        self.leg1_aggression = leg1_aggression # 1 -> BA MID (else best BA) 2-> BEST BA 3-> BEST BA + 1 tick
        self.leg2_aggression = leg2_aggression # 1 -> BA MID (else best BA) 2-> BEST BA 3-> BEST BA + 1 tick
        self.max_timeout_order_update_interval = max_timeout_order_update_interval # After how much to update the order when we enter aggressive quoting.
        self.max_timeout_end_duration = max_timeout_end_duration # After this time, we go market on the remaining qty.
        self.order_type = OrderType.PAIRS_STOP_LOSS_1


class PhalgunaMangalOrder(BasePlaceOrder):
    def __init__(self, client_id, symbol, qty, side, exchange, current_price, signal_id, account, child_trading_model, signal, signal_floor_time, exec_purpose):
        super().__init__(client_id, symbol, qty, side, exchange, current_price, signal_id, account, child_trading_model, signal, signal_floor_time, exec_purpose)
    
    def market_order(self):
        self.order_type = OrderType.MARKET
    
    def limit_order(self, limit_price, hit_market):
        self.limit_price = limit_price
        self.order_type = OrderType.LIMIT
        self.hit_market = hit_market
    
    def stop_order(self, stop_price):
        self.stop_price = stop_price
        self.order_type = OrderType.STOP_MARKET
        self.hit_market = False
        
    def twap_order(self, interval_sec):
        self.interval_sec = interval_sec
        self.order_type = OrderType.TWAP
    
    def time_duration_order(self, interval_sec, duration, limit_price_type, limit_ticks_away):
        self.interval_sec = interval_sec
        self.duration = duration
        self.limit_price_type = limit_price_type
        self.limit_ticks_away = limit_ticks_away
        self.order_type = OrderType.TIME_DURATION
    
    def custom_execution_1(self, signal_price, chunk_seconds, max_mvnt, max_timeout, aggression, max_timeout_order_update_interval, max_timeout_end_duration):
        self.signal_price = signal_price # raw arrival price as per numba loop.
        self.chunk_seconds = chunk_seconds # Modifying order every x seconds as long as modified price is better than signal_price and against the `limit_price`
        self.max_mvnt = max_mvnt # signal_price*(1+-max_mvnt) we go market on the remaining qty
        self.max_timeout = max_timeout # After this time, we will go aggressive on the quoting

        ## MAX TIMEOUT PARAMS
        self.aggression = aggression # 1 -> BA MID (else best BA) 2-> BEST BA 3-> BEST BA + 1 tick
        self.max_timeout_order_update_interval = max_timeout_order_update_interval # After how much to update the order when we enter aggressive quoting.
        self.max_timeout_end_duration = max_timeout_end_duration # After this time, we go market on the remaining qty.
        self.order_type = OrderType.SA_INIT_EXEC_1 # enum member CUSTOM_EXECUTION_1 (=10) was renamed SA_INIT_EXEC_1; same wire value


##
class ChaitraSomOrderMleg(BasePlaceOrderMleg):
    def __init__(self, client_id, symbol1, symbol2, qty1, qty2, side1, side2, exchange, current_price, signal_id, account, child_trading_model, signal, signal_floor_time, exec_purpose):
        super().__init__(client_id, symbol1, symbol2, qty1, qty2, side1, side2, exchange, current_price, signal_id, account, child_trading_model, signal, signal_floor_time, exec_purpose)
        self.leg1_info = BasePlaceOrder(client_id=client_id, symbol=symbol1, qty=qty1, side=side1, exchange=exchange, current_price=current_price, 
                                        signal_id=signal_id, account=account, child_trading_model=child_trading_model, signal=signal, signal_floor_time=signal_floor_time, exec_purpose=exec_purpose)
        
        self.leg2_info = BasePlaceOrder(client_id=client_id, symbol=symbol2, qty=qty2, side=side2, exchange=exchange, current_price=current_price,
                                        signal_id=signal_id, account=account, child_trading_model=child_trading_model, signal=signal, signal_floor_time=signal_floor_time, exec_purpose=exec_purpose)

    def pairs_init_exec_1(self, order_key: str):
        self.order_key = order_key
        self.order_type = OrderType.PAIRS_INIT_EXEC_1

    def pairs_pft_take_1(self, order_key: str):
        self.order_key = order_key
        self.order_type = OrderType.PAIRS_PFT_TAKE_1

    def pairs_stop_loss_1(self, order_key: str):
        self.order_key = order_key
        self.order_type = OrderType.PAIRS_STOP_LOSS_1

# vaisakha_som
class VaisakhaSomOrderMleg(BasePlaceOrderMleg):
    def __init__(self, client_id, symbol1, symbol2, qty1, qty2, side1, side2, exchange, current_price, signal_id, account, child_trading_model, signal, signal_floor_time, exec_purpose, order_tag):
        super().__init__(client_id, symbol1, symbol2, qty1, qty2, side1, side2, exchange, current_price, signal_id, account, child_trading_model, signal, signal_floor_time, exec_purpose, order_tag)
        self.leg1_info = BasePlaceOrder(client_id=client_id, symbol=symbol1, qty=qty1, side=side1, exchange=exchange, current_price=current_price, 
                                        signal_id=signal_id, account=account, child_trading_model=child_trading_model, signal=signal, signal_floor_time=signal_floor_time, exec_purpose=exec_purpose)
        
        self.leg2_info = BasePlaceOrder(client_id=client_id, symbol=symbol2, qty=qty2, side=side2, exchange=exchange, current_price=current_price,
                                        signal_id=signal_id, account=account, child_trading_model=child_trading_model, signal=signal, signal_floor_time=signal_floor_time, exec_purpose=exec_purpose)

    def pairs_init_exec_1(self, order_key: str):
        self.order_key = order_key
        self.order_type = OrderType.PAIRS_INIT_EXEC_1

    def pairs_pft_take_1(self, order_key: str):
        self.order_key = order_key
        self.order_type = OrderType.PAIRS_PFT_TAKE_1

    def pairs_stop_loss_1(self, order_key: str):
        self.order_key = order_key
        self.order_type = OrderType.PAIRS_STOP_LOSS_1




@dataclass
class BaseZmqServer:
    source : str
    req_type: ZmqServerReqMsgType

@dataclass
class OrderInfo:
    order_id: str
    trd_obj_status: TradeObjectStatus
    raw_order_status: OrderStatusState
    exec_type: OrderExecType
    updated_time: dt.datetime # As per the FIX message.
    sent_qty: float
    executed_qty: float
    avg_price: float
    remaining_qty: float
    side: SideEnum
    raw_data: dict
    fees: float = 0.0
    
    def __str__(self) -> str:
        return f"Order ID: {self.order_id}, Trade Object Status: {self.trd_obj_status}, Raw Order Status: {self.raw_order_status}, Updated Time: {self.updated_time}, Sent Qty: {self.sent_qty}, Executed Qty: {self.executed_qty}, Avg Price: {self.avg_price}, Remaining Qty: {self.remaining_qty}, Side: {self.side}"

@dataclass
class OrderInfoMleg:
    order_id: str
    trd_obj_status: TradeObjectStatus
    raw_order_status: OrderStatusState
    exec_type: OrderExecType
    updated_time: dt.datetime
    sent_qty1: float
    sent_qty2: float
    executed_qty1: float
    executed_qty2: float
    avg_price1: float
    avg_price2: float
    remaining_qty1: float
    remaining_qty2: float
    side1: SideEnum
    raw_data: dict
    fees1: float = 0.0
    fees2: float = 0.0
    
    def __str__(self) -> str:
        msg_ = f"Order ID: {self.order_id}, Trade Object Status: {self.trd_obj_status}, Raw Order Status: {self.raw_order_status}, Updated Time: {self.updated_time}, "
        msg_ += f"Sent Qty1: {self.sent_qty1}, Executed Qty1: {self.executed_qty1}, Avg Price1: {self.avg_price1}, Remaining Qty1: {self.remaining_qty1}, Side1: {self.side1}, "
        msg_ += f"Sent Qty2: {self.sent_qty2}, Executed Qty2: {self.executed_qty2}, Avg Price2: {self.avg_price2}, Remaining Qty2: {self.remaining_qty2}, "
        msg_ += f"Fees1: {self.fees1}, Fees2: {self.fees2}"
        return msg_
    

@dataclass
class GetOrderDetailsRequestMsg(BaseZmqServer):
    order_id: str
    child_trading_model: int

    def __str__(self) -> str:
        return f"Order ID: {self.order_id}, Child Trading Model: {self.child_trading_model}"

@dataclass
class GetOrderDetailsResponseMsg:
    status: ResponseStatus
    order_id: str
    order_info: OrderInfo
    type: ZmqServerReqMsgType = ZmqServerReqMsgType.GET_ORDER_DETAILS

    def __str__(self) -> str:
        return f"Response: {self.status}, Order ID: {self.order_id}, Child Trading Model: {self.order_info}"


@dataclass
class PlaceOrderRequestMsg(BaseZmqServer):
    child_trading_model: int
    order_params: MaghaSomOrder | PhalgunaMangalOrder
    sent_time: dt.datetime = dt.datetime.utcnow()

    def __str__(self) -> str:
        return f"Child Trading Model: {self.child_trading_model}, Order Params: {self.order_params} Sent Time: {self.sent_time}"

@dataclass
class MofifyOrderRequestMsg(BaseZmqServer):
    order_id: str
    child_trading_model: int
    side: SideEnum
    order_type: OrderType
    account: str
    new_qty: float
    new_price: float = None
    stop_px: float = None
    hit_market : bool = False # Hit Market if modify is rejected
    tif : Enum = None

    def __str__(self) -> str:
        msg_ = "Modify Order Request: "
        msg_ += f"Order ID: {self.order_id}, Child Trading Model: {self.child_trading_model}, Side: {self.side}, Order Type: {self.order_type}, Account: {self.account}, "
        msg_ += f"New Qty: {self.new_qty}, New Price: {self.new_price}, Stop Price: {self.stop_px}, Hit Market: {self.hit_market}, TIF: {self.tif}"
        return msg_


@dataclass
class MofifyOrderRequestMsgMleg(BaseZmqServer):
    order_id: str
    child_trading_model: int
    new_price: float = None
    stop_px: float = None

    def __str__(self) -> str:
        msg_ = "Modify Order Request: "
        msg_ += f"Order ID: {self.order_id}, Child Trading Model: {self.child_trading_model}, New Price: {self.new_price}, Stop Price: {self.stop_px}"
        return msg_
    

## CANCELLING STALL ORDER
@dataclass
class CancelStallOrderRequestMsg(BaseZmqServer):
    cancellation_scope: CancellationScope
    cancellation_type: CancellationType
    child_trading_model: Optional[List[int]] = None # Child trading models. [60001, 600002, 80002]
    underlying: Optional[List[str]] = None # Underlying symbols. ['ES', 'NQ']
    order_id: Optional[str] = None # Order ID. '123456'


@dataclass
class ModifyOrderResponseMsg(GetOrderDetailsResponseMsg):
    status: ResponseStatus
    order_id: str
    order_info: OrderInfo = None
    type: ZmqServerReqMsgType = ZmqServerReqMsgType.MODIFY_ORDER

    def __str__(self) -> str:
        return f"Response: {self.status}, Order ID: {self.order_id}, Child Trading Model: {self.order_info}"

@dataclass
class PlaceOrderResponseMsg:
    status: ResponseStatus
    order_id: str
    child_trading_model: int
    type: ZmqServerReqMsgType = ZmqServerReqMsgType.PLACE_ORDER

    def __str__(self) -> str:
        return f"Status: {self.status} Order ID: {self.order_id}, Child Trading Model: {self.child_trading_model}"

@dataclass
class HeartBeatRequestMsg(BaseZmqServer):
    sent_time: dt.datetime
        
    def __str__(self) -> str:
        return "Heartbeat"

@dataclass
class HeartBeatResponseMsg:
    status: ResponseStatus
    server_start_time: dt.datetime
    type: ZmqServerReqMsgType = ZmqServerReqMsgType.HEARTBEAT

    def __str__(self) -> str:
        return f"Recv Time: {self.server_start_time}"


##
@dataclass
class CancelOrderRequestMsg(BaseZmqServer):
    order_id: str
    child_trading_model: int
    account: str = ""
    ex_destination: str = ""

    def __str__(self) -> str:
        return f"Order ID: {self.order_id}, Child Trading Model: {self.child_trading_model}"

@dataclass
class CancelOrderResponseMsg(GetOrderDetailsResponseMsg):
    type: ZmqServerReqMsgType = ZmqServerReqMsgType.CANCEL_ORDER
    retry_seconds: float = 0 # if retry is needed. This will be used in case of threaded orders.


### CREATING EXCEPTIONS
class ZmqServerException(Exception):
    pass

class SocketNotConnectedException(ZmqServerException):
    
    def __init__(self, msg: str, child_model: str):
        self.msg = msg
        self.child_model = child_model
        super().__init__(self.msg)

    def __str__(self):
        return f"Error: {self.msg}, Child Model: {self.child_model}"


class MaxRetryException(ZmqServerException):
    def __init__(self, msg: str, child_model: str, retry_count: int):
        self.msg = msg
        self.child_model = child_model
        self.retry_count = retry_count
        super().__init__(self.msg)

    def __str__(self):
        return f"Error: {self.msg}, Child Model: {self.child_model}. Retry Count: {self.retry_count}"


class OrderStateException(Exception):
    pass


class InvalidOrderStateException(OrderStateException):
    def __init__(self, msg: str, order_id: str):
        self.msg = msg
        self.order_id = order_id
        super().__init__(self.msg)

    def __str__(self):
        return f"Error: {self.msg}, Order ID: {self.order_id}"



