import sys
import time
import quickfix as fix
import copy
import asyncio
import traceback
import redis
from collections import OrderedDict, namedtuple
import datetime as dt
import os
import numpy as np
import random
import threading
from queue import Queue
import time
from enum import Enum
import math
import hjson
import pickle
import json
import fcntl

import warnings
warnings.filterwarnings("ignore")

from config import configObject
from shared_codes.utils.config_utils import connect_postgre, get_s3_config
from shared_codes.utils.market_timings_utils import get_last_market_open_time, is_market_open
from .fix_utils import process_fix_message, get_order_status_state, round_decimal, build_stall_order_request
from .base_app import BaseFixApplication
from utils.zmq_server_schema import ZmqServerReqMsgType, ResponseStatus, OrderStatusState, SideEnum, GetOrderDetailsResponseMsg, PlaceOrderResponseMsg, CancelOrderRequestMsg, TradeObjectStatus
from utils.zmq_server_schema import PhalgunaMangalOrder, OrderType, OrderInfo, OrderExecType, CancelOrderResponseMsg, MofifyOrderRequestMsg, ModifyOrderResponseMsg, BasePlaceOrder, OrderInfoMleg
from utils.zmq_server_schema import MofifyOrderRequestMsgMleg, CancellationScope, CancelStallOrderRequestMsg, CancellationType
from data.databento.dbn_shm_utils import DbnShmDataHandler, DbnInstStatusHandler, InstAtrSnapshotHandler

import warnings
warnings.filterwarnings("ignore")

# LIMIT_PRICE_CHECK_THRESHOLD = configObject.execution_parameters["limit_price_check_threshold"] # 0.0002 # 2bps. For aggressive quoting, I am converting to IOC orders, so this variable is not needed. Not being used at the moment
MAX_LTP_TIME_DIFF = configObject.execution_parameters["max_ltp_time_diff"] # 60 # in seconds
MARKET_OPEN_DIFF = configObject.execution_parameters["market_open_diff"] # 14*60 # in seconds
ORDER_DICT_UPDATE_INTERVAL = configObject.execution_parameters["order_dict_update_interval"] # 15 # in seconds
SEC_SLEEP_15_MINS = configObject.execution_parameters["sec_sleep_15_mins"] # 1 # 1 SECOND sleep every 15 minutes as to check for instrument is trading and avoid order rejections. 
X_BPS_AWAY_MARKET = configObject.execution_parameters["x_bps_away_market"] # 0.0005 # 5 bps away from market price. Used in aggressive quoting.
ORDERS_DICT_COPY_INTERVAL = configObject.execution_parameters["orders_dict_copy_interval"] # 15 # in seconds
PAIR_AGGRESSIVE_MARKET_ORDER_INTERVAL = configObject.execution_parameters["pair_aggressive_market_order_interval"] # 10 # in seconds
PAIR_AGGRESSIVE_MARKET_ORDER_COUNT = configObject.execution_parameters["pair_aggressive_market_order_count"] # 3 # Number of aggressive market orders to be sent. Post this, the order will be stale
MIN_GAP_ORDER_CHECK = configObject.execution_parameters["min_gap_order_check"] # 0.1 # Minimum gap between checking the same order in for loop
ORDER_OBJ_TRY_EXCEPT_SLEEP_TIME = configObject.execution_parameters["order_obj_try_except_sleep_time"] # 5 # In seconds. Used when order is in try except block.
ORDER_OBJ_TRY_EXCEPT_MAX_COUNT = configObject.execution_parameters["order_obj_try_except_max_count"] # 3 # Maximum number of times the order can be in try except block. After this, the order will be put in stale mode.
REDIS_CHECK_INTERVAL = configObject.execution_parameters["redis_check_interval"] # 5 # in seconds. Used to check for order status in redis. # 0.0002 # 2bps
SLEEP_NO_TRADE = 0.005 # 5ms
COMPLETED_DICT_MAX_LEN = 5000

##
_SYMBOL_INFO_NAMED_TUP = namedtuple("SymbolInfo", ["symbol", "status", "status_ts", "ltp", "bid0", "ask0", "last_ltp_time"])

# # debug_snap.py
# import tracemalloc, atexit, tempfile, time, pathlib

# tracemalloc.start(25)           # begin tracing immediately (25 frames deep)

# def dump_on_exit():
#     ts   = int(time.time())
#     path = pathlib.Path(f"snap_{ts}.tracemalloc")
#     tracemalloc.take_snapshot().dump(path)     # ← writes the file
#     print(f"[tracemalloc] snapshot written → {path}")

# atexit.register(dump_on_exit)   # fires on normal exit or Ctrl-C


assert os.getenv("PYTHON_GIL") == "0", "PYTHON_GIL is not 0"

class FixedLengthDict(OrderedDict):
    def __init__(self, capacity, *args, **kwargs):
        self.capacity = capacity
        super().__init__(*args, **kwargs)

    def __setitem__(self, key, value):
        if key not in self and len(self) >= self.capacity:
            # Remove the first (oldest) key-value pair
            self.popitem(last=False)
        OrderedDict.__setitem__(self, key, value)



class UpdateMainQueueType(Enum):
    OrderInfo = 1
    ModifyOrderStatus = 2
    SymbolInfo = 3

class ThreadToMainQueueType(Enum):
    SA_THREAD_OPEN_ORDERS_ALL = 1
    PAIR_THREAD_OPEN_ORDERS_ALL = 2
    COMPLETED_ORDERS_ALL = 3

    SA_THREAD_OPEN_ORDERS_INCREMENT = 4
    PAIR_THREAD_OPEN_ORDERS_INCREMENT = 5
    COMPLETED_ORDERS_INCREMENT = 6



class ThreadOrderState(Enum):
    ORDER_INIT = 1
    ORDER_SENT = 2
    ORDER_MODIFIED_SENT = 3
    ORDER_MODIFIED_SUCCESS = 4
    ORDER_CANCEL_MARKET_SENT = 5 # cancelling the order to send a market order
    ORDER_CANCEL_CLOSE_SENT = 6 # closing/stopping the order
    ORDER_MARKET_SENT = 7 # No
    ORDER_CANCEL_FAILED = 8
    ORDER_COMPLETED = 9
    ORDER_PLACED = 10
    ORDER_REJECTED = 11
    ORDER_STALE = 12
    ORDER_TIMEOUT_MODIFY = 13
    ORDER_CANCEL_CLOSE = 14

    ## FOR PAIRS
    ORDER_AGGRESSIVE_QUOTE = 15
    ORDER_TP_CHECK = 21
    ORDER_SL_CHECK = 22

    """
    STATES IN SA:
        1.  ORDER_INIT
        2.  ORDER_SENT
        3.  ORDER_PLACED
        4.  ORDER_REJECTED
        5.  ORDER_COMPLETED
        6.  ORDER_CANCEL_MARKET_SENT
        7.  ORDER_MODIFIED_SENT
        8.  ORDER_MODIFIED_SUCCESS
        9.  ORDER_MARKET_SENT
        10. ORDER_CANCEL_CLOSE_SENT
        11. ORDER_CANCEL_CLOSE**
        12. ORDER_STALE
        13. ORDER_TIMEOUT_MODIFY
    
    STATES IN PAIRS:
    ## LEG STATE
        ORDER_INIT
        ORDER_COMPLETED
        ORDER_PLACED
        ORDER_STALE
        ORDER_MODIFIED_SENT

    ## OBJECT STATE
        ORDER_INIT
        ORDER_COMPLETED
        ORDER_AGGRESSIVE_QUOTE
        ORDER_STALE
        ORDER_MODIFIED_SENT
        ORDER_PLACED
        ORDER_SENT
        ORDER_SL_CHECK
        ORDER_TP_CHECK

    """


class PAIR_THREAD_ORDERS:
    def __init__(self, client_order_id, order_params_obj, atr_, min_bps, max_bps, reg_coeff, const, decay_terminal_value, current_state: ThreadOrderState):
        self.client_order_id = client_order_id
        self.order_params_obj = order_params_obj
        self.atr = atr_
        self.min_bps = min_bps
        self.max_bps = max_bps
        self.reg_coeff = reg_coeff
        self.const = const
        self.decay_terminal_value = decay_terminal_value
        self.child_trading_model = order_params_obj.child_trading_model

        """
        self.signal_ratio:
            1. This will be signal_price in case of current_state = ORDER_INIT
            2. This will be the pft_take price in case of current_state = ORDER_TP_CHECK
            3. This will be the stop_loss price in case of current_state = ORDER_SL_CHECK
        """
        self.signal_ratio = copy.deepcopy(order_params_obj.signal_price) # used in max_mvnt check.
        self.init_limit_ratio = copy.deepcopy(order_params_obj.signal_price) # Initial limit price. Used in checking for floor order price.
        self.limit_ratio = copy.deepcopy(order_params_obj.signal_price) # Current limit price. Used in sending limit orders
        self.current_quote_ratio = None # ratio being used for quoting purpose.
        self.sent_qty1 = copy.deepcopy(order_params_obj.qty1)
        self.sent_qty2 = copy.deepcopy(order_params_obj.qty2)
        self.symbol1 = order_params_obj.symbol1
        self.symbol2 = order_params_obj.symbol2
        self.child_trading_model = order_params_obj.child_trading_model

        self.filled_qty1 = 0
        self.filled_qty2 = 0
        self.avg_price1 = 0
        self.avg_price2 = 0
        self.retry_count = 0
        self.side1 = order_params_obj.side1
        self.side2 = SideEnum.BUY if order_params_obj.side1 == SideEnum.SELL else SideEnum.SELL

        self.sent_order_id_leg1 = None
        self.sent_order_id_leg2 = None

        self.leg1_sent_limit_price = None
        self.leg2_sent_limit_price = None

        self.curr_state = current_state # This overrides the leg1 and leg2 states.
        self.curr_state_leg1 = current_state # This is the state of leg1 order.
        self.curr_state_leg2 = current_state # This is the state of leg2 order.

        ##
        self.current_log_case = None # This will be used to log messages
        self.current_log_sub_case = None # This will be used to log messages
        
        self.order_info_dict = OrderedDict()
        self.order_respone_msg = None
        self._init_all_timers()
        self.calcaulate_init_bps_away()
        self._init_pair_order_response_msg()

        self.try_except_cnt = 0 # check how many times the order is in try except block. If > x, then put the order in stale mode.
        self.try_except_hit = False # used to check if the order is in try except block

    def _init_states(self, state: ThreadOrderState):
        self.curr_state = state
        self.curr_state_leg1 = state
        self.curr_state_leg2 = state

    def _init_all_timers(self):
        self.init_time = time.time()
        self.chunk_time = time.time()
        self.last_touch_time = time.time() # last time the order was touched for update
        self.modify_sent_time = time.time()
        self.timeout_start_time = time.time() # time when the initial timeout was started. Used when quoting aggressively.
        self.aggressive_market_time = time.time() # time when the aggressive market order was sent. Used when quoting aggressively.
        self.redis_time = time.time() # This will be used query orders from redis
        self.aggressive_market_order_count = 0 # number of aggressive market orders sent.
        self.loop_hit_time = time.time() - 1 # time when the loop was hit. Avoid checking it too many times


    def loop_hit_checks(self, leg1_order_info, leg2_order_info, symbol1_status, symbol2_status, loop_st_time, fix_status):

        if not fix_status:
            msg_ = "FIX NOT LOGIN"; self._log_message(main_case=0, sub_case=0, msg=msg_)
            return False

        if abs(loop_st_time - self.loop_hit_time) < MIN_GAP_ORDER_CHECK:
            return False
        
        if (not symbol1_status) or (not symbol2_status):
            msg_ = f"Symbol Status is not available. Symbol1: {self.symbol1}: {symbol1_status}. Symbol2: {self.symbol2}: {symbol2_status}"
            self._log_message(main_case=0, sub_case=2, msg=msg_)
            return False

        if leg1_order_info:
            self.order_info_dict[leg1_order_info.order_id] = leg1_order_info
        
        if leg2_order_info:
            self.order_info_dict[leg2_order_info.order_id] = leg2_order_info

        if leg1_order_info or leg2_order_info:
            self._build_order_info()
        
        ##
        if self.try_except_hit:
            if (loop_st_time - self.loop_hit_time) < ORDER_OBJ_TRY_EXCEPT_SLEEP_TIME:
                msg_ = f"Order is in try except block. Loop Hit Time: {self.loop_hit_time}. Current Time: {loop_st_time}"; self._log_message(main_case=0, sub_case=3, msg=msg_)
                return False
            else:
                msg_ = f"Updating `try_except` = False. Loop Hit Time: {self.loop_hit_time}. Current Time: {loop_st_time}"; self._log_message(main_case=0, sub_case=4, msg=msg_)
                self.try_except_hit = False
        
        self.loop_hit_time = loop_st_time
        return True
    
    def ts_update_init_placed(self):
        """
        This function is used to set the order state to ORDER_PLACED.
        """
        self.init_time = time.time()
        self.chunk_time = time.time()
        self.last_touch_time = time.time()
        self.modify_sent_time = time.time()
    
    def ts_retry_place(self):
        self.last_touch_time = time.time()
    
    def ts_redis_time(self):
        # Never Add `last_touch_time` here as it will be used to check for stale orders.
        self.redis_time = time.time()

    def ts_init_aggressive_quote(self):
        self.timeout_start_time = time.time()
        self.last_touch_time = time.time() - 10 # 10 seconds before the current time. To hit aggressive quote
    
    def ts_chunk_update(self):
        """
        This function is used to when chunk modify order.
        """
        self.chunk_time = time.time()
        self.last_touch_time = time.time()
        self.modify_sent_time = time.time()

    def calculate_decay_factor(self):
        """
        Calculate decay constant k such that exp(-k*t) = x.
        """
        self.decay_factor = -np.log(self.decay_terminal_value) / self.order_params_obj.max_timeout
        msg_ = "Decay Factor: {}".format(self.decay_factor)
        configObject.masterlog.get_logger(f"fix_{self.order_params_obj.child_trading_model}", "info")(msg_)

    def calcaulate_init_bps_away(self):
        self.calculate_decay_factor()
        self._init_bps_away = self.atr * self.reg_coeff + self.const
        self.init_bps_away = max(self.min_bps, min(self.max_bps, self._init_bps_away))

        msg_ = f"BASE INIT BPS AWAY: {self._init_bps_away}. INIT BPS AWAY: {self.init_bps_away}"
        msg_ += f"ATR: {self.atr}. Reg Coeff: {self.reg_coeff}. Const: {self.const}. Min BPS: {self.min_bps}. Max BPS: {self.max_bps}"
        configObject.masterlog.get_logger(f"fix_{self.order_params_obj.child_trading_model}", "info")(msg_)

    def _log_message(self, main_case, sub_case, msg):
        if self.current_log_case != main_case or self.current_log_sub_case != sub_case:
            self.current_log_case = main_case
            self.current_log_sub_case = sub_case

            msg_dump = f"CASE: {main_case} | SUBCASE: {sub_case} | MSG: {msg} | ORDER_ID: {self.client_order_id}"
            configObject.masterlog.get_logger(f"fix_{self.order_params_obj.child_trading_model}", "info")(msg_dump)

    def _build_order_info(self):
        order_info = None
        exec_ls1 = [] # for symbol1
        exec_ls2 = [] # for symbol2
        for k, order_info in self.order_info_dict.items():
            order_info : OrderInfo
            symbol_ = order_info.raw_data["SYMBOL"]
            exec_qty = order_info.executed_qty
            avg_price = order_info.avg_price

            if symbol_ == self.symbol1:
                exec_ls1.append((exec_qty, avg_price))
            
            elif symbol_ == self.symbol2:
                exec_ls2.append((exec_qty, avg_price))

            elif symbol_[:2] == self.symbol1[:2]: # We can't use [:-2] as `symbol_` can be underlying (when loading order data from redis) (ES/NQ/SI) therefore, using [:2]
                exec_ls1.append((exec_qty, avg_price))
            
            elif symbol_[:2] == self.symbol2[:2]:
                exec_ls2.append((exec_qty, avg_price))

            else:
                msg_ = "INVALID SYMBOL: {}".format(symbol_)
                configObject.masterlog.get_logger(f"fix_{self.order_params_obj.child_trading_model}", "critical")(msg_)
        
        ##
        ## CALCULATE AVG PRICE
        total_qty1 = 0
        total_price1 = 0
        for qty, price in exec_ls1:
            total_qty1 += qty
            total_price1 += qty*price
        
        if total_qty1 == 0:
            avg_price1 = 0
        else:
            avg_price1 = total_price1/total_qty1

        ##
        self.avg_price1 = avg_price1
        self.filled_qty1 = total_qty1

        ##
        total_qty2 = 0
        total_price2 = 0
        for qty, price in exec_ls2:
            total_qty2 += qty
            total_price2 += qty*price
        
        if total_qty2 == 0:
            avg_price2 = 0
        else:
            avg_price2 = total_price2/total_qty2
        
        self.avg_price2 = avg_price2
        self.filled_qty2 = total_qty2
        
        ##
        if self.curr_state == ThreadOrderState.ORDER_COMPLETED:
            trd_obj_state = TradeObjectStatus.CLOSED
            raw_order_state = OrderStatusState.CLOSED
        
        elif self.curr_state == ThreadOrderState.ORDER_CANCEL_CLOSE:
            trd_obj_state = TradeObjectStatus.CANCELLED
            raw_order_state = OrderStatusState.CANCELLED
        
        elif self.curr_state == ThreadOrderState.ORDER_STALE:
            trd_obj_state = TradeObjectStatus.ERROR
            raw_order_state = OrderStatusState.ERROR
        
        else:
            trd_obj_state = TradeObjectStatus.OPEN
            raw_order_state = OrderStatusState.OPEN
        
        ##
        if not order_info:
            update_time = dt.datetime.utcnow()
            exec_type = OrderExecType.NEW
            raw_data = {}
        
        else:
            update_time = order_info.updated_time
            raw_data = order_info.raw_data
            exec_type = order_info.exec_type

        self.order_info = OrderInfoMleg(order_id=self.client_order_id,
                                    trd_obj_status=trd_obj_state,
                                    raw_order_status=raw_order_state,
                                    exec_type=exec_type,
                                    updated_time=update_time,
                                    sent_qty1=self.sent_qty1,
                                    sent_qty2=self.sent_qty2,
                                    executed_qty1=total_qty1,
                                    executed_qty2=total_qty2,
                                    avg_price1=avg_price1,
                                    avg_price2=avg_price2,
                                    remaining_qty1=self.sent_qty1-total_qty1,
                                    remaining_qty2=self.sent_qty2-total_qty2,
                                    side1=self.side1,
                                    raw_data=raw_data)

        self.get_order_response_msg = GetOrderDetailsResponseMsg(status=ResponseStatus.SUCCESS,
                                                                order_info=self.order_info,
                                                                order_id=self.client_order_id)    


    def _init_pair_order_response_msg(self):
        updated_time = dt.datetime.utcnow()
        self.order_info = OrderInfoMleg(order_id=self.client_order_id,
                                    trd_obj_status=TradeObjectStatus.OPEN,
                                    raw_order_status=OrderStatusState.OPEN,
                                    exec_type=OrderExecType.NEW,
                                    updated_time=updated_time,
                                    sent_qty1=self.sent_qty1,
                                    sent_qty2=self.sent_qty2,
                                    executed_qty1=0,
                                    executed_qty2=0,
                                    avg_price1=0,
                                    avg_price2=0,
                                    remaining_qty1=self.sent_qty1,
                                    remaining_qty2=self.sent_qty2,
                                    side1=self.side1,
                                    raw_data={})

        ##
        self.get_order_response_msg = GetOrderDetailsResponseMsg(status=ResponseStatus.SUCCESS, 
                                                                order_info=self.order_info, order_id=self.client_order_id)

    def _update_order_info(self, order_info:OrderInfo):
        self.order_info_dict[order_info.order_id] = order_info
        self._build_order_info()
    
    def __repr__(self):
        msg_ = f"PAIR_THREAD_ORDERS: Symbol1: {self.symbol1} Symbol2: {self.symbol2} SignalRatio: {self.signal_ratio} Side: {self.side1} L1 Sent Order ID: {self.sent_order_id_leg1} L2 Sent Order ID: {self.sent_order_id_leg2} "
        msg_ += f"Client Order ID: {self.client_order_id}. State: {self.curr_state}. Avg Price L1: {self.avg_price1}. Avg Price L2: {self.avg_price2}. "
        msg_ += f"Filled Qty L1: {self.filled_qty1}. Filled Qty L2: {self.filled_qty2}. Sent Qty L1: {self.sent_qty1}. Sent Qty L2: {self.sent_qty2}. Retry Count: {self.retry_count}"
        return msg_

class SA_THREAD_ORDERS:
    def __init__(self, client_order_id, order_params_obj, atr_, min_bps, max_bps, reg_coeff, const, decay_terminal_value):
        self.client_order_id = client_order_id
        self.order_params_obj = order_params_obj
        self.sent_order_id = client_order_id
        self.atr = atr_
        self.min_bps = min_bps
        self.max_bps = max_bps
        self.reg_coeff = reg_coeff
        self.const = const
        self.decay_terminal_value = decay_terminal_value
        self.symbol = order_params_obj.symbol
        self.child_trading_model = order_params_obj.child_trading_model

        self.signal_price = copy.deepcopy(order_params_obj.signal_price) # used in max_mvnt check
        self.sent_qty = copy.deepcopy(order_params_obj.qty)
        self.init_limit_price = None # Initial limit price. Used in checking for floor order price.
        self.limit_price = None # Current limit price. Used in sending limit orders
        self.filled_qty = 0
        self.avg_price = 0
        self.retry_count = 0
        self.try_except_cnt = 0 # check how many times the order is in try except block. If > x, then put the order in stale mode. 
        self.try_except_hit = False # used to check if the order is in try except block
        
        self.cancel_time = None
        self.curr_state = ThreadOrderState.ORDER_INIT
        self.order_info_dict = OrderedDict()
        self.order_respone_msg = None

        ##
        self.current_log_case = None # This will be used to log messages
        self.current_log_sub_case = None # This will be used to log messages
        
        self.init_time = time.time()
        self.chunk_time = time.time()
        self.last_touch_time = time.time() # last time the order was touched for update
        self.redis_time = time.time() # This will be used query orders from redis
        self.modify_sent_time = None
        self.timeout_start_time = None # time when the initial timeout was started. Used when quoting aggressively.
        self.loop_hit_time = time.time() - 1 # time when the loop was hit. Avoid checking it too many times
        self.calcaulate_init_bps_away()
        self._init_order_response_msg()

    def ts_update_init_placed(self):
        """
        This function is used to set the order state to ORDER_PLACED.
        """
        self.chunk_time = time.time()
        self.last_touch_time = time.time()
    
    def ts_init_max_timeout(self):
        self.timeout_start_time = time.time()
        self.modify_sent_time = time.time()

    def ts_modify_sent(self):
        """
        This function is used to when chunk modify order.
        """
        self.chunk_time = time.time()
        self.last_touch_time = time.time()
        self.modify_sent_time = time.time()
    
    def ts_limit_order(self):
        """
        This function is used to when limit order is sent.
        """
        self.chunk_time = time.time()
        self.last_touch_time = time.time()


    def calculate_decay_factor(self):
        """
        Calculate decay constant k such that exp(-k*t) = x.
        """
        self.decay_factor = -np.log(self.decay_terminal_value) / self.order_params_obj.max_timeout
        msg_ = "Decay Factor: {}".format(self.decay_factor)
        configObject.masterlog.get_logger(f"fix_{self.order_params_obj.child_trading_model}", "info")(msg_)

    def calcaulate_init_bps_away(self):
        self.calculate_decay_factor()
        self._init_bps_away = self.atr * self.reg_coeff + self.const
        self.init_bps_away = max(self.min_bps, min(self.max_bps, self._init_bps_away))

        msg_ = f"BASE INIT BPS AWAY: {self._init_bps_away}. INIT BPS AWAY: {self.init_bps_away}"
        msg_ += f"ATR: {self.atr}. Reg Coeff: {self.reg_coeff}. Const: {self.const}. Min BPS: {self.min_bps}. Max BPS: {self.max_bps}"
        configObject.masterlog.get_logger(f"fix_{self.order_params_obj.child_trading_model}", "info")(msg_)
    
    def _log_message(self, main_case, sub_case, msg):
        if self.current_log_case != main_case or self.current_log_sub_case != sub_case:
            self.current_log_case = main_case
            self.current_log_sub_case = sub_case

            ##
            msg_dump = f"CASE: {main_case} | SUBCASE: {sub_case} | MSG: {msg} | ORDER_ID: {self.client_order_id}"
            configObject.masterlog.get_logger(f"fix_{self.order_params_obj.child_trading_model}", "info")(msg_dump)

    def loop_hit_checks(self, order_info, symbol_status, loop_st_time, fix_status):

        if not fix_status:
            msg_ = "FIX NOT LOGIN"; self._log_message(main_case=0, sub_case=0, msg=msg_)
            return False

        if not symbol_status:
            msg_ = f"Symbol Status is not available. Symbol: {self.order_params_obj.symbol}: {symbol_status}"
            self._log_message(main_case=0, sub_case=1, msg=msg_)
            return False

        if order_info:
            self._update_order_info(order_info)
        
        ##
        if abs(loop_st_time - self.loop_hit_time) < MIN_GAP_ORDER_CHECK:
            return False

        if self.try_except_hit:
            if (loop_st_time - self.loop_hit_time) < ORDER_OBJ_TRY_EXCEPT_SLEEP_TIME:
                msg_ = f"Order is in try except block. Loop Hit Time: {self.loop_hit_time}. Current Time: {loop_st_time}"; self._log_message(main_case=0, sub_case=3, msg=msg_)
                return False
            else:
                msg_ = f"Updating `try_except` = False. Loop Hit Time: {self.loop_hit_time}. Current Time: {loop_st_time}"; self._log_message(main_case=0, sub_case=4, msg=msg_)
                self.try_except_hit = False

        self.loop_hit_time = loop_st_time
        return True


    def _build_order_info(self):
        exec_ls = []
        order_info = None
        for k, order_info in self.order_info_dict.items():
            order_info : OrderInfo
            exec_qty = order_info.executed_qty
            avg_price = order_info.avg_price
            exec_ls.append((exec_qty, avg_price))
        
        ## CALCULATE AVG PRICE
        total_qty = 0
        total_price = 0
        for qty, price in exec_ls:
            total_qty += qty
            total_price += qty*price
        
        if total_qty == 0:
            avg_price = 0
        else:
            avg_price = total_price/total_qty
        
        ##
        if total_qty != self.filled_qty:
            msg_ = "Avg Price: {}. Filled Qty: {}".format(avg_price, total_qty)
            configObject.masterlog.get_logger(f"fix_{self.order_params_obj.child_trading_model}", "info")(msg_)

        self.avg_price = avg_price
        self.filled_qty = total_qty

        trd_obj_state: TradeObjectStatus
        raw_order_state: OrderStatusState

        if total_qty == self.sent_qty:
            trd_obj_state = TradeObjectStatus.CLOSED
            raw_order_state = OrderStatusState.CLOSED
        
        elif self.curr_state == ThreadOrderState.ORDER_STALE:
            trd_obj_state = TradeObjectStatus.ERROR
            raw_order_state = OrderStatusState.ERROR

        elif self.curr_state == ThreadOrderState.ORDER_CANCEL_CLOSE:
            trd_obj_state = TradeObjectStatus.CANCELLED
            raw_order_state = OrderStatusState.CANCELLED
        
        else:
            if order_info:
                trd_obj_state = order_info.trd_obj_status
                raw_order_state = order_info.raw_order_status
            else:
                trd_obj_state = TradeObjectStatus.OPEN
                raw_order_state = OrderStatusState.OPEN
        
        ##
        if order_info:
            update_time = order_info.updated_time
            raw_data = order_info.raw_data
            exec_type = order_info.exec_type
        
        else:
            update_time = dt.datetime.utcnow()
            exec_type = OrderExecType.NEW
            raw_data = {}

        self.order_info = OrderInfo(order_id=self.client_order_id,
                                    trd_obj_status=trd_obj_state,
                                    raw_order_status=raw_order_state,
                                    exec_type=exec_type,
                                    updated_time=update_time,
                                    sent_qty=self.sent_qty,
                                    executed_qty=total_qty,
                                    avg_price=avg_price,
                                    remaining_qty=self.sent_qty-total_qty,
                                    side=self.order_params_obj.side,
                                    raw_data=raw_data)

        self.get_order_response_msg = GetOrderDetailsResponseMsg(status=ResponseStatus.SUCCESS, 
                                                                 order_info=self.order_info, order_id=self.client_order_id)
        

        #### 
    
    def _init_order_response_msg(self):
        updated_time = dt.datetime.utcnow()
        self.order_info = OrderInfo(order_id=self.client_order_id,
                                    trd_obj_status=TradeObjectStatus.OPEN,
                                    raw_order_status=OrderStatusState.OPEN,
                                    exec_type=OrderExecType.NEW,
                                    updated_time=updated_time,
                                    sent_qty=self.sent_qty,
                                    executed_qty=0,
                                    avg_price=0,
                                    remaining_qty=self.sent_qty,
                                    side=self.order_params_obj.side,
                                    raw_data={})

        ##
        self.get_order_response_msg = GetOrderDetailsResponseMsg(status=ResponseStatus.SUCCESS,
                                                                order_info=self.order_info, order_id=self.client_order_id)

    def _update_order_info(self, order_info:OrderInfo):
        self.order_info_dict[order_info.order_id] = order_info
        self._build_order_info()

    def __repr__(self):
        return f"SA_THREAD_ORDERS: Symbol: {self.order_params_obj.symbol} Sent Order ID: {self.sent_order_id}. Client Order ID: {self.client_order_id}. State: {self.curr_state}. Avg Price: {self.avg_price}. Filled Qty: {self.filled_qty}. Sent Qty: {self.sent_qty}. Retry Count: {self.retry_count}"


class TradingApplication(BaseFixApplication):
    def __init__(self, load_staged_orders):
        super().__init__()

        ##
        self.load_staged_orders = load_staged_orders

        self.ORDERS_DICT = {}  
        self.SYMBOL_INFO_DICT = {}

        self._THREAD_PAIR_THREAD_ORDERS_DICT = {} # Delete filled orders
        self._THREAD_SA_THREAD_ORDERS_DICT = {} # Delete filled orders
        self._THREAD_COMPLETED_ORDERS_DICT = {} # Move to completed orders

        self._MAIN_PAIR_THREAD_ORDERS_DICT = {} # Delete filled orders
        self._MAIN_SA_THREAD_ORDERS_DICT = {}
        self._MAIN_COMPLETED_ORDERS_DICT = {}

        self.MODIFIED_ORDER_ID_DICT = self.load_open_orders_mapping() # Map new_order_id: original_order_id
        self.PLACE_ORDER_QUEUE = Queue()  # Used for placing orders for SA and PAIRS
        self.CANCEL_ORDER_QUEUE = Queue() # Used for cancel orders
        self.MODIFY_ORDER_QUEUE = Queue() # Will be used for pairs to update TP/SL orders
        self.UPDATE_SHM_QUEUE = Queue() # Used for updating the SHM data
        self.THREAD_TO_MAIN_ORDER_QUEUE = Queue(maxsize=configObject.execution_parameters["max_qsize"]) # Used to communicating thread orders status to main thread. Helps in avoiding deadlocks.
        self.MAIN_THREAD_MESSAGE_QUEUE = Queue() # Used for communicating order update messages from FIX to execution thread
        self.KEEP_THREAD_RUNNING = True
        self.START_TRADING = False

        ##
        self.LockOrderUpdate = threading.Lock()
        self.LockFixStatus = threading.Lock()
        
        self.is_connected = False
        self.MODIFIED_ORDER_STATUS = {}
        self.get_symbol_info()
        self.get_child_id_params()
        self.get_atr_regression_parameters()
        self.redis_tx_log = "redis_or"

        ##
        self.dbn_ba_shm_reader = DbnShmDataHandler(name=configObject.shm_l2_trade_parameters["name"], num_instruments=configObject.shm_l2_trade_parameters["num_instruments"], 
                        num_levels=configObject.shm_l2_trade_parameters["num_levels"], create=False, force_create=False, 
                        config_object=configObject, logger_name=f"shm_ba_data_reader_fix", track=0)

        ##
        self.dbn_inst_status_shm_reader = DbnInstStatusHandler(name=configObject.shm_inst_status_parameters["name"], num_instruments=configObject.shm_inst_status_parameters["num_instruments"],
                                                                create=False, force_create=False, config_object=configObject, logger_name=f"shm_inst_status_reader_fix", track=0)

        self.dbn_inst_atr_shm_reader = InstAtrSnapshotHandler(name=configObject.shm_inst_atr_parameters["name"], num_instruments=configObject.shm_inst_atr_parameters["num_instruments"],
                                                                create=False, force_create=False, config_object=configObject, logger_name=f"shm_inst_atr_reader_fix", track=0, price_exponent=configObject.shm_inst_atr_price_exponent)
        ##
        self.t1_exec = threading.Thread(target=self.threading_execution)
        self.t1_exec.daemon = True
        self.t1_exec.start()

    def __get_shm_ba(self, symbol, retries=1, delay=0.001):
        for _ in range(retries):
            ba = self.dbn_ba_shm_reader.get_bid_ask_snapshot(symbol)
            bid = ba.bids[0][0] * (10**configObject.shm_l2_trade_price_exponent)
            ask = ba.asks[0][0] * (10**configObject.shm_l2_trade_price_exponent)
            if bid != 0 or ask != 0:
                return bid, ask
            time.sleep(delay)

        return bid, ask

    def _get_symbol_info(self, symbol_set, prev_symbol_info_dict):
        
        _symbol_info_dict = {}
        dt_now_tz = dt.datetime.now().astimezone()
        for symbol in symbol_set:
            status_tup = self.dbn_inst_status_shm_reader.get_instrument_status(symbol)
            status_ts = dt.datetime.fromtimestamp(status_tup[1]/1e9)
            status_dbn = status_tup[0]

            ltp_info = self.dbn_ba_shm_reader.get_ltp_snapshot(symbol)
            price = ltp_info.ltp_price*(10**configObject.shm_l2_trade_price_exponent)
            ltp_ts = ltp_info.row_timestamp
            bid_price_0, ask_price_0 = self.__get_shm_ba(symbol)

            ## Underlying
            underlying = self.SYMBOL_INFO_DICT[symbol]["underlying"]
            status2 = is_market_open(underlying, dt_now_tz)

            status = int(status_dbn and status2)

            if bid_price_0 != 0 and ask_price_0 != 0:
                pass

            elif bid_price_0 == 0 and ask_price_0 != 0:
                bid_price_0 = ask_price_0 - self.SYMBOL_INFO_DICT[symbol]["tick_size"]
            
            elif bid_price_0 != 0 and ask_price_0 == 0:
                ask_price_0 = bid_price_0 + self.SYMBOL_INFO_DICT[symbol]["tick_size"]
            
            elif bid_price_0 == 0 and ask_price_0 == 0 and price == 0:
                bid_price_0, ask_price_0 = self.__get_shm_ba(symbol, retries=5, delay=0.002)
                msg_ = "Bid Price and Ask Price are both 0. Symbol: {}".format(symbol)
                configObject.masterlog.get_logger("fix", "critical")(msg_)

                if bid_price_0 == 0 or ask_price_0 == 0:
                    if symbol in prev_symbol_info_dict:
                        prev_info = prev_symbol_info_dict[symbol]
                        _symbol_info_dict[symbol] = prev_info

                        msg_ = f"SHM DATA ERROR. Symbol: {symbol} - Price: {price}. Bid Price: {bid_price_0}. Ask Price: {ask_price_0}. Previous LTP: {prev_info.ltp}. Previous Bid Price: {prev_info.bid0}. Previous Ask Price: {prev_info.ask0}"
                        configObject.masterlog.get_logger("fix", "critical")(msg_)
            
            elif bid_price_0 == 0 and ask_price_0 == 0 and price != 0:
                bid_price_0 = price - self.SYMBOL_INFO_DICT[symbol]["tick_size"]
                ask_price_0 = price + self.SYMBOL_INFO_DICT[symbol]["tick_size"]
            
            else:
                msg_ = f"Unexpected case. Symbol: {symbol} - Price: {price}. Bid Price: {bid_price_0}. Ask Price: {ask_price_0}"
                configObject.masterlog.get_logger("fix", "critical")(msg_)

            if price == 0:
                price = random.choice([bid_price_0, ask_price_0])
            
            ##
            tup_ = _SYMBOL_INFO_NAMED_TUP(symbol=symbol, status=status, status_ts=status_ts, ltp=price, bid0=bid_price_0, ask0=ask_price_0, last_ltp_time=ltp_ts)
            _symbol_info_dict[symbol] = tup_
        
        return _symbol_info_dict

    def get_atr_regression_parameters(self):
        try:
            get_s3_config.cache_clear()
            conf_ = get_s3_config("tradefi_symbol_info")[0]
            symbol_info_conf = hjson.loads(conf_)

            ##
            self.ATR_REGRESSION_PARAMETERS = symbol_info_conf["atr_regression_parameters"]
            self.DECAY_TERMINAL_VALUE = symbol_info_conf["decay_terminal_value"]
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error getting ATR Regression Parameters"
            msg_ += "\n {}".format(tb)
            configObject.masterlog.get_logger("fix", "critical")(msg_)

    def _update_shm_sym_indx(self):
        msg_ = "Updating SHM Symbol Index"
        configObject.masterlog.get_logger("fix", "info")(msg_)
        try:
            self.dbn_ba_shm_reader.initialize_sym_indx_local_cache()
            self.dbn_inst_status_shm_reader.initialize_sym_indx_local_cache()
            self.dbn_inst_atr_shm_reader.initialize_sym_indx_local_cache()

            ##
            self.get_atr_regression_parameters()
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error updating SHM Symbol Index"
            msg_ += "\n {}".format(tb)
            configObject.masterlog.get_logger("fix", "critical")(msg_)

    def threading_execution(self):
        all_symbols_set = set()
        custom_exec_1_sa = CUSTOM_EXECUTION_1_SA(self)
        custom_exec_2_pairs = CUSTOM_EXECUTION_2_PAIRS(self)
        max_loop_time = -99
        order_dict_update_time = time.time()
        copy_dict_time = time.time()
        ORDER_UPDATE_DICT = {}
        MODIFY_ORDER_STATUS = {}
        _SYMBOL_DETAILS = copy.deepcopy(self.SYMBOL_INFO_DICT)
        _symbol_info_dict = {}

        ## Load pair staged orders if any
        if self.load_staged_orders:
            self._load_pair_open_orders()

        while not self.START_TRADING:
            msg_ = "Waiting for trading to start"
            configObject.masterlog.get_logger("fix_thread", "info")(msg_)
            time.sleep(5)

        with self.LockOrderUpdate:
            ## Never use `ORDER_UPDATE_DICT = copy.deepcopy(self.ORDERS_DICT)` as there might be some changes made to the dict in the thread.
            ORDER_UPDATE_DICT.update(self.ORDERS_DICT)
            MODIFY_ORDER_STATUS.update(self.MODIFIED_ORDER_STATUS)

        while self.KEEP_THREAD_RUNNING:
            ##
            try:
                loop_time_init = time.time()
                current_second = loop_time_init % 60
                current_minute = int(loop_time_init // 60) % 60  # This yields the minute within the current hour.

                # If we're within the first second of a quarter-hour, sleep until we're past it. To avoid sending orders when market is closed
                if current_minute % 15 == 0 and current_second < 1:
                    time.sleep(SEC_SLEEP_15_MINS - current_second)

                ##
                if (time.time() - order_dict_update_time) > ORDER_DICT_UPDATE_INTERVAL:
                    order_dict_update_time = time.time()
                    with self.LockOrderUpdate:
                        _DUPLICATE_ORDERS_DICT = copy.deepcopy(self.ORDERS_DICT)
                        _DUPLICATE_MODIFIED_ORDER_STATUS = copy.deepcopy(self.MODIFIED_ORDER_STATUS)
                    
                    ##
                    ORDER_UPDATE_DICT.update(_DUPLICATE_ORDERS_DICT)
                    MODIFY_ORDER_STATUS.update(_DUPLICATE_MODIFIED_ORDER_STATUS)
                
                ##
                _tmp_symbol_atr_dict = {}
                while not self.PLACE_ORDER_QUEUE.empty():
                    client_order_id, order_params_obj = self.PLACE_ORDER_QUEUE.get()

                    if order_params_obj.order_type in [OrderType.CUSTOM_EXECUTION_1]:
                        msg_ = "Placing Order: {}".format(client_order_id)
                        configObject.masterlog.get_logger("fix_thread", "info")(msg_)

                        ##
                        symbol = order_params_obj.symbol
                        try:
                            underlying = _SYMBOL_DETAILS[order_params_obj.symbol]["underlying"]
                            if underlying not in _tmp_symbol_atr_dict:
                                atr_ = self.dbn_inst_atr_shm_reader.get_atr(symbol)[0]
                                _tmp_symbol_atr_dict[underlying] = atr_
                            else:
                                atr_ = _tmp_symbol_atr_dict[underlying]
                        except Exception as e:
                            msg_ = "Error getting ATR for Symbol: {}".format(symbol)
                            configObject.masterlog.get_logger("fix_thread", "error")(msg_)
                            atr_ = 0.0001

                        ##
                        if order_params_obj.max_timeout:
                            duration_key = str(order_params_obj.max_timeout)
                            try:
                                if underlying in self.ATR_REGRESSION_PARAMETERS and duration_key in self.ATR_REGRESSION_PARAMETERS[underlying]:
                                    params = self.ATR_REGRESSION_PARAMETERS[underlying][duration_key]
                                    min_bps = params.get("min_bps", 0.0001)
                                    max_bps = params.get("max_bps", 0.001)
                                    reg_coeff = params.get("m", 0.4)
                                    const = params.get("c", 0.0)
                                else:
                                    min_bps, max_bps = 0.0001, 0.001  # Default values
                                    reg_coeff, const = 0.4, 0.0
                                    msg_ = f"Missing regression parameters for {underlying}/{duration_key}, using defaults"
                                    configObject.masterlog.get_logger(f"fix_{order_params_obj.child_trading_model}", "error")(msg_)
                            except Exception as e:
                                min_bps, max_bps = 0.0001, 0.001  # Default values
                                reg_coeff, const = 0.4, 0.0
                                msg_ = f"Error getting regression parameters for {underlying}/{duration_key}: {str(e)}"
                                configObject.masterlog.get_logger(f"fix_{order_params_obj.child_trading_model}", "error")(msg_)
                        else:
                            min_bps, max_bps = 0.0001, 0.001  # 1, 10 bps
                            reg_coeff, const = 0.4, 0.0

                        ##
                        msg_ = f"SA {symbol} ATR: {atr_}. Reg Coeff: {reg_coeff}. Const: {const}. Min BPS: {min_bps}. Max BPS: {max_bps}"
                        configObject.masterlog.get_logger("fix_thread", "info")(msg_)

                        self._THREAD_SA_THREAD_ORDERS_DICT[client_order_id] = SA_THREAD_ORDERS(client_order_id, order_params_obj, atr_=atr_, min_bps=min_bps, max_bps=max_bps, 
                                                                                            reg_coeff=reg_coeff, const=const, decay_terminal_value=self.DECAY_TERMINAL_VALUE)
                        all_symbols_set.add(order_params_obj.symbol)
                        sa_thread_obj = copy.copy(self._THREAD_SA_THREAD_ORDERS_DICT[client_order_id])
                        # self.THREAD_TO_MAIN_ORDER_QUEUE.put((ThreadToMainQueueType.SA_THREAD_OPEN_ORDERS_INCREMENT, client_order_id, sa_thread_obj))
                        self._dump_data_queue(self.THREAD_TO_MAIN_ORDER_QUEUE, (ThreadToMainQueueType.SA_THREAD_OPEN_ORDERS_INCREMENT, client_order_id, sa_thread_obj))


                    elif order_params_obj.order_type in [OrderType.PAIRS_INIT_EXEC_1, OrderType.PAIRS_PFT_TAKE_1, OrderType.PAIRS_STOP_LOSS_1]:
                        msg_ = "Placing Pair Order: {}".format(client_order_id)
                        configObject.masterlog.get_logger("fix_thread", "info")(msg_)
                        
                        ##
                        underlying_1 = _SYMBOL_DETAILS[order_params_obj.symbol1]["underlying"]
                        underlying_2 = _SYMBOL_DETAILS[order_params_obj.symbol2]["underlying"]
                        pair_exp_key = f"{order_params_obj.symbol1}_{order_params_obj.symbol2}"
                        pair_underlying = f"{underlying_1}_{underlying_2}"
                        try:
                            atr_ = self.dbn_inst_atr_shm_reader.get_atr(pair_exp_key)[0]
                        except Exception as e:
                            msg_ = "Error getting ATR for Pair: {}".format(pair_exp_key)
                            configObject.masterlog.get_logger("fix_thread", "error")(msg_)
                            atr_ = 0.0001

                        ###
                        if order_params_obj.max_timeout:
                            duration_key = str(order_params_obj.max_timeout)
                            try:
                                if pair_underlying in self.ATR_REGRESSION_PARAMETERS and duration_key in self.ATR_REGRESSION_PARAMETERS[pair_underlying]:
                                    pair_params = self.ATR_REGRESSION_PARAMETERS[pair_underlying][duration_key]
                                    min_bps = pair_params.get("min_bps", 0.0001)
                                    max_bps = pair_params.get("max_bps", 0.001)
                                    reg_coeff = pair_params.get("m", 0.4)
                                    const = pair_params.get("c", 0.0)
                                else:
                                    min_bps, max_bps = 0.0001, 0.001  # Default values
                                    reg_coeff, const = 0.4, 0.0
                                    msg_ = f"Missing regression parameters for {pair_underlying}/{duration_key}, using defaults"
                                    configObject.masterlog.get_logger("fix_thread", "error")(msg_)
                            except Exception as e:
                                min_bps, max_bps = 0.0001, 0.001  # Default values
                                reg_coeff, const = 0.4, 0.0
                                msg_ = f"Error getting regression parameters for {pair_underlying}/{duration_key}: {str(e)}"
                                configObject.masterlog.get_logger("fix_thread", "error")(msg_)
                        else:
                            min_bps, max_bps = 0.0001, 0.001  # 1, 10 bps
                            reg_coeff, const = 0.4, 0.0

                        ###
                        msg_ = f"PAIR {pair_exp_key} ATR: {atr_}. Reg Coeff: {reg_coeff}. Const: {const}. Min BPS: {min_bps}. Max BPS: {max_bps}"
                        configObject.masterlog.get_logger("fix_thread", "info")(msg_)

                        if order_params_obj.order_type == OrderType.PAIRS_INIT_EXEC_1: # INIT ORDER
                            curr_thread_state = ThreadOrderState.ORDER_INIT
                        
                        elif order_params_obj.order_type == OrderType.PAIRS_PFT_TAKE_1: # PAIR TP ORDER
                            curr_thread_state = ThreadOrderState.ORDER_TP_CHECK
                        
                        elif order_params_obj.order_type == OrderType.PAIRS_STOP_LOSS_1: # PAIR SL ORDER
                            curr_thread_state = ThreadOrderState.ORDER_SL_CHECK

                        self._THREAD_PAIR_THREAD_ORDERS_DICT[client_order_id] = PAIR_THREAD_ORDERS(client_order_id, order_params_obj, atr_=atr_, min_bps=min_bps, max_bps=max_bps, 
                                                                                            reg_coeff=reg_coeff, const=const, decay_terminal_value=self.DECAY_TERMINAL_VALUE, 
                                                                                            current_state=curr_thread_state)
                        all_symbols_set.add(order_params_obj.symbol1)
                        all_symbols_set.add(order_params_obj.symbol2)
                        pair_thread_obj = copy.copy(self._THREAD_PAIR_THREAD_ORDERS_DICT[client_order_id])
                        # self.THREAD_TO_MAIN_ORDER_QUEUE.put((ThreadToMainQueueType.PAIR_THREAD_OPEN_ORDERS_INCREMENT, client_order_id, pair_thread_obj))
                        self._dump_data_queue(self.THREAD_TO_MAIN_ORDER_QUEUE, (ThreadToMainQueueType.PAIR_THREAD_OPEN_ORDERS_INCREMENT, client_order_id, pair_thread_obj))
                    
                
                while not self.CANCEL_ORDER_QUEUE.empty():
                    cancel_stall_order_obj: CancelStallOrderRequestMsg = self.CANCEL_ORDER_QUEUE.get()
                    _cancel_order_ls_sa = [] # List with SA client orders ids
                    _cancel_order_ls_mleg = [] # List with PAIR client orders ids
                    if cancel_stall_order_obj.order_id is not None:
                        client_order_id = cancel_stall_order_obj.order_id

                        if client_order_id in self._THREAD_SA_THREAD_ORDERS_DICT:
                            _cancel_order_ls_sa.append(client_order_id)
                            
                        if client_order_id in self._THREAD_PAIR_THREAD_ORDERS_DICT:
                            _cancel_order_ls_mleg.append(client_order_id)
                    
                    ##
                    if cancel_stall_order_obj.child_trading_model is not None:
                        child_trading_model_ls : list = cancel_stall_order_obj.child_trading_model
                        for child_trading_model in child_trading_model_ls:
                            for client_order_id, order_obj in self._THREAD_SA_THREAD_ORDERS_DICT.items():
                                order_obj: SA_THREAD_ORDERS
                                if order_obj.child_trading_model == child_trading_model:
                                    _cancel_order_ls_sa.append(client_order_id)
                                    break
                            
                            else: # If no break occurred, check for pair orders
                                for client_order_id, order_obj in self._THREAD_PAIR_THREAD_ORDERS_DICT.items():
                                    order_obj: PAIR_THREAD_ORDERS
                                    if order_obj.child_trading_model == child_trading_model:
                                        _cancel_order_ls_mleg.append(client_order_id)
                                        break
                    
                    if cancel_stall_order_obj.underlying is not None:
                        underlying_symbol_ls : list = cancel_stall_order_obj.underlying
                        scope = cancel_stall_order_obj.cancellation_scope

                        if (scope == CancellationScope.SINGLE_LEG) or (scope == CancellationScope.ALL):
                            for underlying_symbol in underlying_symbol_ls:
                                for client_order_id, order_obj in self._THREAD_SA_THREAD_ORDERS_DICT.items():
                                    order_obj: SA_THREAD_ORDERS
                                    underlying = _SYMBOL_DETAILS[order_obj.symbol]["underlying"]
                                    if underlying == underlying_symbol:
                                        _cancel_order_ls_sa.append(client_order_id)

                        
                        if (scope == CancellationScope.MULTI_LEG) or (scope == CancellationScope.ALL):
                            for underlying_symbol in underlying_symbol_ls:
                                for client_order_id, order_obj in self._THREAD_PAIR_THREAD_ORDERS_DICT.items():
                                    order_obj: PAIR_THREAD_ORDERS
                                    underlying_1 = _SYMBOL_DETAILS[order_obj.symbol1]["underlying"]
                                    underlying_2 = _SYMBOL_DETAILS[order_obj.symbol2]["underlying"]
                                    if underlying_1 == underlying_symbol or underlying_2 == underlying_symbol:
                                        _cancel_order_ls_mleg.append(client_order_id)
                    

                    ###
                    cancellation_type = cancel_stall_order_obj.cancellation_type
                    if len(_cancel_order_ls_sa) > 0:
                        for client_order_id in _cancel_order_ls_sa:
                            if cancellation_type == CancellationType.SOFT_CANCEL:
                                custom_exec_1_sa.cancel_order_client(self._THREAD_SA_THREAD_ORDERS_DICT[client_order_id])

                            elif cancellation_type == CancellationType.HARD_CANCEL:
                                custom_exec_1_sa.hard_cancel_order(self._THREAD_SA_THREAD_ORDERS_DICT[client_order_id])
                                msg_ = "Hard Cancel Order: {}".format(client_order_id)
                                configObject.masterlog.get_logger("fix_thread", "info")(msg_)

                            elif cancellation_type == CancellationType.TERMINATE:
                                self._THREAD_SA_THREAD_ORDERS_DICT.pop(client_order_id, None)
                                msg_ = "Removing Order: {}".format(client_order_id)
                                configObject.masterlog.get_logger("fix_thread", "info")(msg_)
                            
                            else:
                                msg_ = "Invalid Cancellation Type: {}".format(cancellation_type)
                                configObject.masterlog.get_logger("fix_thread", "error")(msg_)
                                continue


                    if len(_cancel_order_ls_mleg) > 0:
                        for client_order_id in _cancel_order_ls_mleg:
                            if cancellation_type == CancellationType.SOFT_CANCEL:
                                custom_exec_2_pairs.cancel_order_pair_client(self._THREAD_PAIR_THREAD_ORDERS_DICT[client_order_id])
                            
                            elif cancellation_type == CancellationType.HARD_CANCEL:
                                custom_exec_2_pairs.hard_cancel_order(self._THREAD_PAIR_THREAD_ORDERS_DICT[client_order_id])
                                msg_ = "Hard Cancel Order: {}".format(client_order_id)
                                configObject.masterlog.get_logger("fix_thread", "info")(msg_)

                            elif cancellation_type == CancellationType.TERMINATE:
                                self._THREAD_PAIR_THREAD_ORDERS_DICT.pop(client_order_id, None)
                                msg_ = "Removing Order: {}".format(client_order_id)
                                configObject.masterlog.get_logger("fix_thread", "info")(msg_)
                            
                            else:
                                msg_ = "Invalid Cancellation Type: {}".format(cancellation_type)
                                configObject.masterlog.get_logger("fix_thread", "error")(msg_)
                                continue

                
                while not self.MAIN_THREAD_MESSAGE_QUEUE.empty(): # Communication from MAIN Thread to Execution Thread
                    update_type, main_thread_data = self.MAIN_THREAD_MESSAGE_QUEUE.get()
                    update_type : UpdateMainQueueType
                    if update_type == UpdateMainQueueType.ModifyOrderStatus:
                        order_id, status = main_thread_data[0], main_thread_data[1]
                        MODIFY_ORDER_STATUS[order_id] = status
                    
                    elif update_type == UpdateMainQueueType.OrderInfo:
                        main_thread_data: OrderInfo
                        client_order_id = main_thread_data.order_id
                        ORDER_UPDATE_DICT[client_order_id] = main_thread_data
                    
                    elif update_type == UpdateMainQueueType.SymbolInfo:
                        symbol_info_dict = main_thread_data
                        _SYMBOL_DETAILS.update(symbol_info_dict)
                
                while not self.UPDATE_SHM_QUEUE.empty():
                    _ = self.UPDATE_SHM_QUEUE.get()
                    self._update_shm_sym_indx()
                
                while not self.MODIFY_ORDER_QUEUE.empty():
                    modify_order_obj: MofifyOrderRequestMsgMleg = self.MODIFY_ORDER_QUEUE.get()
                    if modify_order_obj.order_id in self._THREAD_PAIR_THREAD_ORDERS_DICT:
                        pair_thread_obj = self._THREAD_PAIR_THREAD_ORDERS_DICT[modify_order_obj.order_id]
                        pair_thread_obj: PAIR_THREAD_ORDERS
                        custom_exec_2_pairs.modify_order_pair_client(pair_order_obj=pair_thread_obj, modify_req_obj=modify_order_obj)
                    
                    else:
                        msg_ = "Modify Order not found in SA Thread Orders: {}".format(modify_order_obj.order_id)
                        configObject.masterlog.get_logger("fix_thread", "critical")(msg_)
                        continue

                ##
                if all_symbols_set:
                    _symbol_info_dict = self._get_symbol_info(all_symbols_set, prev_symbol_info_dict=_symbol_info_dict)
                    custom_exec_1_sa.data_init(_symbol_info_dict, order_update_dict=ORDER_UPDATE_DICT, modify_order_status_dict=MODIFY_ORDER_STATUS, symbol_info_dict=_SYMBOL_DETAILS)
                    custom_exec_2_pairs.data_init(_symbol_info_dict, order_update_dict=ORDER_UPDATE_DICT, modify_order_status_dict=MODIFY_ORDER_STATUS, symbol_info_dict=_SYMBOL_DETAILS)
                    all_symbols_set = set()
                else: # Since there is no ope
                    time.sleep(SLEEP_NO_TRADE)

                ##
                loop_time = time.time()
                fix_status = self.get_fix_status()
                sa_orders_keys = list(self._THREAD_SA_THREAD_ORDERS_DICT.keys())
                for client_order_id in sa_orders_keys:
                    sa_order_obj = self._THREAD_SA_THREAD_ORDERS_DICT.get(client_order_id, None)
                    if not sa_order_obj:
                        msg_ = "Order Object not found: {}".format(client_order_id)
                        configObject.masterlog.get_logger("fix_thread", "critical")(msg_)
                        continue

                    ## Send Order
                    try:
                        sa_order_obj: SA_THREAD_ORDERS
                        symbol_ = sa_order_obj.order_params_obj.symbol
                        all_symbols_set.add(symbol_)

                        symbol_status = _symbol_info_dict[symbol_].status
                        
                        sent_order_id = sa_order_obj.sent_order_id
                        order_info = ORDER_UPDATE_DICT.get(sent_order_id, None)

                        init_checks = sa_order_obj.loop_hit_checks(order_info=order_info, symbol_status=symbol_status, loop_st_time=loop_time, fix_status=fix_status)
                        if not init_checks:
                            continue

                        if sa_order_obj.curr_state == ThreadOrderState.ORDER_INIT:
                            custom_exec_1_sa.order_init(sa_order_obj)
                        
                        elif sa_order_obj.curr_state == ThreadOrderState.ORDER_SENT:
                            custom_exec_1_sa.order_sent(sa_order_obj)
                        
                        elif sa_order_obj.curr_state in [ThreadOrderState.ORDER_PLACED, ThreadOrderState.ORDER_MODIFIED_SUCCESS]:
                            custom_exec_1_sa.order_placed_modified(sa_order_obj)

                        elif sa_order_obj.curr_state == ThreadOrderState.ORDER_MODIFIED_SENT:
                            custom_exec_1_sa.order_modified_sent(sa_order_obj)
                        
                        elif sa_order_obj.curr_state == ThreadOrderState.ORDER_REJECTED:
                            custom_exec_1_sa.order_rejected(sa_order_obj)
                        
                        elif sa_order_obj.curr_state == ThreadOrderState.ORDER_CANCEL_MARKET_SENT:
                            custom_exec_1_sa.order_cancel_market_sent(sa_order_obj)
                        
                        elif sa_order_obj.curr_state == ThreadOrderState.ORDER_MARKET_SENT:
                            custom_exec_1_sa.order_market_sent(sa_order_obj)
                        
                        elif sa_order_obj.curr_state in [ThreadOrderState.ORDER_STALE, ThreadOrderState.ORDER_COMPLETED, ThreadOrderState.ORDER_CANCEL_CLOSE]:
                            sa_order_obj._build_order_info()
                            self._THREAD_COMPLETED_ORDERS_DICT[client_order_id] = self._THREAD_SA_THREAD_ORDERS_DICT.pop(client_order_id)
                            # self.THREAD_TO_MAIN_ORDER_QUEUE.put((ThreadToMainQueueType.COMPLETED_ORDERS_INCREMENT, client_order_id, copy.deepcopy(self._THREAD_COMPLETED_ORDERS_DICT[client_order_id])))
                            self._dump_data_queue(self.THREAD_TO_MAIN_ORDER_QUEUE, (ThreadToMainQueueType.COMPLETED_ORDERS_INCREMENT, client_order_id, copy.deepcopy(self._THREAD_COMPLETED_ORDERS_DICT[client_order_id])))
                        
                        elif sa_order_obj.curr_state == ThreadOrderState.ORDER_CANCEL_CLOSE_SENT:
                            custom_exec_1_sa.order_cancel_close_sent(sa_order_obj)
                        
                        elif sa_order_obj.curr_state == ThreadOrderState.ORDER_TIMEOUT_MODIFY:
                            custom_exec_1_sa.order_timeout_modify(sa_order_obj)

                        else:
                            msg_ = "INVALID STATE: {}".format(sa_order_obj.curr_state)
                            configObject.masterlog.get_logger(f"{sa_order_obj.order_params_obj.child_trading_model}", "critical")(msg_)
                            sa_order_obj.try_except_cnt += 1
                            sa_order_obj.try_except_hit = True
                            if sa_order_obj.try_except_cnt > ORDER_OBJ_TRY_EXCEPT_MAX_COUNT:
                                sa_order_obj.curr_state = ThreadOrderState.ORDER_STALE
                                sa_order_obj._build_order_info()
                                self._THREAD_COMPLETED_ORDERS_DICT[client_order_id] = self._THREAD_SA_THREAD_ORDERS_DICT.pop(client_order_id)
                                # self.THREAD_TO_MAIN_ORDER_QUEUE.put((ThreadToMainQueueType.COMPLETED_ORDERS_INCREMENT, client_order_id, copy.deepcopy(self._THREAD_COMPLETED_ORDERS_DICT[client_order_id])))
                                self._dump_data_queue(self.THREAD_TO_MAIN_ORDER_QUEUE, (ThreadToMainQueueType.COMPLETED_ORDERS_INCREMENT, client_order_id, copy.deepcopy(self._THREAD_COMPLETED_ORDERS_DICT[client_order_id])))
                                msg_ = "Order Stale: {}".format(sa_order_obj)
                                configObject.masterlog.get_logger("fix_thread", "critical")(msg_)
                    
                    except Exception as e:
                        tb = traceback.format_exc()
                        msg_ = "Error in SA Thread Order: {}".format(tb)
                        configObject.masterlog.get_logger("fix_thread", "critical")(msg_)
                        try:
                            sa_order_obj.try_except_cnt += 1
                            sa_order_obj.try_except_hit = True
                            if sa_order_obj.try_except_cnt > ORDER_OBJ_TRY_EXCEPT_MAX_COUNT:
                                sa_order_obj.curr_state = ThreadOrderState.ORDER_STALE
                                sa_order_obj._build_order_info()
                                self._THREAD_COMPLETED_ORDERS_DICT[client_order_id] = self._THREAD_SA_THREAD_ORDERS_DICT.pop(client_order_id)
                                # self.THREAD_TO_MAIN_ORDER_QUEUE.put((ThreadToMainQueueType.COMPLETED_ORDERS_INCREMENT, client_order_id, copy.deepcopy(self._THREAD_COMPLETED_ORDERS_DICT[client_order_id])))
                                self._dump_data_queue(self.THREAD_TO_MAIN_ORDER_QUEUE, (ThreadToMainQueueType.COMPLETED_ORDERS_INCREMENT, client_order_id, copy.deepcopy(self._THREAD_COMPLETED_ORDERS_DICT[client_order_id])))
                                msg_ = "Order Stale: {}".format(sa_order_obj)
                                configObject.masterlog.get_logger("fix_thread", "critical")(msg_)
                        
                        except Exception as e:
                            tb = traceback.format_exc()
                            msg_ = "Error in SA Thread Order TRY-EXCEPT: {}".format(tb)
                            configObject.masterlog.get_logger("fix_thread", "critical")(msg_)


                ## PAIRS
                fix_status = self.get_fix_status()
                loop_time = time.time()
                pair_orders_keys = list(self._THREAD_PAIR_THREAD_ORDERS_DICT.keys())
                for client_order_id in pair_orders_keys:
                    pair_order_obj = self._THREAD_PAIR_THREAD_ORDERS_DICT.get(client_order_id, None)
                    if not pair_order_obj:
                        msg_ = "Order Object not found: {}".format(client_order_id)
                        configObject.masterlog.get_logger("fix_thread", "critical")(msg_)
                        continue
                    
                    ##
                    try:
                        pair_order_obj: PAIR_THREAD_ORDERS

                        symbol_1 = pair_order_obj.symbol1
                        symbol_2 = pair_order_obj.symbol2
                        all_symbols_set.add(symbol_1); all_symbols_set.add(symbol_2)
                        symbol_status_1 = _symbol_info_dict[symbol_1].status
                        symbol_status_2 = _symbol_info_dict[symbol_2].status

                        ##
                        Leg1_sent_order_id = pair_order_obj.sent_order_id_leg1
                        Leg2_sent_order_id = pair_order_obj.sent_order_id_leg2

                        Leg1_order_info = ORDER_UPDATE_DICT.get(Leg1_sent_order_id, None)
                        Leg2_order_info = ORDER_UPDATE_DICT.get(Leg2_sent_order_id, None)

                        init_checks = pair_order_obj.loop_hit_checks(leg1_order_info=Leg1_order_info, leg2_order_info=Leg2_order_info, symbol1_status=symbol_status_1, 
                                                       symbol2_status=symbol_status_2, loop_st_time=loop_time, fix_status=fix_status)

                        if not init_checks:
                            continue

                        ## ORDER_REJECTED_LEG1, ORDER_STALE
                        if pair_order_obj.curr_state == ThreadOrderState.ORDER_TP_CHECK:
                            custom_exec_2_pairs.check_tp_hit(pair_order_obj)
                        
                        elif pair_order_obj.curr_state == ThreadOrderState.ORDER_SL_CHECK:
                            custom_exec_2_pairs.check_sl_hit(pair_order_obj)

                        if pair_order_obj.curr_state == ThreadOrderState.ORDER_INIT:
                            custom_exec_2_pairs.order_init(pair_order_obj)
                        
                        elif pair_order_obj.curr_state == ThreadOrderState.ORDER_SENT:
                            custom_exec_2_pairs.order_sent(pair_order_obj)
                        
                        elif pair_order_obj.curr_state == ThreadOrderState.ORDER_PLACED:
                            custom_exec_2_pairs.order_placed_modified(pair_order_obj)
                        
                        elif pair_order_obj.curr_state == ThreadOrderState.ORDER_MODIFIED_SENT:
                            custom_exec_2_pairs.order_modified_sent(pair_order_obj)
                        
                        elif pair_order_obj.curr_state == ThreadOrderState.ORDER_AGGRESSIVE_QUOTE:
                            custom_exec_2_pairs.aggressive_state(pair_order_obj)
                        
                        elif pair_order_obj.curr_state in [ThreadOrderState.ORDER_COMPLETED, ThreadOrderState.ORDER_CANCEL_CLOSE]:
                            pair_order_obj._build_order_info()
                            self._THREAD_COMPLETED_ORDERS_DICT[client_order_id] = self._THREAD_PAIR_THREAD_ORDERS_DICT.pop(client_order_id)
                            # self.THREAD_TO_MAIN_ORDER_QUEUE.put((ThreadToMainQueueType.COMPLETED_ORDERS_INCREMENT, client_order_id, copy.deepcopy(self._THREAD_COMPLETED_ORDERS_DICT[client_order_id])))
                            self._dump_data_queue(self.THREAD_TO_MAIN_ORDER_QUEUE, (ThreadToMainQueueType.COMPLETED_ORDERS_INCREMENT, client_order_id, copy.deepcopy(self._THREAD_COMPLETED_ORDERS_DICT[client_order_id])))
                        
                        elif pair_order_obj.curr_state == ThreadOrderState.ORDER_STALE:
                            custom_exec_2_pairs.order_stale_state(pair_order_obj)

                            pair_order_obj._build_order_info()
                            self._THREAD_COMPLETED_ORDERS_DICT[client_order_id] = self._THREAD_PAIR_THREAD_ORDERS_DICT.pop(client_order_id)
                            # self.THREAD_TO_MAIN_ORDER_QUEUE.put((ThreadToMainQueueType.COMPLETED_ORDERS_INCREMENT, client_order_id, copy.deepcopy(self._THREAD_COMPLETED_ORDERS_DICT[client_order_id])))
                            self._dump_data_queue(self.THREAD_TO_MAIN_ORDER_QUEUE, (ThreadToMainQueueType.COMPLETED_ORDERS_INCREMENT, client_order_id, copy.deepcopy(self._THREAD_COMPLETED_ORDERS_DICT[client_order_id])))
                        
                        elif pair_order_obj.curr_state == ThreadOrderState.ORDER_CANCEL_CLOSE_SENT:
                            custom_exec_2_pairs.cancel_close_sent(pair_order_obj)

                        elif pair_order_obj.curr_state in [ThreadOrderState.ORDER_TP_CHECK, ThreadOrderState.ORDER_SL_CHECK]:
                            pass

                        else:
                            msg_ = "INVALID STATE: {}".format(pair_order_obj.curr_state)
                            configObject.masterlog.get_logger(f"{pair_order_obj.child_trading_model}", "critical")(msg_)
                            pair_order_obj.try_except_cnt += 1
                            pair_order_obj.try_except_hit = True
                            if pair_order_obj.try_except_cnt > ORDER_OBJ_TRY_EXCEPT_MAX_COUNT:
                                pair_order_obj.curr_state = ThreadOrderState.ORDER_STALE
                                pair_order_obj._build_order_info()
                                self._THREAD_COMPLETED_ORDERS_DICT[client_order_id] = self._THREAD_PAIR_THREAD_ORDERS_DICT.pop(client_order_id)
                                self._dump_data_queue(self.THREAD_TO_MAIN_ORDER_QUEUE, (ThreadToMainQueueType.COMPLETED_ORDERS_INCREMENT, client_order_id, copy.deepcopy(self._THREAD_COMPLETED_ORDERS_DICT[client_order_id])))
                                msg_ = "Order Stale: {}".format(pair_order_obj)
                                configObject.masterlog.get_logger("fix_thread", "critical")(msg_)
                    
                    except Exception as e:
                        tb = traceback.format_exc()
                        msg_ = "Error in PAIR Thread Order: {}".format(tb)
                        configObject.masterlog.get_logger("fix_thread", "critical")(msg_)
                        try:
                            pair_order_obj.try_except_cnt += 1
                            pair_order_obj.try_except_hit = True
                            if pair_order_obj.try_except_cnt > ORDER_OBJ_TRY_EXCEPT_MAX_COUNT:
                                pair_order_obj.curr_state = ThreadOrderState.ORDER_STALE
                                pair_order_obj._build_order_info()
                                self._THREAD_COMPLETED_ORDERS_DICT[client_order_id] = self._THREAD_PAIR_THREAD_ORDERS_DICT.pop(client_order_id)
                                self._dump_data_queue(self.THREAD_TO_MAIN_ORDER_QUEUE, (ThreadToMainQueueType.COMPLETED_ORDERS_INCREMENT, client_order_id, copy.deepcopy(self._THREAD_COMPLETED_ORDERS_DICT[client_order_id])))
                                msg_ = "Order Stale: {}".format(pair_order_obj)
                                configObject.masterlog.get_logger("fix_thread", "critical")(msg_)
                        except Exception as e:
                            tb = traceback.format_exc()
                            msg_ = "Error in PAIR Thread Order TRY-EXCEPT: {}".format(tb)
                            configObject.masterlog.get_logger("fix_thread", "critical")(msg_)
                            
                            
                ## Print total loop time with 3 decimals only
                loop_time = time.time()-loop_time_init
                if loop_time > max_loop_time:
                    max_loop_time = loop_time
                    msg_ = "Loop Time: {:.3f}".format(time.time()-loop_time_init)
                    configObject.masterlog.get_logger("fix_thread", "info")(msg_)
                
                ##
                if (time.time() - copy_dict_time) > ORDERS_DICT_COPY_INTERVAL:
                    ######## PRING SYMBOL INFO DICT
                    msg_ = f"Symbol Info Dict: {_symbol_info_dict}"
                    configObject.masterlog.get_logger("fix_thread", "info")(msg_)

                    msg_ = "DUMPING ORDERS DICT TO MAIN THREAD"
                    configObject.masterlog.get_logger("fix_thread", "info")(msg_)

                    copy_dict_time = time.time()
                    self._dump_data_queue(self.THREAD_TO_MAIN_ORDER_QUEUE, (ThreadToMainQueueType.COMPLETED_ORDERS_ALL, copy.deepcopy(self._THREAD_COMPLETED_ORDERS_DICT)))
                    self._dump_data_queue(self.THREAD_TO_MAIN_ORDER_QUEUE, (ThreadToMainQueueType.SA_THREAD_OPEN_ORDERS_ALL, copy.deepcopy(self._THREAD_SA_THREAD_ORDERS_DICT)))
                    self._dump_data_queue(self.THREAD_TO_MAIN_ORDER_QUEUE, (ThreadToMainQueueType.PAIR_THREAD_OPEN_ORDERS_ALL, copy.deepcopy(self._THREAD_PAIR_THREAD_ORDERS_DICT)))

                    ## LOG TOTAL OPEN ORDERS AND ORDER OBJECTS
                    msg_ = "Total SA Open Orders: {}. Total PAIR Order Objects: {}\n".format(len(self._THREAD_SA_THREAD_ORDERS_DICT), len(self._THREAD_PAIR_THREAD_ORDERS_DICT))
                    msg_ += "SA OPEN ORDER \n"
                    for indx, (client_order_id, order_obj) in enumerate(self._THREAD_SA_THREAD_ORDERS_DICT.items()):
                        msg_ += "{}. {}: {}\n".format(indx, client_order_id, order_obj)
                    
                    msg_ += "PAIR OPEN ORDER"
                    pair_open_orders_info_dict = {}
                    for indx, (client_order_id, order_obj) in enumerate(self._THREAD_PAIR_THREAD_ORDERS_DICT.items()):
                        
                        # Determine order type category
                        order_type_category = None
                        if (order_obj.order_params_obj.order_type == OrderType.PAIRS_STOP_LOSS_1 or 
                            order_obj.curr_state == ThreadOrderState.ORDER_SL_CHECK):
                            order_type_category = "STOP_LOSS"
                        elif (order_obj.order_params_obj.order_type == OrderType.PAIRS_PFT_TAKE_1 or 
                              order_obj.curr_state == ThreadOrderState.ORDER_TP_CHECK):
                            order_type_category = "PFT_TAKE"
                        elif order_obj.order_params_obj.order_type == OrderType.PAIRS_INIT_EXEC_1:
                            order_type_category = "INIT"
                        else:
                            order_type_category = "Other"
                        
                        account_name = order_obj.order_params_obj.account
                        side1 = order_obj.order_params_obj.side1
                        side2 = order_obj.order_params_obj.side2

                        ##
                        if account_name not in pair_open_orders_info_dict:
                            pair_open_orders_info_dict[account_name] = {}
                        
                        # Create order type category if it doesn't exist
                        if order_type_category not in pair_open_orders_info_dict[account_name]:
                            pair_open_orders_info_dict[account_name][order_type_category] = {}
                        
                        # Update quantities for symbol1 and symbol2 under the account and order type
                        account_dict = pair_open_orders_info_dict[account_name][order_type_category]
                        account_dict[order_obj.symbol1] = account_dict.get(order_obj.symbol1, 0) + (order_obj.sent_qty1 if side1 == SideEnum.BUY else -order_obj.sent_qty1)
                        account_dict[order_obj.symbol2] = account_dict.get(order_obj.symbol2, 0) + (order_obj.sent_qty2 if side2 == SideEnum.BUY else -order_obj.sent_qty2)

                        msg_ += " {}. {}: {}\n".format(indx, client_order_id, order_obj)
                    
                    ## dumping `pair_open_orders_info_dict` to json file
                    try:
                        self._store_pair_open_orders()
                        with open(configObject.open_pair_trades_path, "w") as f:
                            fcntl.flock(f, fcntl.LOCK_EX)
                            try:
                                json.dump(pair_open_orders_info_dict, f, indent=4)
                            
                            finally:
                                # Release the lock
                                fcntl.flock(f, fcntl.LOCK_UN)
                    
                    except Exception as e:
                        tb = traceback.format_exc()
                        msg_ = "Error storing pair open orders: {}".format(tb)
                        configObject.masterlog.get_logger("fix_thread", "critical")(msg_)
                    
                    ##
                    configObject.masterlog.get_logger("fix_thread", "info")(msg_)

                    completed_dict_length = len(self._THREAD_COMPLETED_ORDERS_DICT)
                    if completed_dict_length > COMPLETED_DICT_MAX_LEN:
                        msg_ = f"Completed Orders Dict Length: {completed_dict_length} > {COMPLETED_DICT_MAX_LEN}. Deleting Completed Orders"
                        configObject.masterlog.get_logger("fix_thread", "info")(msg_)
                        
                        diff_ = int(completed_dict_length - COMPLETED_DICT_MAX_LEN)
                        try:
                            for _ in range(diff_):
                                oldest_key = next(iter(self._THREAD_COMPLETED_ORDERS_DICT))  # Get the first key
                                msg_ = "Deleting Completed Order: {}".format(oldest_key)
                                configObject.masterlog.get_logger("fix_thread", "info")(msg_)
                                del self._THREAD_COMPLETED_ORDERS_DICT[oldest_key]
                        
                        except Exception as e:
                            tb_ = traceback.format_exc()
                            msg_ = "Error Deleting Completed Orders: {}".format(tb_)
                            configObject.masterlog.get_logger("fix_thread", "critical")(msg_)


            except Exception as e:
                tb = traceback.format_exc()
                msg_ = "Error in Thread Execution: {}".format(tb)
                configObject.masterlog.get_logger("fix_thread", "critical")(msg_)
                time.sleep(1)
                
        ##
        print("Thread Execution Stopped")
        return


    def _dump_data_queue(self, queue: Queue, data):
        try:
            msg_ = "Dumping data to Thread to Main Order Queue"
            configObject.masterlog.get_logger("fix_thread", "debug")(msg_)
            
            if not queue.full():
                queue.put(data)
            else: # delete the oldest data and put the new data
                queue.get()  # Remove the oldest data
                queue.put(data)
                msg_ = "Queue is full. Deleting oldest data and putting new data. Queue Size: {}".format(queue.qsize())
                configObject.masterlog.get_logger("fix_thread", "debug")(msg_)

        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error dumping data to Thread to Main Order Queue: {}".format(tb)
            configObject.masterlog.get_logger("fix_thread", "critical")(msg_)

    
    def _load_pair_open_orders(self):
        try:
            if os.path.exists(configObject.staged_pair_trades_path):
                msg_ = "Loading Pair Open Orders from disk"
                configObject.masterlog.get_logger("fix_thread", "info")(msg_)

                with open(configObject.staged_pair_trades_path, "rb") as f:
                    self._THREAD_PAIR_THREAD_ORDERS_DICT = pickle.load(f)
                
                msg_ = "Loaded {} Pair Open Orders".format(len(self._THREAD_PAIR_THREAD_ORDERS_DICT))
                configObject.masterlog.get_logger("fix_thread", "info")(msg_)
            else:
                msg_ = "No Pair Open Orders found on disk"
                configObject.masterlog.get_logger("fix_thread", "info")(msg_)
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error loading pair open orders: {}".format(tb)
            configObject.masterlog.get_logger("fix_thread", "critical")(msg_)

    def _store_pair_open_orders(self):
        try:
            if len(self._THREAD_PAIR_THREAD_ORDERS_DICT) > 0:
                msg_ = "Storing Pair Open Orders to disk"
                configObject.masterlog.get_logger("fix_thread", "info")(msg_)

                with open(configObject.staged_pair_trades_path, "wb") as f:
                    pickle.dump(self._THREAD_PAIR_THREAD_ORDERS_DICT, f)

        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error storing pair open orders: {}".format(tb)
            configObject.masterlog.get_logger("fix_thread", "critical")(msg_)

    def get_child_id_params(self):
        try:
            msg_ = "Getting child id params"
            configObject.masterlog.get_logger("fix", "info")(msg_)

            conn, cursor = connect_postgre("execution_engine", direct_conn=True)

            query_ = "SELECT parent_trading_model, child_trading_model FROM child_id_params;"
            cursor.execute(query_)

            self.child_parent_map = {}
            for data in cursor.fetchall():
                self.child_parent_map[data['child_trading_model']] = data['parent_trading_model']
            
            ## parent trading model parameters
            query_ = "SELECT parent_trading_model, model_parameters FROM submodel_parameters;"
            cursor.execute(query_)
            data = cursor.fetchall()
            self.parent_id_params = {}
            for d in data:
                self.parent_id_params[d['parent_trading_model']] = d['model_parameters']
            
            ##
            conn.close(); cursor.close()
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error getting child id params"
            msg_ += "\n {}".format(tb)
            
            configObject.masterlog.get_logger("fix", "critical")(msg_)

    ##
    def get_symbol_info(self):
        try:
            msg_ = "Getting symbol info"
            configObject.masterlog.get_logger("fix", "info")(msg_)
            
            conn, cursor = connect_postgre("execution_engine", direct_conn=True)

            ##
            now_dt = dt.datetime.utcnow()
            query_ = "SELECT * FROM symbol_info WHERE expiry_date > '{}' and symbol_type = 'futures' and tt_instrument_id != '';".format(now_dt)
            cursor.execute(query_)

            symbol_info = cursor.fetchall()
            for data in symbol_info:
                tick_round = round_decimal(format(data['tick_size'], '.10f'))                
                self.SYMBOL_INFO_DICT[data['symbol']] = {"underlying": data['underlying'], "tt_instrument_id": data['tt_instrument_id'], "tick_size": data['tick_size'],
                                                         "lot_size": data['lot_size'], "expiry_date": data['expiry_date'], "tick_round": tick_round}

            ##
            conn.close(); cursor.close()
            ##
            self.MAIN_THREAD_MESSAGE_QUEUE.put((UpdateMainQueueType.SymbolInfo, copy.deepcopy(self.SYMBOL_INFO_DICT)))

        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error getting symbol info"
            msg_ += "\n {}".format(tb)
            
            configObject.masterlog.get_logger("fix", "critical")(msg_)
    
    def parse_fix_message(self, fix_message: fix.Message):
        try:
            try:
                msg_ = "Parsing fix message: \n {}".format(fix_message.toString())
                configObject.masterlog.get_logger("fix", "debug")(msg_)
            
            except:
                msg_ = "Error parsing fix message: \n {}".format(fix_message)
                configObject.masterlog.get_logger("fix", "error")(msg_)

            ##
            msgType = fix.MsgType()
            fix_message.getHeader().getField(msgType)
            
            if msgType.getValue() == fix.MsgType_OrderCancelReject:
                msg_ = "Order Cancel Reject: {}".format(fix_message.toString().split(chr(1)))
                configObject.masterlog.get_logger("fix", "error")(msg_)
                clordID = fix_message.getField(fix.ClOrdID().getField())
                try:
                    origClOrdID = fix_message.getField(fix.OrigClOrdID().getField())
                except:
                    origClOrdID = clordID

                ##
                origClOrdID = self.MODIFIED_ORDER_ID_DICT.get(origClOrdID, origClOrdID)
                clordID = self.MODIFIED_ORDER_ID_DICT.get(clordID, clordID)
                
                ##
                self.MAIN_THREAD_MESSAGE_QUEUE.put((UpdateMainQueueType.ModifyOrderStatus, (clordID, 0)))
                self.MAIN_THREAD_MESSAGE_QUEUE.put((UpdateMainQueueType.ModifyOrderStatus, (origClOrdID, 0)))
                self.MAIN_THREAD_MESSAGE_QUEUE.put((UpdateMainQueueType.ModifyOrderStatus, (origClOrdID, 0)))
                
                with self.LockOrderUpdate:
                    self.MODIFIED_ORDER_STATUS[clordID] = 0
                    self.MODIFIED_ORDER_STATUS[origClOrdID] = 0
                
                return
            
            #####
            if msgType.getValue() == fix.MsgType_News:
                if fix_message.getField(fix.Headline().getField()) == "Recovery Complete":
                    self.START_TRADING = True
                    self.query_orders()
                    return

            if msgType.getValue() != fix.MsgType_ExecutionReport:
                msg_ = (fix_message.toString())
                configObject.masterlog.get_logger("fix", "debug")(msg_)
                return

            fix_message = process_fix_message(fix_message)
            if not fix_message:
                msg_ = "INVALID FIX MESSAGE RECEVIVED: {}".format(fix_message)
                configObject.masterlog.get_logger("fix", "info")(msg_)
                return
            
            parsed_message = fix_message.toString().split(chr(1))

            msg_ = "Parsing fix message: \n {}".format(parsed_message)
            configObject.masterlog.get_logger("fix", "debug")(msg_)

            message_dict = self.get_message_dict(fix_message)
            
            ord_status, exec_type = message_dict['OrdStatus'], message_dict['ExecType']
            trd_obj_state, raw_order_state, exec_type_enum = get_order_status_state(ord_status, exec_type, return_enum=True)
            trd_obj_state: TradeObjectStatus
            raw_order_state: OrderStatusState
            exec_type_enum: OrderExecType

            msg_ = "Parsing fix message: \n {}".format(message_dict)
            configObject.masterlog.get_logger("fix", "debug")(msg_)

            text = message_dict.get('Text', None)
            if "Text" in message_dict:
                serverity = "critical"                                        
                msg_ = "ERROR FIX: {}".format(message_dict['Text'])                    
                msg_ += " \t RAW MESSAGE: {}".format(message_dict)
                configObject.masterlog.get_logger("fix", serverity)(msg_)
            
            ##
            sent_time = message_dict.get("TransactTime", None)
            if not sent_time:
                sent_time = message_dict.get('SendingTime', "19700101-00:00:00.000")
            
            ##
            sent_time = dt.datetime.strptime(sent_time, "%Y%m%d-%H:%M:%S.%f")

            total_exec_qty = int(fix_message.getField(fix.CumQty().getField()))
            remaining_size = int(fix_message.getField(fix.LeavesQty().getField()))

            ##
            uuid = message_dict["ORDER_ID"]
            uuid2 = self.MODIFIED_ORDER_ID_DICT.get(uuid, uuid)

            if exec_type == "REPLACE" and ord_status in ["REPLACED", "NEW"]:
                self.MAIN_THREAD_MESSAGE_QUEUE.put((UpdateMainQueueType.ModifyOrderStatus, (uuid, 1)))
                self.MAIN_THREAD_MESSAGE_QUEUE.put((UpdateMainQueueType.ModifyOrderStatus, (uuid2, 1)))
                with self.LockOrderUpdate:
                    self.MODIFIED_ORDER_STATUS[uuid] = 1
                    self.MODIFIED_ORDER_STATUS[uuid2] = 1

            ##
            avg_price = float(fix_message.getField(fix.AvgPx().getField()))
            ##
            side_fix = fix_message.getField(fix.Side().getField())
            side = SideEnum.BUY if side_fix == fix.Side_BUY else SideEnum.SELL

            ##
            order_info = OrderInfo(order_id=uuid, trd_obj_status=trd_obj_state, raw_order_status=raw_order_state,
                                   exec_type=exec_type_enum, updated_time=sent_time,
                                   sent_qty=float(message_dict.get('OrderQty', 0)),
                                   executed_qty=total_exec_qty, avg_price=avg_price,
                                   remaining_qty=remaining_size, side=side,
                                   raw_data=message_dict)
            
            ##
            order_info2 = copy.deepcopy(order_info)
            order_info2.order_id = uuid2
            
            ##
            with self.LockOrderUpdate:
                self.ORDERS_DICT[uuid] = order_info
                self.ORDERS_DICT[uuid2] = order_info2
            
            self.MAIN_THREAD_MESSAGE_QUEUE.put((UpdateMainQueueType.OrderInfo, order_info))
            self.MAIN_THREAD_MESSAGE_QUEUE.put((UpdateMainQueueType.OrderInfo, order_info2))

            ##
            msg_ = f"uuid: {uuid} \t Order Info: {order_info} \n"
            msg_ += f"uuid2: {uuid2} \t Order Info: {order_info2}"
            configObject.masterlog.get_logger("fix", "debug")(msg_)

        except Exception as e:
            msg_ = "Error parsing fix message: {}".format(fix_message)
            msg_ += "\n {}".format(traceback.format_exc())
            
            configObject.masterlog.get_logger("fix", "critical")(msg_)
    
    def onLogon(self, sessionID):        
        print("\n\n\n", "-"*50, f"\nLogged on to FIX:{sessionID}\n\n")
        
        ##
        msg_ = f"Order Routing FIX SESSION: {sessionID} Logged IN"
        configObject.masterlog.get_logger("fix", "critical")(msg_)
        self.update_fix_status(True)

    def onLogout(self, sessionID):
        print("\n\n\n", "-"*50, f"\nLogged out of FIX:{sessionID}\n\n")
        
        ##
        msg_ = f"Order Routing FIX SESSION: {sessionID} Logged OUT"
        configObject.masterlog.get_logger("fix", "critical")(msg_)
        self.update_fix_status(False)
    
    def update_fix_status(self, status: bool):
        try:
            with self.LockFixStatus:
                self.is_connected = status
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error updating FIX status"
            msg_ += "\n {}".format(tb)
            configObject.masterlog.get_logger("fix", "critical")(msg_)

    def get_fix_status(self):
        try:
            with self.LockFixStatus:
                return self.is_connected and self.START_TRADING
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error getting FIX status"
            msg_ += "\n {}".format(tb)
            configObject.masterlog.get_logger("fix", "critical")(msg_)
            return False

    def toAdmin(self, message, sessionID):
        msgType = fix.MsgType()
        message.getHeader().getField(msgType)
        if msgType.getValue() == fix.MsgType_Logon:
            password = str(os.environ.get("FIX_ORDER_ROUTING"))
            message.setField(fix.Password(password))
            message.setField(fix.ResetSeqNumFlag(True))  # Reset sequence numbers

    ###
    def trade_info_tag(self, child_model: int, signal: int, dir_: SideEnum, underlying: str, retry_cnt: int=0):
        ##
        try:
            if retry_cnt > 1:
                int_dir = 1 if dir_ == SideEnum.BUY else -1
                return f"{child_model}-{signal}-{int_dir}-ERROR"

            child_model_params = self.parent_id_params[self.child_parent_map[child_model]]
            str_ = ""
            if child_model_params["strategy_name"].lower() == "breakout":
                str_ += "B-"
            elif child_model_params["strategy_name"].lower() == "reversal1":
                str_ += "R1-"
            elif child_model_params["strategy_name"].lower() == "reversal2":
                str_ += "R2-"
            else:
                str_ += "UKN-"
            
            ##
            if child_model_params["asset_type"].lower() == "single":
                str_ += "S-"
            else:
                str_ += "P-"
                if child_model_params["coin1"] != underlying:
                    dir_ = SideEnum.SELL if dir_ == SideEnum.BUY else SideEnum.BUY

            
            str_ += child_model_params["agg_time"] + "-"
            if child_model_params["long_only"]:
                str_ += "L-"
            
            else:
                str_ += "S-"
            
            """
            Mapping of trading signal, order side, and entry/exit prefix.

            SINGLE ASSET
            ------------
            Long Only | Order Side | Entry/Exit Prefix
            ------- | ---------- | ----------------
            1     | BUY        | EN
            1     | SELL       | EX
            0     | BUY        | EX
            0     | SELL       | EN


            PAIRS
            -----
            Leg | Long Only | Order Side | Entry/Exit Prefix
            ----|--------|------------|------------------
            1  |  1     | BUY        | EN
            2  |  1     | SELL       | EN
            1  |  1     | SELL       | EX
            2  |  1     | BUY        | EX
            1  |  0     | SELL       | EN
            2  |  0     | BUY        | EN
            1  |  0     | BUY        | EX
            2  |  0     | SELL       | EX
            """

            long_only = child_model_params["long_only"]
            if long_only and dir_ == SideEnum.BUY:
                str_ += "EN"
    
            elif long_only and dir_ == SideEnum.SELL:
                str_ += "EX"
            
            elif (not long_only) and dir_ == SideEnum.BUY:
                str_ += "EX"
            
            elif (not long_only) and dir_ == SideEnum.SELL:
                str_ += "EN"
            
            # elif int(signal) == 0:
            #     str_ += "EX"
            
            return str_

        except KeyError as e:
            tb_ = traceback.format_exc()
            msg_ = "Error creating trade info tag" 
            msg_ += "\n {}".format(tb_)
            configObject.masterlog.get_logger(f"fix_{child_model}", "error")(msg_)

            ##
            try:
                new_child_model = int(child_model - 1)
                self.get_child_id_params()
                return self.trade_info_tag(new_child_model, signal, dir_, underlying, retry_cnt=retry_cnt+1)
            
            except Exception as e:
                tb_ = traceback.format_exc()
                msg_ = "Error creating trade info tag"
                msg_ += "\n {}".format(tb_)
                configObject.masterlog.get_logger(f"fix_{child_model}", "error")(msg_)
                return f"{child_model}-{signal}-ERROR"

        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = "Error creating trade info tag" 
            msg_ += "\n {}".format(tb_)
            configObject.masterlog.get_logger(f"fix_{child_model}", "error")(msg_)
            
            ##
            self.get_child_id_params()
            return self.trade_info_tag(child_model-1, signal, dir_, underlying, retry_cnt=retry_cnt+1)

    def get_new_trade_common_tags(self, client_order_id, order_params_obj: BasePlaceOrder, qty: int|str|float):
        try:
            ##
            symbol = order_params_obj.symbol
            child_trading_model = order_params_obj.child_trading_model
            tt_instrument_id, underlying = self.SYMBOL_INFO_DICT[symbol]['tt_instrument_id'], self.SYMBOL_INFO_DICT[symbol]['underlying']

            msg_ = "TT Instrument ID: {}. Underlying: {}".format(tt_instrument_id, underlying)
            configObject.masterlog.get_logger(f"fix_{child_trading_model}", "debug")(msg_)

            ## 
            exex_purpose = order_params_obj.exec_purpose.value
            self.dump_order_exec_purpose(order_id=client_order_id, exec_purpose=exex_purpose)

            new_order = fix.Message()
            new_order.getHeader().setField(fix.MsgType(fix.MsgType_NewOrderSingle))

            new_order.setField(fix.Account(order_params_obj.account))
            # new_order.setField(fix.OnBehalfOfSubID("AAggarwal"))
            new_order.setField(fix.OnBehalfOfSubID(configObject.on_behalf_id))
            new_order.setField(fix.ClOrdID(client_order_id))
            new_order.setField(fix.OrderQty(int(qty)))

            ## Setting text tag
            trade_info_tag = self.trade_info_tag(order_params_obj.child_trading_model, order_params_obj.signal, order_params_obj.side, underlying)
            order_info_tag = f"{order_params_obj.signal_id}-{order_params_obj.child_trading_model}-{order_params_obj.signal}"
            new_order.setField(fix.StringField(16556, order_info_tag))
            new_order.setField(fix.StringField(16557, trade_info_tag))

            new_order.setField(fix.SecurityID(tt_instrument_id))
            new_order.setField(fix.StringField(22, '96')) # SecurityIDSource
            new_order.setField(fix.Symbol(underlying))

            ##
            if order_params_obj.side == SideEnum.BUY:
                new_order.setField(fix.Side(fix.Side_BUY))

            elif order_params_obj.side == SideEnum.SELL:
                new_order.setField(fix.Side(fix.Side_SELL))

            else:
                msg_ = "INVALID SIDE: {}".format(order_params_obj.side)
                configObject.masterlog.get_logger(f"fix_{child_trading_model}", "critical")(msg_)

            ##
            return new_order

        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error creating new trade common tags: {}".format(order_params_obj)
            msg_ += "\n {}".format(tb)
            
            configObject.masterlog.get_logger(f"fix_{order_params_obj.child_trading_model}", "critical")(msg_)
            
            return "error"
    

    def limit_order(self, client_order_id, order_params_obj: PhalgunaMangalOrder, limit_price=None, qty=None):
        
        ##
        if qty is None:
            qty = order_params_obj.qty
        
        ##
        new_order : fix.Message = self.get_new_trade_common_tags(client_order_id, order_params_obj, qty=qty)

        ##
        new_order.setField(fix.TimeInForce(fix.TimeInForce_GOOD_TILL_CANCEL))
        new_order.setField(fix.OrdType(fix.OrdType_LIMIT))
        if limit_price is not None:
            new_order.setField(fix.Price(limit_price))
        else:
            new_order.setField(fix.Price(order_params_obj.limit_price))        

        msg_ = f"Sending limit order: {limit_price} \t {client_order_id}"
        configObject.masterlog.get_logger(f"fix_{order_params_obj.child_trading_model}", "info")(msg_)
        
        fix.Session.sendToTarget(new_order, self.sessionID)
        
        
    def stop_order(self, client_order_id, order_params_obj: PhalgunaMangalOrder):
        
        ##
        new_order : fix.Message = self.get_new_trade_common_tags(client_order_id, order_params_obj, qty=order_params_obj.qty)
        new_order.setField(fix.TimeInForce(fix.TimeInForce_GOOD_TILL_CANCEL))

        new_order.setField(fix.StopPx(order_params_obj.stop_price))
        new_order.setField(fix.OrdType(fix.OrdType_STOP))

        msg_ = f"Sending stop order: {order_params_obj.stop_price} \t {client_order_id}"
        configObject.masterlog.get_logger(f"fix_{order_params_obj.child_trading_model}", "info")(msg_)

        fix.Session.sendToTarget(new_order, self.sessionID)

    ####
    def twap_order(self, client_order_id, order_params_obj: PhalgunaMangalOrder):

        ##
        new_order : fix.Message = self.get_new_trade_common_tags(client_order_id, order_params_obj, qty=order_params_obj.qty)

        ##
        new_order.setField(fix.TimeInForce(fix.TimeInForce_GOOD_TILL_CANCEL))
        new_order.setField(fix.OrdType(fix.OrdType_LIMIT))                    
        new_order.setField(fix.Price(order_params_obj.current_price))

        ##
        new_order.setField(fix.StringField(16847, "TT_TWAP"))
        new_order.setField(fix.StringField(16848, "1"))
        new_order.setField(fix.StringField(16903, "1")) # Child TIF

        new_order.setField(fix.IntField(16944, int(order_params_obj.interval_sec))) # Duration
        new_order.setField(fix.IntField(16945, 3)) # unit of duration. 3: seconds
        new_order.setField(fix.IntField(17008, 2)) # TWAPStyle: 2 Passive
        new_order.setField(fix.IntField(17007, 1)) # Max display qty

        msg_ = "Sending twap_order. Interval_sec: {}.".format(order_params_obj.interval_sec)
        configObject.masterlog.get_logger(f"fix_{order_params_obj.child_trading_model}", "info")(msg_)

        fix.Session.sendToTarget(new_order, self.sessionID)
    
    ##
    def time_duration_order(self, client_order_id, order_params_obj: PhalgunaMangalOrder):
        ##
        new_order : fix.Message = self.get_new_trade_common_tags(client_order_id, order_params_obj, qty=order_params_obj.qty)

        ###
        new_order.setField(fix.TimeInForce(fix.TimeInForce_DAY))
        new_order.setField(fix.OrdType(fix.OrdType_LIMIT))                    
        new_order.setField(fix.Price(order_params_obj.current_price))

        ##
        new_order.setField(fix.StringField(16847, "TT_Time_Duration")) # Hard Code
        new_order.setField(fix.StringField(16848, "1")) # Hard Code
        new_order.setField(fix.StringField(16903, "0")) # Child TIF. DAY # Hard Code
        new_order.setField(fix.IntField(16950, 0)) # Child TIF. DAY # Hard Code
        new_order.setField(fix.BoolField(16949, False)) # Autosubmit order when the session restarts # Hard Code

        ##
        new_order.setField(fix.IntField(16907, int(order_params_obj.interval_sec*1000))) # Interval. ALWAYS IN MILLISECONDS
        new_order.setField(fix.IntField(16944, int(order_params_obj.duration))) # Duration  --------> 1
        new_order.setField(fix.IntField(16945, 3)) # unit of duration. 3: seconds

        new_order.setField(fix.IntField(16911, int(order_params_obj.limit_price_type))) # LimitPriceType. 7: opposite side. 
        new_order.setField(fix.IntField(16912, int(order_params_obj.limit_ticks_away))) # Limit ticks away

        ##
        new_order.setField(fix.IntField(16909, 3)) # Leftover action: 3. Market # Hard Code
        new_order.setField(fix.IntField(16971, 0)) # LeftOver Time. At the end  # Hard Code

        fix.Session.sendToTarget(new_order, self.sessionID)
    
    def market_order(self, client_order_id, order_params_obj: PhalgunaMangalOrder, qty=None):
                
        ##
        if qty is None:
            qty = order_params_obj.qty

        child_trading_model = order_params_obj.child_trading_model

        new_order : fix.Message = self.get_new_trade_common_tags(client_order_id, order_params_obj, qty=qty)
        new_order.setField(fix.TimeInForce(fix.TimeInForce_IMMEDIATE_OR_CANCEL))
        new_order.setField(fix.StringField(40, fix.OrdType_MARKET))

        msg_ = "Sending market: {}".format(client_order_id)
        configObject.masterlog.get_logger(f"fix_{child_trading_model}", "info")(msg_)

        fix.Session.sendToTarget(new_order, self.sessionID)
    
    ##
    async def check_connection(self):
        st_ = time.time()
        while True:
            fix_status = self.get_fix_status()
            if fix_status:
                break

            if time.time() - st_ > configObject.fix_conn_timeout:
                msg_ = "FIX NOT CONNECTED"
                configObject.masterlog.get_logger("fix", "critical")(msg_)
                break
            
            await asyncio.sleep(configObject.sleep_fast)
    
    ##
    async def place_order(self, client_order_id: str, order_params_obj: PhalgunaMangalOrder, retry_cnt: int=0):
        
        sent_time = time.time()
        init_time = time.time()

        await self.check_connection()
        order_id = client_order_id
        try:
            model = order_params_obj.child_trading_model
        
        except:
            model = 9999

        try:
            ##
            order_type = order_params_obj.order_type
            if order_type in [OrderType.LIMIT] :
                self.limit_order(client_order_id, order_params_obj)

            elif order_type == OrderType.STOP_MARKET:
                self.stop_order(client_order_id, order_params_obj)

            elif order_type == OrderType.TWAP:
                self.twap_order(client_order_id, order_params_obj)

            elif order_type == OrderType.MARKET:
                self.market_order(client_order_id, order_params_obj)
            
            elif order_type == OrderType.TIME_DURATION:
                self.time_duration_order(client_order_id, order_params_obj)

            elif order_type in [OrderType.CUSTOM_EXECUTION_1, OrderType.PAIRS_INIT_EXEC_1, OrderType.PAIRS_PFT_TAKE_1, OrderType.PAIRS_STOP_LOSS_1]:
                msg_ = "Placing custom order: {}".format(order_params_obj)
                configObject.masterlog.get_logger(f"fix_{model}", "info")(msg_)

                self.PLACE_ORDER_QUEUE.put((client_order_id, order_params_obj))
                reply_msg = PlaceOrderResponseMsg(status=ResponseStatus.SUCCESS, order_id=order_id, child_trading_model=model)

                ##
                return reply_msg

            else:
                msg_ = "INVALID ORDER TYPE: {}".format(order_type)
                configObject.masterlog.get_logger(f"fix_{order_params_obj.child_trading_model}", "critical")(msg_)
                
                reply_msg = PlaceOrderResponseMsg(status=ResponseStatus.FAILED,
                                                          order_id=order_id,
                                                          child_trading_model=model)

                return reply_msg

            await asyncio.sleep(configObject.sleep_fast)
            while True:
                msg_ = "Checking if order {} is placed".format(order_id)
                configObject.masterlog.get_logger(f"fix_{model}", "info")(msg_)
                
                if order_id in self.ORDERS_DICT:
                    if self.ORDERS_DICT[order_id].raw_order_status in [OrderStatusState.OPEN, OrderStatusState.CLOSED]:
                        msg_ = "order placed {}. Status: {}".format(order_id, self.ORDERS_DICT[order_id].raw_order_status)
                        configObject.masterlog.get_logger(f"fix_{model}", "info")(msg_)
                        
                        reply_msg = PlaceOrderResponseMsg(status=ResponseStatus.SUCCESS,
                                                          order_id=order_id,
                                                          child_trading_model=model)
                        
                        return reply_msg
                    

                    elif self.ORDERS_DICT[order_id].raw_order_status in [OrderStatusState.ERROR, OrderStatusState.REJECTED]:
                        if self.ORDERS_DICT[order_id].exec_type == OrderExecType.REJECTED and hasattr(order_params_obj, "hit_market") and order_params_obj.hit_market:
                            if retry_cnt == 0:
                                order_params_obj.order_type = OrderType.MARKET
                                cln_order_id = str(time.time_ns())[-12:]
                                msg_ = await self.place_order(cln_order_id, order_params_obj, retry_cnt=retry_cnt+1)
                                return msg_

                        msg_ = "order {} is in error state. Error: {}".format(order_id, self.ORDERS_DICT[order_id])
                        configObject.masterlog.get_logger(f"fix_{model}", "critical")(msg_)
                        
                        reply_msg = PlaceOrderResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, child_trading_model=model)
                        
                        ##
                        return reply_msg
            
                
                ###
                if (time.time() - init_time) > configObject.request_timeout_config['place_order']:
                    msg_ = "Order Not placed, sending Error"
                    configObject.masterlog.get_logger(f"fix_{model}", "critical")(msg_)
                    
                    ##
                    reply_msg = PlaceOrderResponseMsg(status=ResponseStatus.FAILED,
                                                        order_id=order_id,
                                                        child_trading_model=model)
                    
                    ##
                    return reply_msg
                                                                    
                ##
                if time.time() - sent_time > configObject.sleep_slow:
                    try:
                        await self.get_order_detail(order_id)
                    
                    except:
                        msg_ = "PLACING ORDER ERROR. Error getting order detail for {}".format(order_id)
                        configObject.masterlog.get_logger(f"fix_{model}", "critical")(msg_)
                    
                    ##
                    sent_time = time.time()
                
                ##
                await asyncio.sleep(configObject.sleep_medium)
                
        except:
            tb = traceback.format_exc()
            msg_ = "Error placing order: {}".format(order_params_obj)
            msg_ += "\n {}".format(tb)
            
            configObject.masterlog.get_logger(f"fix_{model}", "critical")(msg_)

            reply_msg = PlaceOrderResponseMsg(status=ResponseStatus.FAILED,
                                                order_id=order_id,
                                                child_trading_model=model)

            return reply_msg

    
    def modify_order(self, modify_order_obj: MofifyOrderRequestMsg):
        new_order_id = str(time.time_ns())

        ##
        original_client_id = self.MODIFIED_ORDER_ID_DICT.get(modify_order_obj.order_id, modify_order_obj.order_id)

        self.MODIFIED_ORDER_ID_DICT[new_order_id] = modify_order_obj.order_id
        self.MODIFIED_ORDER_ID_DICT[original_client_id] = modify_order_obj.order_id
        self.MODIFIED_ORDER_ID_DICT[modify_order_obj.order_id] = new_order_id

        msg_ = "Modify Order ID: {}. Original Order ID: {} New Order ID: {}".format(modify_order_obj.order_id, original_client_id, new_order_id)
        configObject.masterlog.get_logger(f"fix_{modify_order_obj.child_trading_model}", "info")(msg_)

        ## Dumping order id into redis
        self.dump_modify_order_key(key=new_order_id, value=modify_order_obj.order_id)
        self.dump_modify_order_key(key=original_client_id, value=modify_order_obj.order_id)
        self.dump_modify_order_key(key=modify_order_obj.order_id, value=new_order_id)

        new_order = fix.Message()
        new_order.getHeader().setField(fix.MsgType(fix.MsgType_OrderCancelReplaceRequest))

        new_order.setField(fix.Account(modify_order_obj.account))
        new_order.setField(fix.ClOrdID(new_order_id))
        new_order.setField(fix.OrigClOrdID(original_client_id))
        new_order.setField(fix.OrderQty(int(modify_order_obj.new_qty)))

        if modify_order_obj.new_price:
            new_order.setField(fix.Price(modify_order_obj.new_price))
        
        if modify_order_obj.stop_px:
            new_order.setField(fix.StopPx(modify_order_obj.stop_px))
        
        if modify_order_obj.order_type == OrderType.LIMIT:
            new_order.setField(fix.OrdType(fix.OrdType_LIMIT))
        
        elif modify_order_obj.order_type == OrderType.STOP_MARKET:
            new_order.setField(fix.OrdType(fix.OrdType_STOP))
        
        elif modify_order_obj.order_type == OrderType.MARKET:
            new_order.setField(fix.OrdType(fix.OrdType_MARKET))
        
        else:
            msg_ = "INVALID ORDER TYPE: {}".format(modify_order_obj.order_type)
            configObject.masterlog.get_logger(f"fix_{modify_order_obj.child_trading_model}", "critical")(msg_)
        
        if modify_order_obj.tif:
            new_order.setField(fix.TimeInForce(modify_order_obj.tif))

        msg_ = "Sending modify order"
        configObject.masterlog.get_logger(f"fix_{modify_order_obj.child_trading_model}", "info")(msg_)

        fix.Session.sendToTarget(new_order, self.sessionID)
        
        return new_order_id

    ###
    def get_sync_order_detail(self, order_id):
        return asyncio.run(self.get_order_detail(order_id))

    ##
    async def send_client_modify_order(self, modify_order_obj: MofifyOrderRequestMsg|MofifyOrderRequestMsgMleg):
        try:
            msg_ = "Sending modify order"
            configObject.masterlog.get_logger(f"fix_{modify_order_obj.child_trading_model}", "info")(msg_)

            if isinstance(modify_order_obj, MofifyOrderRequestMsgMleg):
                self.MODIFY_ORDER_QUEUE.put(modify_order_obj)
                reply = ModifyOrderResponseMsg(status=ResponseStatus.SUCCESS, order_id=modify_order_obj.order_id, order_info=None)
                return reply

            ## Check if FIX is connected
            msg_ = "Checking FIX connection"
            configObject.masterlog.get_logger(f"fix_{modify_order_obj.child_trading_model}", "info")(msg_)
            await self.check_connection()

            self.modify_order(modify_order_obj)
            order_id = modify_order_obj.order_id
            sent_time = time.time()
            sent_market = False
            while True:
                ## This sleep here is very important as it might take some time for the order `modified status` to be updated.
                await asyncio.sleep(configObject.sleep_medium)

                if order_id in self.MODIFIED_ORDER_STATUS:
                    status = self.MODIFIED_ORDER_STATUS[order_id]
                    if status == 1:
                        msg_ = "Order {} modified successfully".format(order_id)
                        configObject.masterlog.get_logger(f"fix_{modify_order_obj.child_trading_model}", "info")(msg_)
                        order_info = self.ORDERS_DICT[order_id]
                        reply = ModifyOrderResponseMsg(status=ResponseStatus.SUCCESS, order_id=order_id, order_info=order_info)
                    
                    elif status == 0:
                        order_info : OrderInfo = self.ORDERS_DICT[order_id]
                        if order_info.sent_qty == order_info.executed_qty:
                            msg_ = "Order {} modified successfully".format(order_id)
                            configObject.masterlog.get_logger(f"fix_{modify_order_obj.child_trading_model}", "info")(msg_)
                            reply = ModifyOrderResponseMsg(status=ResponseStatus.SUCCESS, order_id=order_id, order_info=order_info)

                        elif modify_order_obj.hit_market and (not sent_market):
                            modify_order_obj.tif = fix.TimeInForce_IMMEDIATE_OR_CANCEL
                            modify_order_obj.order_type = OrderType.MARKET
                            self.modify_order(modify_order_obj)
                            sent_market = True
                            continue
                        
                        else:
                            msg_ = "Order {} modification failed".format(order_id)
                            configObject.masterlog.get_logger(f"fix_{modify_order_obj.child_trading_model}", "critical")(msg_)
                            reply = ModifyOrderResponseMsg(status=ResponseStatus.FAILED, order_id=order_id)
                    
                    ##
                    return reply
                            
                else:
                    time_elapsed = time.time() - sent_time
                    if time_elapsed > configObject.request_timeout_config['modify_order']:
                        msg_ = "Order {} modification timed out".format(order_id)
                        configObject.masterlog.get_logger(f"fix_{modify_order_obj.child_trading_model}", "critical")(msg_)
                        
                        reply = ModifyOrderResponseMsg(status=ResponseStatus.FAILED, order_id=order_id)
                        return reply
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error sending modify order"
            msg_ += "\n {}".format(tb)
            configObject.masterlog.get_logger(f"fix_{modify_order_obj.child_trading_model}", "critical")(msg_)
            
            reply = ModifyOrderResponseMsg(status=ResponseStatus.FAILED, order_id=modify_order_obj.order_id)
            return reply


    def query_orders(self):
        msg_ = "Querying all open orders"
        configObject.masterlog.get_logger("fix", "info")(msg_)

        ##
        new_order = fix.Message()
        new_order.getHeader().setField(fix.MsgType(fix.MsgType_OrderStatusRequest))

        fix.Session.sendToTarget(new_order, self.sessionID)

    def get_order_details_redis(self, order_id):
        order_redis_key = f"open_order:{order_id}"
        if self.redis_client.exists(order_redis_key):                
            redis_data = self.redis_client.hgetall(order_redis_key)
            raw_fix_msg = redis_data["fix_message"].replace('|', '\x01')
            redis_fix = fix.Message(raw_fix_msg)
            self.parse_fix_message(redis_fix)


    async def get_order_detail(self, order_id):
        msg_ = "Getting order detail for {}".format(order_id)
        configObject.masterlog.get_logger("get_order_detail", "debug")(msg_)

        init_time = time.time()
        try:
            ##
            while True:
                self.process_thread_orders_queue()
                thread_exec_reply = None
                if order_id in self._MAIN_COMPLETED_ORDERS_DICT:
                    thread_exec_reply = self._MAIN_COMPLETED_ORDERS_DICT[order_id].get_order_response_msg
                
                elif order_id in self._MAIN_SA_THREAD_ORDERS_DICT:
                    thread_exec_reply = self._MAIN_SA_THREAD_ORDERS_DICT[order_id].get_order_response_msg
                
                elif order_id in self._MAIN_PAIR_THREAD_ORDERS_DICT:
                    thread_exec_reply = self._MAIN_PAIR_THREAD_ORDERS_DICT[order_id].get_order_response_msg
                
                if thread_exec_reply is not None:
                    msg_ = "Order {} found in thread orders".format(order_id)
                    configObject.masterlog.get_logger("get_order_detail", "info")(msg_)
                    return thread_exec_reply


                if order_id in self.ORDERS_DICT:
                    reply = GetOrderDetailsResponseMsg(status=ResponseStatus.SUCCESS, 
                                                    order_info=self.ORDERS_DICT[order_id],
                                                    order_id=order_id)
                    
                    return reply

                if order_id not in self.ORDERS_DICT:
                    self.get_order_details_redis(order_id)

                ##
                await asyncio.sleep(configObject.sleep_fast)
                if time.time() - init_time > configObject.request_timeout_config['get_order_detail']:
                    msg_ = "Order Not found"
                    configObject.masterlog.get_logger("get_order_detail", "critical")(msg_)
                    
                    reply = GetOrderDetailsResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, order_info=None)
                    return reply

        except:
            tb = traceback.format_exc()
            msg_ = "Error getting order detail for {}".format(order_id)
            msg_ += "\n {}".format(tb)
            configObject.masterlog.get_logger("get_order_detail", "critical")(msg_)
            
            reply = GetOrderDetailsResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, order_info=None)
            return reply

    ##
    def get_cancel_order_obj(self, obj: OrderInfo):
        cancel_obj = CancelOrderResponseMsg(status=ResponseStatus.SUCCESS, order_id=obj.order_id, order_info=obj)
        return cancel_obj
    
    def send_cancel_order(self, order_id):
        new_order = fix.Message()
        new_order.getHeader().setField(fix.MsgType(fix.MsgType_OrderCancelRequest))

        ###
        uuid = self.MODIFIED_ORDER_ID_DICT.get(order_id, order_id)

        cancel_ord_id = f'{time.time_ns()}'[-12:]
        new_order.setField(fix.ClOrdID(cancel_ord_id))
        new_order.setField(fix.OrigClOrdID(uuid))

        fix.Session.sendToTarget(new_order, self.sessionID)
        return cancel_ord_id

    def cancel_stall_orders(self, cancel_stall_order_obj):
        self.CANCEL_ORDER_QUEUE.put(cancel_stall_order_obj)
        msg_ = "Mass cancel order: {}".format(cancel_stall_order_obj)
        configObject.masterlog.get_logger("fix", "info")(msg_)

    async def cancel_queue_order(self, cln_order_id, model):
        cancel_stall_order_obj = build_stall_order_request(source=str(model), cancellation_scope=CancellationScope.ALL, cancellation_type=CancellationType.SOFT_CANCEL, order_id=cln_order_id)

        self.CANCEL_ORDER_QUEUE.put(cancel_stall_order_obj)
        init_time = time.time()
        while True:
            self.process_thread_orders_queue()

            if cln_order_id in self._MAIN_COMPLETED_ORDERS_DICT:
                msg_ = "Order {} is now completed".format(cln_order_id)
                configObject.masterlog.get_logger(f"fix_{model}", "info")(msg_)

                return self.get_cancel_order_obj(self._MAIN_COMPLETED_ORDERS_DICT[cln_order_id].order_info)
            
            ##
            await asyncio.sleep(configObject.sleep_medium)

            if (time.time() - init_time) > (configObject.request_timeout_config['cancel_order']):
                msg_ = f"Order Not cancelled: {cln_order_id}"
                configObject.masterlog.get_logger(f"fix_{model}", "critical")(msg_)

                ###########################
                if cln_order_id in self._MAIN_PAIR_THREAD_ORDERS_DICT:
                    msg_ = "Order in PAIR Thread Orders: {}".format(cln_order_id)
                    configObject.masterlog.get_logger(f"fix_{model}", "info")(msg_)

                    pair_order_obj : PAIR_THREAD_ORDERS = self._MAIN_PAIR_THREAD_ORDERS_DICT[cln_order_id]
                    retry_seconds = pair_order_obj.order_params_obj.max_timeout_end_duration

                    return CancelOrderResponseMsg(status=ResponseStatus.FAILED, order_id=cln_order_id, order_info=None, retry_seconds=retry_seconds)

                    ##
                elif cln_order_id in self._MAIN_SA_THREAD_ORDERS_DICT:
                    msg_ = "Order in SA Thread Orders: {}".format(cln_order_id)
                    configObject.masterlog.get_logger(f"fix_{model}", "info")(msg_)

                    pair_order_obj: SA_THREAD_ORDERS = self._MAIN_SA_THREAD_ORDERS_DICT[cln_order_id]
                    retry_seconds = pair_order_obj.order_params_obj.max_timeout_end_duration

                    return CancelOrderResponseMsg(status=ResponseStatus.FAILED, order_id=cln_order_id, order_info=None, retry_seconds=retry_seconds)                
                
                ##
                cancel_obj = CancelOrderResponseMsg(status=ResponseStatus.FAILED, order_id=cln_order_id, order_info=None)
                return cancel_obj

    ##
    def process_thread_orders_queue(self):
        while not self.THREAD_TO_MAIN_ORDER_QUEUE.empty():
            try:
                type_, *data = self.THREAD_TO_MAIN_ORDER_QUEUE.get()
                
                msg_ = f"Processing Thread Orders Queue: {type_}"
                configObject.masterlog.get_logger("fix", "info")(msg_)

                type_ : ThreadToMainQueueType
                if type_ == ThreadToMainQueueType.SA_THREAD_OPEN_ORDERS_ALL:
                    msg_ = "Processing SA Thread Orders"
                    configObject.masterlog.get_logger("fix", "info")(msg_)

                    self._MAIN_SA_THREAD_ORDERS_DICT = data[0]
                
                elif type_ == ThreadToMainQueueType.PAIR_THREAD_OPEN_ORDERS_ALL:
                    msg_ = "Processing Pair Thread Orders"
                    configObject.masterlog.get_logger("fix", "info")(msg_)
                    
                    self._MAIN_PAIR_THREAD_ORDERS_DICT = data[0]
                
                elif type_ == ThreadToMainQueueType.COMPLETED_ORDERS_ALL:
                    msg_ = "Processing Completed Orders"
                    configObject.masterlog.get_logger("fix", "info")(msg_)
                    
                    self._MAIN_COMPLETED_ORDERS_DICT = data[0]
                
                elif type_ == ThreadToMainQueueType.SA_THREAD_OPEN_ORDERS_INCREMENT:
                    order_id, order_info = data[0], data[1]
                    msg_ = f"Processing SA THREAD INCREMENT Order: {order_info}"
                    configObject.masterlog.get_logger("fix", "info")(msg_)
                    
                    self._MAIN_SA_THREAD_ORDERS_DICT[order_id] = order_info
                
                elif type_ == ThreadToMainQueueType.PAIR_THREAD_OPEN_ORDERS_INCREMENT:
                    order_id, order_info = data[0], data[1]

                    msg_ = f"Processing PAIR THREAD INCREMENT Order: {order_info}"
                    configObject.masterlog.get_logger("fix", "info")(msg_)
                    
                    self._MAIN_PAIR_THREAD_ORDERS_DICT[order_id] = order_info
                
                elif type_ == ThreadToMainQueueType.COMPLETED_ORDERS_INCREMENT:
                    order_id, order_info = data[0], data[1]

                    msg_ = f"Processing COMPLETED THREAD INCREMENT Order: {order_info}"
                    configObject.masterlog.get_logger("fix", "info")(msg_)

                    self._MAIN_COMPLETED_ORDERS_DICT[order_id] = order_info
                
                else:
                    msg_ = "INVALID TYPE: {}".format(type_)
                    configObject.masterlog.get_logger("fix", "critical")(msg_)
        
            except Exception as e:
                tb_ = traceback.format_exc()
                msg_ = "Error processing thread orders queue"
                msg_ += "\n {}".format(tb_)
                configObject.masterlog.get_logger("fix", "critical")(msg_)
                continue

    async def cancel_order(self, cancel_order_obj: CancelOrderRequestMsg):
        ##
        order_id = cancel_order_obj.order_id
        model = cancel_order_obj.child_trading_model
        self.process_thread_orders_queue()

        try:
            if order_id in self._MAIN_COMPLETED_ORDERS_DICT:
                return self.get_cancel_order_obj(self._MAIN_COMPLETED_ORDERS_DICT[order_id].order_info)
            
            ##
            if (order_id in self._MAIN_SA_THREAD_ORDERS_DICT) or (order_id in self._MAIN_PAIR_THREAD_ORDERS_DICT):
                msg_ = "Order found in thread_orders".format(order_id)
                configObject.masterlog.get_logger(f"fix_{model}", "info")(msg_)

                output_ = await self.cancel_queue_order(order_id, model)
                return output_
                

            if order_id not in self.ORDERS_DICT:
                msg_ = "Order {} not found in memory".format(order_id)
                configObject.masterlog.get_logger(f"fix_{model}", "warning")(msg_)
                
                _ = await self.get_order_detail(order_id)

            if self.ORDERS_DICT[order_id].raw_order_status in [OrderStatusState.CLOSED, OrderStatusState.CANCELLED]:
                msg_ = "order cancelled {}".format(order_id)
                configObject.masterlog.get_logger(f"fix_{model}", "info")(msg_)
                ord_details = self.ORDERS_DICT[order_id]
                return self.get_cancel_order_obj(ord_details)
            
            ##        
            await self.check_connection()

            self.send_cancel_order(order_id)
            
            sent_time = time.time()
            init_time = time.time() # dont reset this
            while True:
                msg_ = "Checking if order {} is cancelled".format(order_id)
                configObject.masterlog.get_logger(f"fix_{model}", "info")(msg_)
                
                if self.ORDERS_DICT[order_id].raw_order_status in [OrderStatusState.CLOSED, OrderStatusState.CANCELLED]:
                    msg_ = "order cancelled {}".format(order_id)
                    configObject.masterlog.get_logger(f"fix_{model}", "info")(msg_)
                    
                    return self.get_cancel_order_obj(self.ORDERS_DICT[order_id])

                ##
                await asyncio.sleep(configObject.sleep_fast)

                ##
                if time.time() - sent_time > configObject.sleep_wait:
                    try:
                        await self.get_order_detail(order_id)
                    
                    except:
                        msg_ = "CANCELLING ORDER ERROR. Error getting order detail for {}".format(order_id)
                        configObject.masterlog.get_logger(f"fix_{model}", "critical")(msg_)
                
                if (time.time() - init_time) > configObject.request_timeout_config['cancel_order']:
                    msg_ = "Order Not cancelled, sending Error"
                    configObject.masterlog.get_logger(f"fix_{model}", "critical")(msg_)
                    
                    ##
                    cancel_obj = CancelOrderResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, order_info=None)
                    return cancel_obj
        
        except:
            tb = traceback.format_exc()
            msg_ = "Error cancelling order: {}".format(order_id)
            msg_ += "\n {}".format(tb)
            
            configObject.masterlog.get_logger(f"fix_{model}", "critical")(msg_)
            
            cancel_obj = CancelOrderResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, order_info=None)
            return cancel_obj


###
def build_market_order_obj(qty, order_params_obj: PhalgunaMangalOrder):
    order_params_obj.qty = qty
    order_params_obj.order_type = OrderType.MARKET
    return order_params_obj

def build_limit_order_obj(limit_price, qty, order_params_obj: PhalgunaMangalOrder):
    order_params_obj.limit_price = limit_price
    order_params_obj.qty = qty
    order_params_obj.order_type = OrderType.LIMIT
    return order_params_obj


def get_quote_price(side, price, tick_size, quote_below):
    ticks_away = price * quote_below
    ticks_away = int(ticks_away/tick_size)
    # ticks_away = max(min_ticks, ticks_away)
    # ticks_away = min(max_ticks, ticks_away)

    if side == SideEnum.BUY:
        new_price = price - ticks_away*tick_size
        use_floor = True
    else:   
        new_price = price + ticks_away*tick_size
        use_floor = False
    

    new_price = round_to_increment(new_price, tick_size, floor=use_floor)

    ##
    return new_price

def round_to_increment(value, increment, floor=None):
    if floor:
        return math.floor(value / increment) * increment
    
    elif floor == False:
        return math.ceil(value / increment) * increment

    else: # round to nearest increment
        if value % increment == 0:
            return value
        elif value % increment < (increment / 2):
            return math.floor(value / increment) * increment
        else:
            return math.ceil(value / increment) * increment
        
def build_modify_order(original_order_id, source_, account, new_qty, new_price, side):

    ##
    req_type = ZmqServerReqMsgType.MODIFY_ORDER
    order_type = OrderType.LIMIT

    mdf_ord_obj = MofifyOrderRequestMsg(source=source_, req_type=req_type, order_id=original_order_id, child_trading_model=source_, 
                                        side=side, order_type=order_type, account=account, new_qty=new_qty, new_price=new_price)    

    return mdf_ord_obj

def limit_price_check(limit_price, best_bid, best_ask, tick_size, side: SideEnum, aggression: int, tick_round: int):
    if limit_price < 0:
        limit_price = abs(limit_price)

    if side == SideEnum.BUY:
        if limit_price > best_ask:
            limit_price = best_ask
            # limit_price = round_to_increment(limit_price, tick_size, floor=False)
            msg_ = "Limit price is too high. Setting to best ask price: {}".format(limit_price)
            configObject.masterlog.get_logger("fix", "warning")(msg_)
        
    elif side == SideEnum.SELL:
        if limit_price < best_bid:
            limit_price = best_bid
            # limit_price = round_to_increment(limit_price, tick_size, floor=True)
            msg_ = "Limit price is too low. Setting to best bid price: {}".format(limit_price)
            configObject.masterlog.get_logger("fix", "warning")(msg_)
    
    quote_agressive_price = quote_price_aggresion(side, best_bid, best_ask, tick_size, aggression)
    if side == SideEnum.BUY:
        limit_price = min(limit_price, quote_agressive_price)
    else:
        limit_price = max(limit_price, quote_agressive_price)
    
    ##
    limit_price = round(limit_price, tick_round)
    limit_price = round_to_increment(limit_price, tick_size)

    return limit_price


def nanoseconds_to_seconds(nanoseconds):
    seconds = nanoseconds / 1_000_000_000  # 1 second = 1,000,000,000 nanoseconds
    return seconds

def get_current_ratio(price_info1, price_info2):
    # ltp_sec1 = nanoseconds_to_seconds(price_info1.last_ltp_time)
    # ltp_sec2 = nanoseconds_to_seconds(price_info2.last_ltp_time)

    curr_pr1 = get_current_price(price_info1)
    curr_pr2 = get_current_price(price_info2)

    ratio = curr_pr1/curr_pr2
    return ratio

def get_current_price(price_info):
    return (price_info.bid0 + price_info.ask0)/2
    # ltp_sec = nanoseconds_to_seconds(price_info.last_ltp_time)
    # if (time.time() - ltp_sec) > MAX_LTP_TIME_DIFF:
    #     return (price_info.bid0 + price_info.ask0)/2
    # else:
    #     return price_info.ltp

def quote_price_aggresion(side: SideEnum, best_bid, best_ask, tick_size, aggression):

    if aggression == 0: # Best Bid/Ask + 1 tick
        if side == SideEnum.BUY:
            return best_ask - tick_size
        else:
            return best_bid + tick_size

    elif aggression == 1: # BA/2
        ba_ticks_diff = (best_ask - best_bid)/tick_size
        if abs(ba_ticks_diff) <= 1:
            if side == SideEnum.BUY:
                return best_bid
            else:
                return best_ask
        else:
            return (best_bid + best_ask)/2
    
    elif aggression == 2: # Best Bid/Ask
        if side == SideEnum.BUY:
            return best_bid
        else:
            return best_ask
    
    else:
        raise ValueError("Invalid aggression value. Must be 0, 1, or 2.")




class CUSTOM_EXECUTION_2_PAIRS:
    """
    Execution of PAIRS
    
    Logic:
        1. Place init order, which is x (init) bps away from the spread itself. (ATR*slope*exp(-decay_factor*t)) from the `arrival_ratio`.
            - If `init order` is being placed after market open(MARKET_OPEN_DIFF), then arrival_price is (bid+ask)/2
            - We send quote on both legs. Leg1 quote price is calculate using bid/ask of leg2 and le2 quote price is calculate using leg1 bid/ask.
        2. If order is placed, then check order state. 
            - If Filled:
                - If Leg1 and Leg2 both filled, then order is completed. 
                - If Leg1 or Leg2  filled/partially filled, then we start quoting as per aggression on the other leg. 
            - If Rejected;
                - Retry after cooling period. configObject.request_timeout_config['place_order'] (if retry count < max retry)
            - If Stale:
                - Order has hit max retry limit
            - If Cancelled:
                - Retry after cooling period. configObject.request_timeout_config['place_order'] (if retry count < max retry)
            - If No Acknowledgement:
                - Retry (if retry count < max retry) after cooling period. `configObject.request_timeout_config['place_order']`
            - If Open:
                - If (time.time() - last_touch_time) > modify_order_update_interval, 
                    - If yes, then then we modify the quote of both the legs as per the current ratio.

                - if time.time() - order_time > chunk_seconds
                    - If yes, then modify ratio. (Modify: ltp_ratio*(1+-(init_bps_away*exp(-decay_factor*t))) # t-> time_passed
                        - Modify ratio is never better than `previous reference ratio` price. BUY: 0.99 -> 0.995 (the next modified price can never be 0.994)
                        - If modified ratio is same as previous modified ratio, then we do not modify the order.
                        - We modify the quote as per the bid/ask of each leg.
                         
                - if time.time() - order_time > max_timeout
                    - If yes, we start aggressive quoting in both the assets as per the aggression level
                        - AGGRESSION LEVELS:
                            0 : BA/2. If only 1 tick diff, then best bid/ask
                            1 : Best Bid/Ask
                            2: Best Bid/Ask + 1 tick

                - If time.time() - order_time > max_timeout + max_timeout_end_duration
                    - If yes, we quote IOC n ticks above the best BA to get market fill in both the legs. 
                    - If not filled, we go market order

                - Check if ltp > arrival_price*(1+-max_mvnt). If `ltp` stale by 60 seconds, use bid+ask / 2
                    - If yes, send cancel and place market order
                
            - If cancel order send from client
                - If the order is in sent market state/aggressive state, then it will wait for market order to be completed
                
                    
        ** If at any time, retry_limit > max_retry.. The order is considered stale and a critical error is logged and the same message will send on slack as well. 
        
    """
    SymbolInfo = namedtuple("SymbolInfo", ["symbol1", "symbol2", "price_info1", "price_info2", "symbol1_tick", "symbol2_tick"])
    def __init__(self, trading_application: TradingApplication):
        self.trading_application = trading_application
    
    def data_init(self, _symbol_info_dict, order_update_dict, modify_order_status_dict, symbol_info_dict):
        self.__symbol_info_dict = _symbol_info_dict
        self._order_update_dict = order_update_dict
        self._modify_order_status_dict = modify_order_status_dict
        self.symbol_info_dict = symbol_info_dict
        
    def _fetch_pair_symbols_info(self, pair_order_obj: PAIR_THREAD_ORDERS) -> SymbolInfo:
        symbol1 = pair_order_obj.order_params_obj.symbol1
        symbol2 = pair_order_obj.order_params_obj.symbol2
        price_info1 = self.__symbol_info_dict[symbol1]
        price_info2 = self.__symbol_info_dict[symbol2]
        symbol1_tick = self.symbol_info_dict[symbol1]["tick_size"] # FIX THIS
        symbol2_tick = self.symbol_info_dict[symbol2]["tick_size"] # FIX THIS
        return self.SymbolInfo(symbol1, symbol2, price_info1, price_info2, symbol1_tick, symbol2_tick)

    def _get_leg1_price(self, pair_order_obj: PAIR_THREAD_ORDERS, pair_symbol_info: SymbolInfo, ratio: float):
        leg2_bid0, leg2_ask0 = pair_symbol_info.price_info2.bid0, pair_symbol_info.price_info2.ask0
        # leg2_price = quote_price_aggresion(pair_order_obj.side2, leg2_bid0, leg2_ask0, pair_symbol_info.symbol2_tick, pair_order_obj.order_params_obj.leg2_aggression)
        
        if pair_order_obj.side1 == SideEnum.BUY: # Selling Leg2 at market
            leg2_price = leg2_bid0
        else:
            leg2_price = leg2_ask0

        ##
        leg1_price = leg2_price * ratio
        leg1_price = round_to_increment(leg1_price, pair_symbol_info.symbol1_tick)
        # leg1_bid0, leg1_ask0 = pair_symbol_info.price_info1.bid0, pair_symbol_info.price_info1.ask0
        # leg1_aggression = pair_order_obj.order_params_obj.leg1_aggression
        # tick_size_leg1 = pair_symbol_info.symbol1_tick
        # leg1_tick_round = self.symbol_info_dict[pair_symbol_info.symbol1]["tick_round"]

        # leg1_price = limit_price_check(limit_price=leg1_price, best_bid=leg1_bid0, best_ask=leg1_ask0, tick_size=tick_size_leg1, side=pair_order_obj.side1, aggression=leg1_aggression, tick_round=leg1_tick_round)
        return leg1_price
    
    def _get_leg2_price(self, pair_order_obj: PAIR_THREAD_ORDERS, pair_symbol_info: SymbolInfo, ratio: float):

        ##
        leg1_bid0, leg1_ask0 = pair_symbol_info.price_info1.bid0, pair_symbol_info.price_info1.ask0
        # leg1_price = quote_price_aggresion(pair_order_obj.side1, leg1_bid0, leg1_ask0, pair_symbol_info.symbol1_tick, pair_order_obj.order_params_obj.leg1_aggression)
        if pair_order_obj.side2 == SideEnum.BUY: # Selling Leg1 at market
            leg1_price = leg1_bid0
        else:
            leg1_price = leg1_ask0

        ##
        leg2_price = leg1_price/ratio
        leg2_price = round_to_increment(leg2_price, pair_symbol_info.symbol2_tick)
        # leg2_aggression = pair_order_obj.order_params_obj.leg2_aggression
        # leg2_bid0, leg2_ask0 = pair_symbol_info.price_info2.bid0, pair_symbol_info.price_info2.ask0
        # tick_size_leg2 = pair_symbol_info.symbol2_tick
        # leg2_tick_round = self.symbol_info_dict[pair_symbol_info.symbol2]["tick_round"]

        # leg2_price = limit_price_check(limit_price=leg2_price, best_bid=leg2_bid0, best_ask=leg2_ask0, tick_size=tick_size_leg2, side=pair_order_obj.side2, aggression=leg2_aggression, tick_round=leg2_tick_round)
        return leg2_price
    
    ##
    def _get_limit_ratio_below(self, side, ratio, pair_order_obj: PAIR_THREAD_ORDERS):
        time_passed = time.time() - pair_order_obj.init_time
        exp_decay = np.exp(-pair_order_obj.decay_factor * time_passed)
        bps_away = pair_order_obj.init_bps_away * exp_decay
        
        if side == SideEnum.BUY:
            limit_ratio = ratio * (1 - bps_away)
        else:
            limit_ratio = ratio * (1 + bps_away)
        
        ##
        msg_ = f"Calculated limit ratio: {limit_ratio:.6f} for side: {side} with bps_away: {bps_away:.6f} and time_passed: {time_passed:.6f} exp_decay: {exp_decay:.6f}"
        pair_order_obj._log_message(main_case=1, sub_case=7, msg=msg_)
        return limit_ratio


    def order_init(self, pair_order_obj: PAIR_THREAD_ORDERS):
        pair_symbol_info = self._fetch_pair_symbols_info(pair_order_obj)

        dt_now_tz = dt.datetime.now().astimezone()

        ##
        mkt_open_time_s1 = self.__symbol_info_dict[pair_symbol_info.symbol1].status_ts
        mkt_open_time_s2 = self.__symbol_info_dict[pair_symbol_info.symbol2].status_ts

        underlying1 = self.symbol_info_dict[pair_symbol_info.symbol1]["underlying"]
        underlying2 = self.symbol_info_dict[pair_symbol_info.symbol2]["underlying"]

        mkt_open_time_s12 = get_last_market_open_time(underlying1, dt_now_tz)
        mkt_open_time_s22 = get_last_market_open_time(underlying2, dt_now_tz)

        ###
        if mkt_open_time_s12 is not None and mkt_open_time_s22 is not None:
            mkt_open_time_s12 = mkt_open_time_s12.replace(tzinfo=None); mkt_open_time_s22 = mkt_open_time_s22.replace(tzinfo=None)
            mkt_open_time = max(mkt_open_time_s1, mkt_open_time_s2, mkt_open_time_s12, mkt_open_time_s22)
        
        else:
            mkt_open_time = max(mkt_open_time_s1, mkt_open_time_s2)
        
        ##
        mkt_open_diff = abs((dt.datetime.utcnow() - mkt_open_time).total_seconds())
        if mkt_open_diff < MARKET_OPEN_DIFF:
            pair_order_obj.init_time = time.time()

            arrival_ratio = get_current_ratio(pair_symbol_info.price_info1, pair_symbol_info.price_info2)
            pair_order_obj.signal_ratio = arrival_ratio
            pair_order_obj.calcaulate_init_bps_away()

            msg_ = f"Recalculating arrival ratio: {arrival_ratio} and init_bps_away: {pair_order_obj.init_bps_away}"
            pair_order_obj._log_message(main_case=1, sub_case=1, msg=msg_)

        ##
        limit_ratio = self._get_limit_ratio_below(side=pair_order_obj.side1, ratio=pair_order_obj.signal_ratio, pair_order_obj=pair_order_obj)
        pair_order_obj.init_limit_ratio = limit_ratio
        pair_order_obj.limit_ratio = limit_ratio

        ## Leg1, Leg2 Bid/Ask Price
        leg1_price = self._get_leg1_price(pair_order_obj, pair_symbol_info, pair_order_obj.limit_ratio)
        pair_order_obj.leg1_sent_limit_price = leg1_price
        remaining_qty1 = pair_order_obj.sent_qty1 - pair_order_obj.filled_qty1

        leg2_price = self._get_leg2_price(pair_order_obj, pair_symbol_info, pair_order_obj.limit_ratio)
        pair_order_obj.leg2_sent_limit_price = leg2_price
        remaining_qty2 = pair_order_obj.sent_qty2 - pair_order_obj.filled_qty2

        msg_ = f"Order Init Details | Client Order ID: {pair_order_obj.client_order_id} | " \
            f"Symbols: {pair_order_obj.symbol1}/{pair_order_obj.symbol2} | Side1: {pair_order_obj.side1} | Side2: {pair_order_obj.side2} | " \
            f"Signal Ratio: {pair_order_obj.signal_ratio:.6f} | Limit Ratio: {pair_order_obj.limit_ratio:.6f} | " \
            f"Leg1 Price: {leg1_price:.6f} | Leg2 Price: {leg2_price:.6f} | " \
            f"Leg1 Market: Bid={pair_symbol_info.price_info1.bid0:.6f}/Ask={pair_symbol_info.price_info1.ask0:.6f} | " \
            f"Leg2 Market: Bid={pair_symbol_info.price_info2.bid0:.6f}/Ask={pair_symbol_info.price_info2.ask0:.6f} | " \
            f"Total Qty1: {pair_order_obj.sent_qty1} | Filled Qty1: {pair_order_obj.filled_qty1} | Remaining Qty1: {remaining_qty1} | " \
            f"Total Qty2: {pair_order_obj.sent_qty2} | Filled Qty2: {pair_order_obj.filled_qty2} | Remaining Qty2: {remaining_qty2} | " \
            f"Init BPS Away: {pair_order_obj.init_bps_away:.6f} | Trading Model: {pair_order_obj.child_trading_model} | mkt_open_diff: {mkt_open_diff:.6f} | "
        
        pair_order_obj._log_message(main_case=1, sub_case=2, msg=msg_)

        ##
        if remaining_qty1 > 0:
            tick_round = self.symbol_info_dict[pair_symbol_info.symbol1]["tick_round"]
            aggression = pair_order_obj.order_params_obj.leg1_aggression
            leg1_order_id = self._build_send_limit_order(pair_order_obj.order_params_obj.leg1_info, qty=remaining_qty1, limit_price=leg1_price, best_bid=pair_symbol_info.price_info1.bid0, 
                                                        best_ask=pair_symbol_info.price_info1.ask0, tick_size=pair_symbol_info.symbol1_tick, side=pair_order_obj.side1, aggression=aggression, tick_round=tick_round)
        
            pair_order_obj.sent_order_id_leg1 = leg1_order_id
            msg_ = "Leg1 order id: {}".format(leg1_order_id)
            pair_order_obj._log_message(main_case=1, sub_case=3, msg=msg_)

        else:
            msg_ = "Leg1 order is already completed"
            pair_order_obj._log_message(main_case=1, sub_case=4, msg=msg_)
            pair_order_obj.curr_state_leg1 = ThreadOrderState.ORDER_COMPLETED
            pair_order_obj.filled_qty1 = pair_order_obj.sent_qty1

        if remaining_qty2 > 0:
            tick_round = self.symbol_info_dict[pair_symbol_info.symbol2]["tick_round"]
            aggression = pair_order_obj.order_params_obj.leg2_aggression
            leg2_order_id = self._build_send_limit_order(pair_order_obj.order_params_obj.leg2_info, qty=remaining_qty2, limit_price=leg2_price, best_bid=pair_symbol_info.price_info2.bid0, 
                                                        best_ask=pair_symbol_info.price_info2.ask0, tick_size=pair_symbol_info.symbol2_tick, side=pair_order_obj.side2, aggression=aggression, tick_round=tick_round)
            
            pair_order_obj.sent_order_id_leg2 = leg2_order_id
            msg_ = "Leg2 order id: {}".format(leg2_order_id)
            pair_order_obj._log_message(main_case=1, sub_case=4, msg=msg_)
        
        else:
            msg_ = "Leg2 order is already completed"
            pair_order_obj._log_message(main_case=1, sub_case=5, msg=msg_)
            
            pair_order_obj.curr_state_leg2 = ThreadOrderState.ORDER_COMPLETED
            pair_order_obj.filled_qty2 = pair_order_obj.sent_qty2

        ##
        if remaining_qty2 > 0 or remaining_qty1 > 0:
            pair_order_obj.curr_state = ThreadOrderState.ORDER_SENT
        
        elif remaining_qty1 == 0 and remaining_qty2 == 0:
            pair_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED

        else:
            pair_order_obj.curr_state = ThreadOrderState.ORDER_AGGRESSIVE_QUOTE
            pair_order_obj.ts_init_aggressive_quote()
            msg_ = "Since 1 or both order are completed, chaning to aggressive state"
            pair_order_obj._log_message(main_case=1, sub_case=5, msg=msg_)

        ## VERY IMPORTANT
        pair_order_obj.ts_update_init_placed()
        
    ##
    def _build_send_limit_order(self, leg_info, qty, limit_price, best_bid, best_ask, tick_size, side, aggression, tick_round):
        order_id = str(time.time_ns())[-12:]
        limit_price = limit_price_check(limit_price=limit_price, best_bid=best_bid, best_ask=best_ask, tick_size=tick_size, side=side, aggression=aggression, tick_round=tick_round)
        # limit_price = round_to_increment(limit_price, tick_size)
        self.trading_application.limit_order(order_id, leg_info, limit_price=limit_price, qty=qty)
        return order_id


    def _leg_order_sent(self, pair_order_obj: PAIR_THREAD_ORDERS, leg_num: int):
        pair_symbol_info = self._fetch_pair_symbols_info(pair_order_obj)
        send_new_limit_order = False

        if leg_num == 1:
            if pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_COMPLETED:
                msg_ = "Leg1 order is already completed"
                pair_order_obj._log_message(main_case=2, sub_case=1, msg=msg_)
                return

            sent_order_id = pair_order_obj.sent_order_id_leg1
            msg_ = "Leg1 order id: {}".format(sent_order_id)
            pair_order_obj._log_message(main_case=2, sub_case=2, msg=msg_)
        else:
            if pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_COMPLETED:
                msg_ = "Leg2 order is already completed"
                pair_order_obj._log_message(main_case=2, sub_case=3, msg=msg_)
                return

            sent_order_id = pair_order_obj.sent_order_id_leg2
            msg_ = "Leg2 order id: {}".format(sent_order_id)
            pair_order_obj._log_message(main_case=2, sub_case=4, msg=msg_)

        order_info_obj = None
        if sent_order_id in self._order_update_dict:
            order_info_obj = copy.copy(self._order_update_dict[sent_order_id])

        ##
        leg_state = None
        if order_info_obj:
            if order_info_obj.raw_order_status in [OrderStatusState.OPEN]:
                msg_ = f"Leg {leg_num} order is open"
                pair_order_obj._log_message(main_case=2, sub_case=5, msg=msg_)
                leg_state = ThreadOrderState.ORDER_PLACED
            
            elif order_info_obj.raw_order_status in [OrderStatusState.CLOSED]:
                msg_ = f"Leg {leg_num} order is completed"
                pair_order_obj._log_message(main_case=2, sub_case=6, msg=msg_)
                leg_state = ThreadOrderState.ORDER_COMPLETED
            
            elif order_info_obj.raw_order_status in [OrderStatusState.CANCELLED, OrderStatusState.REJECTED, OrderStatusState.ERROR]:
                if time.time() - pair_order_obj.last_touch_time > configObject.request_timeout_config['place_order']:
                    msg_ = f"Retrying Leg {leg_num} order"
                    pair_order_obj._log_message(main_case=2, sub_case=6, msg=msg_)
                    if (pair_order_obj.retry_count*2) <  configObject.max_retry_config["place_order"]["max_retry"]: # Since 2 legs, so retry limit should be twice as well
                        pair_order_obj.retry_count += 1
                        send_new_limit_order = True
                        pair_order_obj.ts_retry_place()
                    
                    else:
                        msg_ = f"Retry limit exceeded. Leg {leg_num} order is stale"
                        pair_order_obj._log_message(main_case=2, sub_case=7, msg=msg_)
                        pair_order_obj.curr_state = ThreadOrderState.ORDER_STALE
            
            ##
            if leg_state is not None:
                if leg_num == 1:
                    pair_order_obj.curr_state_leg1 = leg_state
                else:
                    pair_order_obj.curr_state_leg2 = leg_state
        
        else:
            if (time.time() - pair_order_obj.last_touch_time) > configObject.request_timeout_config['place_order']:
                if (pair_order_obj.retry_count*2) <  configObject.max_retry_config["place_order"]["max_retry"]: # Since 2 legs, so retry limit should be twice as well
                    msg_ = f"Retrying Leg {leg_num} order"; configObject.masterlog.get_logger(f"fix_{pair_order_obj.child_trading_model}", "info")(msg_)
                    pair_order_obj.retry_count += 1
                    send_new_limit_order = True
                    pair_order_obj.ts_retry_place()

                else:
                    msg_ = f"Retry limit exceeded. Leg {leg_num} order is stale"; configObject.masterlog.get_logger(f"fix_{pair_order_obj.child_trading_model}", "info")(msg_)
                    pair_order_obj.curr_state = ThreadOrderState.ORDER_STALE
            
            elif (time.time() - pair_order_obj.redis_time) > REDIS_CHECK_INTERVAL:
                self.trading_application.get_order_details_redis(sent_order_id)
                pair_order_obj.ts_redis_time()
        
        if send_new_limit_order:
            if leg_num == 1:
                leg1_price = self._get_leg1_price(pair_order_obj, pair_symbol_info, pair_order_obj.limit_ratio)
                aggression = pair_order_obj.order_params_obj.leg1_aggression
                tick_round = self.symbol_info_dict[pair_symbol_info.symbol1]["tick_round"]
                pair_order_obj.leg1_sent_limit_price = leg1_price
                best_bid, best_ask = pair_symbol_info.price_info1.bid0, pair_symbol_info.price_info1.ask0

                msg_ = f"Leg1 order is being retried. New limit price: {leg1_price} and qty: {pair_order_obj.sent_qty1} and aggression: {aggression} Limit Price: {pair_order_obj.leg1_sent_limit_price} and side: {pair_order_obj.side1} Best Bid: {best_bid} and Best Ask: {best_ask}"
                configObject.masterlog.get_logger(f"fix_{pair_order_obj.child_trading_model}", "info")(msg_)

                order_id = self._build_send_limit_order(pair_order_obj.order_params_obj.leg1_info, 
                                                        qty=pair_order_obj.sent_qty1, limit_price=pair_order_obj.leg1_sent_limit_price, 
                                                        best_bid=best_bid, best_ask=best_ask, 
                                                        tick_size=pair_symbol_info.symbol1_tick, side=pair_order_obj.side1, aggression=aggression, tick_round=tick_round)
                ##
                pair_order_obj.sent_order_id_leg1 = order_id
                pair_order_obj.leg1_sent_limit_price = leg1_price
                        
            elif leg_num == 2:
                leg2_price = self._get_leg2_price(pair_order_obj, pair_symbol_info, pair_order_obj.limit_ratio)
                pair_order_obj.leg2_sent_limit_price = leg2_price
                aggression = pair_order_obj.order_params_obj.leg2_aggression
                tick_round = self.symbol_info_dict[pair_symbol_info.symbol2]["tick_round"]
                best_bid, best_ask = pair_symbol_info.price_info2.bid0, pair_symbol_info.price_info2.ask0

                msg_ = f"Leg2 order is being retried. New limit price: {leg2_price} and qty: {pair_order_obj.sent_qty2} and aggression: {aggression} Limit Price: {pair_order_obj.leg2_sent_limit_price} and side: {pair_order_obj.side2} Best Bid: {best_bid} and Best Ask: {best_ask}"
                configObject.masterlog.get_logger(f"fix_{pair_order_obj.child_trading_model}", "info")(msg_)

                order_id = self._build_send_limit_order(pair_order_obj.order_params_obj.leg2_info, 
                                                        qty=pair_order_obj.sent_qty2, limit_price=pair_order_obj.leg2_sent_limit_price, 
                                                        best_bid=best_bid, best_ask=best_ask, 
                                                        tick_size=pair_symbol_info.symbol2_tick, side=pair_order_obj.side2, aggression=aggression, tick_round=tick_round)
                ##
                pair_order_obj.sent_order_id_leg2 = order_id
                pair_order_obj.leg2_sent_limit_price = leg2_price


    def order_sent(self, pair_order_obj: PAIR_THREAD_ORDERS):
        if pair_order_obj.curr_state_leg1 not in [ThreadOrderState.ORDER_PLACED, ThreadOrderState.ORDER_COMPLETED, ThreadOrderState.ORDER_STALE]:
            self._leg_order_sent(pair_order_obj, leg_num=1)
        
        if pair_order_obj.curr_state_leg2 not in [ThreadOrderState.ORDER_PLACED, ThreadOrderState.ORDER_COMPLETED, ThreadOrderState.ORDER_STALE]:
            self._leg_order_sent(pair_order_obj, leg_num=2)

        if pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_PLACED and pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_PLACED:
            msg_ = "Both orders are placed"; pair_order_obj._log_message(main_case=2, sub_case=7, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_PLACED
            pair_order_obj.last_touch_time = time.time()
        
        elif pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_COMPLETED and pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_COMPLETED:
            msg_ = "Both orders are completed"; pair_order_obj._log_message(main_case=2, sub_case=8, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
            pair_order_obj.last_touch_time = time.time()
        
        elif pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_PLACED and pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_COMPLETED:
            msg_ = "Leg1 order is placed and leg2 order is completed"; pair_order_obj._log_message(main_case=2, sub_case=9, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_AGGRESSIVE_QUOTE
            pair_order_obj.ts_init_aggressive_quote()

        elif pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_COMPLETED and pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_PLACED:
            msg_ = "Leg1 order is completed and leg2 order is placed"; pair_order_obj._log_message(main_case=2, sub_case=10, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_AGGRESSIVE_QUOTE
            pair_order_obj.ts_init_aggressive_quote()

        elif pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_STALE or pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_STALE:
            msg_ = "One of the order is stale"; pair_order_obj._log_message(main_case=2, sub_case=11, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_STALE
            pair_order_obj.last_touch_time = time.time()
    
    def __send_cancel_order(self, order_id):
        self.trading_application.send_cancel_order(order_id)
    
    def __build_send_modify_order_pairs(self, pair_order_obj: PAIR_THREAD_ORDERS, order_id, qty, limit_price, order_type: OrderType, leg_num, tif=None):
        source_ = pair_order_obj.order_params_obj.child_trading_model
        req_type = ZmqServerReqMsgType.MODIFY_ORDER
        account = pair_order_obj.order_params_obj.account

        modify_status = self._modify_order_status_dict.get(order_id, 1)
        if modify_status:
            if leg_num == 1:
                pair_order_obj.curr_state_leg1 = ThreadOrderState.ORDER_MODIFIED_SENT
            else:
                pair_order_obj.curr_state_leg2 = ThreadOrderState.ORDER_MODIFIED_SENT

            mdf_ord_obj = MofifyOrderRequestMsg(source=source_, req_type=req_type, order_id=order_id, child_trading_model=source_, 
                                                side=pair_order_obj.side1, order_type=order_type, account=account, new_qty=qty, new_price=limit_price, tif=tif)
            
            ##
            self.trading_application.modify_order(mdf_ord_obj)
        
        elif modify_status == 0:
            pair_symbol_info = self._fetch_pair_symbols_info(pair_order_obj)

            ## Build a new limit order. Cancel the old order and send a new one.
            if leg_num == 1:
                msg_ = f"Leg1 Order modified Reject, sending new order"; pair_order_obj._log_message(main_case=3, sub_case=51, msg=msg_)

                best_bid, best_ask = pair_symbol_info.price_info1.bid0, pair_symbol_info.price_info1.ask0
                aggression = pair_order_obj.order_params_obj.leg1_aggression
                tick_round = self.symbol_info_dict[pair_symbol_info.symbol1]["tick_round"]

                leg1_remaining_qty = pair_order_obj.sent_qty1 - pair_order_obj.filled_qty1
                if abs(leg1_remaining_qty) > 0:
                    self.__send_cancel_order(pair_order_obj.sent_order_id_leg1)

                    order_id = self._build_send_limit_order(pair_order_obj.order_params_obj.leg1_info, 
                                                            qty=leg1_remaining_qty, limit_price=limit_price, 
                                                            best_bid=best_bid, best_ask=best_ask, 
                                                            tick_size=pair_symbol_info.symbol1_tick, side=pair_order_obj.side1, 
                                                            aggression=aggression, tick_round=tick_round)
                    
                    ##
                    pair_order_obj.sent_order_id_leg1 = order_id
        
            elif leg_num == 2:
                msg_ = f"Leg2 Order modified Reject, sending new order"; pair_order_obj._log_message(main_case=3, sub_case=52, msg=msg_)

                best_bid, best_ask = pair_symbol_info.price_info2.bid0, pair_symbol_info.price_info2.ask0
                aggression = pair_order_obj.order_params_obj.leg2_aggression
                tick_round = self.symbol_info_dict[pair_symbol_info.symbol2]["tick_round"]

                leg2_remaining_qty = pair_order_obj.sent_qty2 - pair_order_obj.filled_qty2
                if abs(leg2_remaining_qty) > 0:
                    self.__send_cancel_order(pair_order_obj.sent_order_id_leg2)
                    
                    order_id = self._build_send_limit_order(pair_order_obj.order_params_obj.leg2_info, 
                                                            qty=leg2_remaining_qty, limit_price=limit_price, 
                                                            best_bid=best_bid, best_ask=best_ask, 
                                                            tick_size=pair_symbol_info.symbol2_tick, side=pair_order_obj.side2, 
                                                            aggression=aggression, tick_round=tick_round)
                    
                    ##
                    pair_order_obj.sent_order_id_leg2 = order_id

                    

    ##
    def _order_modify(self, pair_order_obj: PAIR_THREAD_ORDERS, leg_num: int, symbol_info: SymbolInfo):
        """This function is used to modify the order price of the leg which is not filled."""
        limit_ratio = pair_order_obj.limit_ratio

        if leg_num == 1:
            leg1_tick_round = self.symbol_info_dict[symbol_info.symbol1]["tick_round"]
            leg1_limit_price = self._get_leg1_price(pair_order_obj, symbol_info, limit_ratio)
            leg1_limit_price = limit_price_check(limit_price=leg1_limit_price, best_bid=symbol_info.price_info1.bid0, best_ask=symbol_info.price_info1.ask0,
                                                tick_size=symbol_info.symbol1_tick, side=pair_order_obj.side1, aggression=pair_order_obj.order_params_obj.leg1_aggression, tick_round=leg1_tick_round)
            
            # leg1_limit_price = round_to_increment(leg1_limit_price, symbol_info.symbol1_tick)

            if leg1_limit_price != pair_order_obj.leg1_sent_limit_price:
                msg_ = f"Modifying Leg1 order price to {leg1_limit_price}"; pair_order_obj._log_message(main_case=3, sub_case=1, msg=msg_)
                pair_order_obj.leg1_sent_limit_price = leg1_limit_price
                self.__build_send_modify_order_pairs(pair_order_obj, order_id=pair_order_obj.sent_order_id_leg1, qty=pair_order_obj.sent_qty1, limit_price=leg1_limit_price, 
                                                     order_type=OrderType.LIMIT, leg_num=1)

            else:
                msg_ = f"Leg1 order price is already set to {leg1_limit_price}"; pair_order_obj._log_message(main_case=3, sub_case=1, msg=msg_)


        elif leg_num == 2:
            leg2_tick_round = self.symbol_info_dict[symbol_info.symbol2]["tick_round"]
            leg2_limit_price = self._get_leg2_price(pair_order_obj, symbol_info, limit_ratio)
            leg2_limit_price = limit_price_check(limit_price=leg2_limit_price, best_bid=symbol_info.price_info2.bid0, best_ask=symbol_info.price_info2.ask0,
                                                tick_size=symbol_info.symbol2_tick, side=pair_order_obj.side2, aggression=pair_order_obj.order_params_obj.leg2_aggression, tick_round=leg2_tick_round)
            
            # leg2_limit_price = round_to_increment(leg2_limit_price, symbol_info.symbol2_tick)

            if leg2_limit_price != pair_order_obj.leg2_sent_limit_price:
                msg_ = f"Modifying Leg2 order price to {leg2_limit_price}"; pair_order_obj._log_message(main_case=3, sub_case=2, msg=msg_)
                pair_order_obj.leg2_sent_limit_price = leg2_limit_price
                self.__build_send_modify_order_pairs(pair_order_obj, order_id=pair_order_obj.sent_order_id_leg2, qty=pair_order_obj.sent_qty2, limit_price=leg2_limit_price, 
                                                     order_type=OrderType.LIMIT, leg_num=2)
            
            else:
                msg_ = f"Leg2 order price is already set to {leg2_limit_price}"; pair_order_obj._log_message(main_case=3, sub_case=2, msg=msg_)



    def order_placed_modified(self, pair_order_obj: PAIR_THREAD_ORDERS):
        ##
        sent_order_id_leg1 = pair_order_obj.sent_order_id_leg1
        if sent_order_id_leg1 in self._order_update_dict:
            order_info_obj_leg1 = self._order_update_dict[sent_order_id_leg1]

        ##
        sent_order_id_leg2 = pair_order_obj.sent_order_id_leg2
        if sent_order_id_leg2 in self._order_update_dict:
            order_info_obj_leg2 = self._order_update_dict[sent_order_id_leg2]
                
        ##
        if order_info_obj_leg1.raw_order_status in [OrderStatusState.CLOSED]:
            pair_order_obj.curr_state_leg1 = ThreadOrderState.ORDER_COMPLETED
            msg_ = "Leg1 order is completed"; pair_order_obj._log_message(main_case=3, sub_case=3, msg=msg_)
        
        if order_info_obj_leg2.raw_order_status in [OrderStatusState.CLOSED]:
            pair_order_obj.curr_state_leg2 = ThreadOrderState.ORDER_COMPLETED
            msg_ = "Leg2 order is completed"; pair_order_obj._log_message(main_case=3, sub_case=4, msg=msg_)
        

        ## LEG1 AND LEG2 FILLED QTY
        leg1_filled_qty = pair_order_obj.filled_qty1
        leg2_filled_qty = pair_order_obj.filled_qty2
        if pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_COMPLETED and pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_COMPLETED:
            msg_ = "Both orders are completed"; pair_order_obj._log_message(main_case=3, sub_case=5, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
            return
        
        elif leg1_filled_qty > 0 or leg2_filled_qty > 0:
            msg_ = f"One of the order is filled/partially filled. Leg1 Filled Qty: {leg1_filled_qty}, Leg2 Filled Qty: {leg2_filled_qty}"
            pair_order_obj._log_message(main_case=3, sub_case=6, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_AGGRESSIVE_QUOTE
            pair_order_obj.ts_init_aggressive_quote()
            return

        run_checks = False
        if pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_PLACED and pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_PLACED:
            run_checks = True
        
        elif pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_PLACED and pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_COMPLETED:
            msg_ = f"Leg1 order is placed and leg2 order is completed"; pair_order_obj._log_message(main_case=3, sub_case=7, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_AGGRESSIVE_QUOTE
            pair_order_obj.ts_init_aggressive_quote()
            return

        elif pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_COMPLETED and pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_PLACED:
            msg_ = f"Leg1 order is completed and leg2 order is placed"; pair_order_obj._log_message(main_case=3, sub_case=8, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_AGGRESSIVE_QUOTE
            pair_order_obj.ts_init_aggressive_quote()
            return

        elif pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_MODIFIED_SUCCESS and pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_MODIFIED_SUCCESS:
            msg_ = f"Both orders are modified successfully"; pair_order_obj._log_message(main_case=3, sub_case=9, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_PLACED
            run_checks = True
        
        ## In case of partial fill in any of the leg, we will go aggressive
        elif pair_order_obj.filled_qty1 > 0 or pair_order_obj.filled_qty2 > 0:
            msg_ = f"One of the order is partially filled. Leg1 Filled Qty: {pair_order_obj.filled_qty1}, Leg2 Filled Qty: {pair_order_obj.filled_qty2}"
            pair_order_obj._log_message(main_case=3, sub_case=10, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_AGGRESSIVE_QUOTE
            pair_order_obj.ts_init_aggressive_quote()
            return
        
        ##
        if run_checks: # BOTH ARE IN PLACED STATE WITH NO FILLS
            pair_symbol_info = self._fetch_pair_symbols_info(pair_order_obj)
            current_ratio = get_current_ratio(pair_symbol_info.price_info1, pair_symbol_info.price_info2)

            if (time.time() - pair_order_obj.init_time) > pair_order_obj.order_params_obj.max_timeout:
                msg_ = "Max timeout reached. Changing to aggressive quote state"; pair_order_obj._log_message(main_case=3, sub_case=12, msg=msg_)
                pair_order_obj.curr_state = ThreadOrderState.ORDER_AGGRESSIVE_QUOTE
                pair_order_obj.ts_init_aggressive_quote()

            elif pair_order_obj.order_params_obj.side1 == SideEnum.SELL and (current_ratio < ((1-pair_order_obj.order_params_obj.max_mvnt)*pair_order_obj.signal_ratio)):
                msg_ = "Current ratio max_mvnt check. Changing to aggressive quote state"; pair_order_obj._log_message(main_case=3, sub_case=12, msg=msg_)
                pair_order_obj.curr_state = ThreadOrderState.ORDER_AGGRESSIVE_QUOTE
                pair_order_obj.ts_init_aggressive_quote()
            
            elif pair_order_obj.order_params_obj.side1 == SideEnum.BUY and (current_ratio > ((1+pair_order_obj.order_params_obj.max_mvnt)*pair_order_obj.signal_ratio)):
                msg_ = "Current ratio max_mvnt check. Changing to aggressive quote state"; pair_order_obj._log_message(main_case=3, sub_case=13, msg=msg_)
                pair_order_obj.curr_state = ThreadOrderState.ORDER_AGGRESSIVE_QUOTE
                pair_order_obj.ts_init_aggressive_quote()
            
            elif (time.time() - pair_order_obj.chunk_time) > pair_order_obj.order_params_obj.chunk_seconds:
                ltp_ratio = get_current_ratio(pair_symbol_info.price_info1, pair_symbol_info.price_info2)
                current_ratio = self._get_limit_ratio_below(side=pair_order_obj.side1, ratio=ltp_ratio, pair_order_obj=pair_order_obj)
                
                pair_order_obj.ts_chunk_update()
                if pair_order_obj.side1 == SideEnum.BUY:
                    if current_ratio < pair_order_obj.limit_ratio:
                        msg_ = "Current ratio: %.5f < Limit Ratio: %.5f. Not modifying order" % (current_ratio, pair_order_obj.limit_ratio)
                        pair_order_obj._log_message(main_case=3, sub_case=14, msg=msg_)
                        return
                
                elif pair_order_obj.side1 == SideEnum.SELL:
                    if current_ratio > pair_order_obj.limit_ratio:
                        msg_ = "Current ratio: %.5f > Limit Ratio: %.5f. Not modifying order" % (current_ratio, pair_order_obj.limit_ratio)
                        pair_order_obj._log_message(main_case=3, sub_case=15, msg=msg_)
                        return

                ##
                pair_order_obj.limit_ratio = current_ratio
                leg1_price = self._get_leg1_price(pair_order_obj, pair_symbol_info, current_ratio)
                leg1_tick_round = self.symbol_info_dict[pair_symbol_info.symbol1]["tick_round"]
                leg1_price = limit_price_check(limit_price=leg1_price, best_bid=pair_symbol_info.price_info1.bid0, best_ask=pair_symbol_info.price_info1.ask0,
                                                tick_size=pair_symbol_info.symbol1_tick, side=pair_order_obj.side1, aggression=pair_order_obj.order_params_obj.leg1_aggression, tick_round=leg1_tick_round)
                
                # leg1_price = round_to_increment(leg1_price, pair_symbol_info.symbol1_tick)

                ##
                leg2_price = self._get_leg2_price(pair_order_obj, pair_symbol_info, current_ratio)
                leg2_tick_round = self.symbol_info_dict[pair_symbol_info.symbol2]["tick_round"]
                leg2_price = limit_price_check(limit_price=leg2_price, best_bid=pair_symbol_info.price_info2.bid0, best_ask=pair_symbol_info.price_info2.ask0,
                                                tick_size=pair_symbol_info.symbol2_tick, side=pair_order_obj.side2, aggression=pair_order_obj.order_params_obj.leg2_aggression, tick_round=leg2_tick_round)
                
                # leg2_price = round_to_increment(leg2_price, pair_symbol_info.symbol2_tick)

                msg_ = f"Chunk time reached. Leg1 Price: {leg1_price}, Leg2 Price: {leg2_price}, Limit Ratio: {current_ratio}"
                pair_order_obj._log_message(main_case=3, sub_case=16, msg=msg_)

                ##
                if leg1_price != pair_order_obj.leg1_sent_limit_price:
                    pair_order_obj.leg1_sent_limit_price = leg1_price
                    self.__build_send_modify_order_pairs(pair_order_obj, order_id=pair_order_obj.sent_order_id_leg1, qty=pair_order_obj.sent_qty1, limit_price=leg1_price, 
                                                         order_type=OrderType.LIMIT, leg_num=1)
                
                ##
                if leg2_price != pair_order_obj.leg2_sent_limit_price:
                    pair_order_obj.leg2_sent_limit_price = leg2_price
                    self.__build_send_modify_order_pairs(pair_order_obj, order_id=pair_order_obj.sent_order_id_leg2, qty=pair_order_obj.sent_qty2, limit_price=leg2_price, 
                                                         order_type=OrderType.LIMIT, leg_num=2)
                    
                ##
                pair_order_obj.curr_state = ThreadOrderState.ORDER_MODIFIED_SENT
                pair_order_obj.ts_chunk_update()
            
            ## Ordering is important
            elif (time.time()) - pair_order_obj.last_touch_time > pair_order_obj.order_params_obj.init_update_interval:
                """After this, we transition to ORDER_MODIFIED_SENT state. Even if both orders are not modified, they will still be in `ORDER_PLACED` state"""
                msg_ = "Last touch time reached. Modifying both orders"; pair_order_obj._log_message(main_case=3, sub_case=18, msg=msg_)
                pair_symbol_info = self._fetch_pair_symbols_info(pair_order_obj)
                self._order_modify(pair_order_obj, leg_num=1, symbol_info=pair_symbol_info)
                self._order_modify(pair_order_obj, leg_num=2, symbol_info=pair_symbol_info)
                pair_order_obj.curr_state = ThreadOrderState.ORDER_MODIFIED_SENT
                pair_order_obj.last_touch_time = time.time()
            
            else:
                msg_ = "Waiting for last touch time to reach. Current time: %.5f, Last touch time: %.5f" % (time.time(), pair_order_obj.last_touch_time)
                pair_order_obj._log_message(main_case=3, sub_case=19, msg=msg_)



    def _leg_modified_sent(self, pair_order_obj: PAIR_THREAD_ORDERS, leg_num: int):
        msg_ = f"Leg {leg_num} order modified sent"; pair_order_obj._log_message(main_case=4, sub_case=1, msg=msg_)

        modified_status = None
        pair_symbol_info = self._fetch_pair_symbols_info(pair_order_obj)
        send_new_order = None
        if leg_num == 1:
            sent_order_id = pair_order_obj.sent_order_id_leg1
        
        elif leg_num == 2:
            sent_order_id = pair_order_obj.sent_order_id_leg2

        if sent_order_id in self._modify_order_status_dict:
            modified_status = self._modify_order_status_dict[sent_order_id]

        if modified_status:
            if leg_num == 1:
                msg_ = f"Leg1 order modified status: {modified_status}"; pair_order_obj._log_message(main_case=4, sub_case=2, msg=msg_)
                pair_order_obj.curr_state_leg1 = ThreadOrderState.ORDER_MODIFIED_SUCCESS
            
            elif leg_num == 2:
                msg_ = f"Leg2 order modified status: {modified_status}"; pair_order_obj._log_message(main_case=4, sub_case=3, msg=msg_)
                pair_order_obj.curr_state_leg2 = ThreadOrderState.ORDER_MODIFIED_SUCCESS
        
        elif modified_status == 0:
            if leg_num == 1:
                msg_ = f"Leg1 order modified status: {modified_status}"; pair_order_obj._log_message(main_case=4, sub_case=4, msg=msg_)
                remaining_qty = pair_order_obj.sent_qty1 - pair_order_obj.filled_qty1
                if remaining_qty == 0:
                    pair_order_obj.curr_state_leg1 = ThreadOrderState.ORDER_COMPLETED
                    msg_ = "Leg1 Order Completed: {}".format(pair_order_obj.sent_order_id_leg1)
                    pair_order_obj._log_message(main_case=4, sub_case=5, msg=msg_)
                
                else: # Cancel and Build a new limit order
                    if (pair_order_obj.retry_count*2) <  configObject.max_retry_config["place_order"]["max_retry"]:
                        send_new_order = True
                        msg_ = f"Leg1 order modified failed. Retrying. {pair_order_obj.retry_count}"; pair_order_obj._log_message(main_case=4, sub_case=6, msg=msg_)
                    else:
                        msg_ = f"Leg1 order modified failed. Retry limit exceeded"; pair_order_obj._log_message(main_case=4, sub_case=7, msg=msg_)
                        pair_order_obj.curr_state_leg1 = ThreadOrderState.ORDER_STALE
                        pair_order_obj.last_touch_time = time.time()
            
            elif leg_num == 2:
                msg_ = f"Leg2 order modified status: {modified_status}"; pair_order_obj._log_message(main_case=4, sub_case=8, msg=msg_)
                remaining_qty = pair_order_obj.sent_qty2 - pair_order_obj.filled_qty2
                if remaining_qty == 0:
                    pair_order_obj.curr_state_leg2 = ThreadOrderState.ORDER_COMPLETED
                    msg_ = "Order Completed: {}".format(pair_order_obj.sent_order_id_leg2)
                    pair_order_obj._log_message(main_case=4, sub_case=9, msg=msg_)
        
                else: # Cancel and Build a new limit order
                    if (pair_order_obj.retry_count*2) <  configObject.max_retry_config["place_order"]["max_retry"]:
                        send_new_order = True
                        msg_ = f"Leg2 order modified failed. Retrying. {pair_order_obj.retry_count}"; configObject.masterlog.get_logger(f"fix_{pair_order_obj.child_trading_model}", "info")(msg_)
                    
                    else:
                        msg_ = f"Leg2 order modified failed. Retry limit exceeded"; configObject.masterlog.get_logger(f"fix_{pair_order_obj.child_trading_model}", "info")(msg_)
                        pair_order_obj.curr_state_leg2 = ThreadOrderState.ORDER_STALE
                        pair_order_obj.last_touch_time = time.time()
        
        elif modified_status is None:
            if leg_num == 1:
                msg_ = f"CASE 4. No modified ack received for leg1 order"; configObject.masterlog.get_logger(f"fix_{pair_order_obj.child_trading_model}", "info")(msg_)
                remaining_qty1 = pair_order_obj.sent_qty1 - pair_order_obj.filled_qty1
                if remaining_qty1 == 0:
                    pair_order_obj.curr_state_leg1 = ThreadOrderState.ORDER_COMPLETED
                
                elif (time.time() - pair_order_obj.last_touch_time) > configObject.request_timeout_config['place_order']:
                    if (pair_order_obj.retry_count*2) <  configObject.max_retry_config["place_order"]["max_retry"]:
                        send_new_order = True
                        msg_ = f"Leg1 order modified failed. Retrying. {pair_order_obj.retry_count}"; configObject.masterlog.get_logger(f"fix_{pair_order_obj.child_trading_model}", "info")(msg_)
                    else:
                        msg_ = f"Leg1 order modified failed. Retry limit exceeded"; configObject.masterlog.get_logger(f"fix_{pair_order_obj.child_trading_model}", "info")(msg_)
                        pair_order_obj.curr_state_leg1 = ThreadOrderState.ORDER_STALE
                        pair_order_obj.last_touch_time = time.time()
            
            elif leg_num == 2:
                msg_ = f"CASE 4. No modified ack received for leg2 order"; configObject.masterlog.get_logger(f"fix_{pair_order_obj.child_trading_model}", "info")(msg_)
                remaining_qty2 = pair_order_obj.sent_qty2 - pair_order_obj.filled_qty2
                if remaining_qty2 == 0:
                    pair_order_obj.curr_state_leg2 = ThreadOrderState.ORDER_COMPLETED
                
                elif (time.time() - pair_order_obj.last_touch_time) > configObject.request_timeout_config['place_order']:
                    if (pair_order_obj.retry_count*2) <  configObject.max_retry_config["place_order"]["max_retry"]:
                        send_new_order = True
                        msg_ = f"Leg2 order modified failed. Retrying. {pair_order_obj.retry_count}"; configObject.masterlog.get_logger(f"fix_{pair_order_obj.child_trading_model}", "info")(msg_)
                    else:
                        msg_ = f"Leg2 order modified failed. Retry limit exceeded"; configObject.masterlog.get_logger(f"fix_{pair_order_obj.child_trading_model}", "info")(msg_)
                        pair_order_obj.curr_state_leg2 = ThreadOrderState.ORDER_STALE
                        pair_order_obj.last_touch_time = time.time()
        
        if send_new_order:
            if leg_num == 1:
                tick_round1 = self.symbol_info_dict[pair_symbol_info.symbol1]["tick_round"]
                remaining_qty1 = pair_order_obj.sent_qty1 - pair_order_obj.filled_qty1
                leg1_price = self._get_leg1_price(pair_order_obj, pair_symbol_info, pair_order_obj.limit_ratio)
                pair_order_obj.retry_count += 1
                self.__send_cancel_order(sent_order_id)

                msg_ = f"Sending Leg1 Retry Order. Leg1 Price: {leg1_price}, Leg1 Sent Order ID: {pair_order_obj.sent_order_id_leg1}"
                configObject.masterlog.get_logger(f"fix_{pair_order_obj.child_trading_model}", "info")(msg_)

                ## Build send limit order for leg 1
                leg1_order_id = self._build_send_limit_order(pair_order_obj.order_params_obj.leg1_info, qty=remaining_qty1, limit_price=leg1_price, best_bid=pair_symbol_info.price_info1.bid0, 
                                                best_ask=pair_symbol_info.price_info1.ask0, tick_size=pair_symbol_info.symbol1_tick, side=pair_order_obj.side1, 
                                                aggression=pair_order_obj.order_params_obj.leg1_aggression, tick_round=tick_round1)

                pair_order_obj.sent_order_id_leg1 = leg1_order_id
            
            elif leg_num == 2:
                tick_round2 = self.symbol_info_dict[pair_symbol_info.symbol2]["tick_round"]
                remaining_qty2 = pair_order_obj.sent_qty2 - pair_order_obj.filled_qty2
                leg2_price = self._get_leg2_price(pair_order_obj, pair_symbol_info, pair_order_obj.limit_ratio)
                pair_order_obj.retry_count += 1
                self.__send_cancel_order(sent_order_id)

                msg_ = f"Sending Leg2 Retry Order. Leg2 Price: {leg2_price}, Leg2 Sent Order ID: {pair_order_obj.sent_order_id_leg2}"
                configObject.masterlog.get_logger(f"fix_{pair_order_obj.child_trading_model}", "info")(msg_)
                
                ## Build send limit order for leg 1
                leg2_order_id = self._build_send_limit_order(pair_order_obj.order_params_obj.leg2_info, qty=remaining_qty2, limit_price=leg2_price, best_bid=pair_symbol_info.price_info2.bid0, 
                                                best_ask=pair_symbol_info.price_info2.ask0, tick_size=pair_symbol_info.symbol2_tick, side=pair_order_obj.side2, 
                                                aggression=pair_order_obj.order_params_obj.leg2_aggression, tick_round=tick_round2)
                                                                
                pair_order_obj.sent_order_id_leg2 = leg2_order_id


    def order_modified_sent(self, pair_order_obj: PAIR_THREAD_ORDERS):
        """Only called with both the legs are in placed state and no fills."""
        ## BRK. CHECK FOR STALE OR PUT ORDERS TO STALE MODE
        msg_ = "Order modified sent"; pair_order_obj._log_message(main_case=4, sub_case=10, msg=msg_)

        if pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_MODIFIED_SENT:
            self._leg_modified_sent(pair_order_obj, leg_num=1)
        
        if pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_MODIFIED_SENT:
            self._leg_modified_sent(pair_order_obj, leg_num=2)
        
        if (pair_order_obj.curr_state_leg1  == ThreadOrderState.ORDER_COMPLETED) and (pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_COMPLETED):
            msg_ = "Both orders are completed"; pair_order_obj._log_message(main_case=4, sub_case=11, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
        
        elif (pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_STALE) or (pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_STALE):
            msg_ = "One of the order is stale"; pair_order_obj._log_message(main_case=4, sub_case=12, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_STALE
            pair_order_obj.last_touch_time = time.time()

        elif (pair_order_obj.curr_state_leg1  in [ThreadOrderState.ORDER_COMPLETED, ThreadOrderState.ORDER_PLACED]) and (pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_MODIFIED_SUCCESS):
            msg_ = "Leg1 order is completed and leg2 order is modified"; pair_order_obj._log_message(main_case=4, sub_case=13, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_PLACED
            pair_order_obj.curr_state_leg2 = ThreadOrderState.ORDER_PLACED

        elif (pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_MODIFIED_SUCCESS) and (pair_order_obj.curr_state_leg2 in [ThreadOrderState.ORDER_COMPLETED, ThreadOrderState.ORDER_PLACED]):
            msg_ = "Leg1 order is modified and leg2 order is completed"; pair_order_obj._log_message(main_case=4, sub_case=14, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_PLACED
            pair_order_obj.curr_state_leg1 = ThreadOrderState.ORDER_PLACED
        
        elif (pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_PLACED) and (pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_PLACED):
            msg_ = "Both orders are placed"; pair_order_obj._log_message(main_case=4, sub_case=15, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_PLACED

        elif (pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_MODIFIED_SUCCESS) and (pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_MODIFIED_SUCCESS):
            msg_ = "Both orders are modified"; pair_order_obj._log_message(main_case=4, sub_case=16, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_PLACED
            pair_order_obj.curr_state_leg1 = ThreadOrderState.ORDER_PLACED
            pair_order_obj.curr_state_leg2 = ThreadOrderState.ORDER_PLACED
    

    def _leg_open_check(self, pair_order_obj: PAIR_THREAD_ORDERS, leg_num: int):
        """Check if the leg is open or not"""
        if leg_num == 1:
            if pair_order_obj.curr_state_leg1 in [ThreadOrderState.ORDER_PLACED, ThreadOrderState.ORDER_MODIFIED_SENT, ThreadOrderState.ORDER_INIT]:
                return True
        
        elif leg_num == 2:
            if pair_order_obj.curr_state_leg2 in [ThreadOrderState.ORDER_PLACED, ThreadOrderState.ORDER_MODIFIED_SENT, ThreadOrderState.ORDER_INIT]:
                return True
        
        return False

    def aggressive_state(self, pair_order_obj: PAIR_THREAD_ORDERS):
        """
        Reason for aggressive state:
            1. Either Leg1 or Leg2 is partially filled
            2. Either Leg1 or Leg2 is completed and other leg is not. 
            3. Max timeout is hit.
        """
        symbol_info = self._fetch_pair_symbols_info(pair_order_obj)
        if pair_order_obj.curr_state_leg1 != ThreadOrderState.ORDER_COMPLETED:
            if pair_order_obj.sent_qty1 == pair_order_obj.filled_qty1:
                msg_ = "Leg1 order is completed"; pair_order_obj._log_message(main_case=5, sub_case=1, msg=msg_)
                pair_order_obj.curr_state_leg1 = ThreadOrderState.ORDER_COMPLETED
        
        if pair_order_obj.curr_state_leg2 != ThreadOrderState.ORDER_COMPLETED:
            if pair_order_obj.sent_qty2 == pair_order_obj.filled_qty2:
                msg_ = "Leg2 order is completed"; pair_order_obj._log_message(main_case=5, sub_case=2, msg=msg_)
                pair_order_obj.curr_state_leg2 = ThreadOrderState.ORDER_COMPLETED
        
        if pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_COMPLETED and pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_COMPLETED:
            msg_ = "Both orders are completed"; pair_order_obj._log_message(main_case=5, sub_case=3, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
            return
        
        ##
        leg1_aggresive_order = False
        leg2_aggressive_order = False
        if (time.time() - pair_order_obj.last_touch_time) > pair_order_obj.order_params_obj.max_timeout_order_update_interval:
            msg_ = "Agressive Updating Orders"; pair_order_obj._log_message(main_case=5, sub_case=4, msg=msg_)

            if pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_COMPLETED and pair_order_obj.curr_state_leg2 in [ThreadOrderState.ORDER_PLACED, ThreadOrderState.ORDER_INIT, ThreadOrderState.ORDER_MODIFIED_SENT]:
                msg_ = "Leg1 order is completed and updating Leg2"; pair_order_obj._log_message(main_case=5, sub_case=5, msg=msg_)
                leg2_aggressive_order = True
            
            elif pair_order_obj.curr_state_leg1 in [ThreadOrderState.ORDER_PLACED, ThreadOrderState.ORDER_INIT, ThreadOrderState.ORDER_MODIFIED_SENT] and pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_COMPLETED:
                msg_ = "Leg2 order is completed and updating Leg1"; pair_order_obj._log_message(main_case=5, sub_case=6, msg=msg_)
                leg1_aggresive_order = True

            elif pair_order_obj.filled_qty1 > 0 or pair_order_obj.filled_qty2 > 0:
                msg_ = "One of the order is partially filled"; pair_order_obj._log_message(main_case=5, sub_case=7, msg=msg_)
                leg1_aggresive_order = True
                leg2_aggressive_order = True

            elif pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_PLACED and pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_PLACED:
                msg_ = "Updating both legs"; pair_order_obj._log_message(main_case=5, sub_case=8, msg=msg_)
                leg1_aggresive_order = True
                leg2_aggressive_order = True

        ##
        aggressive_market = False
        if (time.time() - pair_order_obj.last_touch_time) > pair_order_obj.order_params_obj.max_timeout_end_duration:
            if (time.time() - pair_order_obj.aggressive_market_time) > PAIR_AGGRESSIVE_MARKET_ORDER_INTERVAL:
                if pair_order_obj.aggressive_market_order_count < PAIR_AGGRESSIVE_MARKET_ORDER_COUNT:
                    msg_ = "Total Timeout. Aggressive Market Orders"; pair_order_obj._log_message(main_case=5, sub_case=9, msg=msg_)
                    aggressive_market = True
                    pair_order_obj.aggressive_market_order_count += 1
                    pair_order_obj.aggressive_market_time = time.time()
                
                else:
                    msg_ = "Aggressive Market Order Count exceeded"; pair_order_obj._log_message(main_case=5, sub_case=10, msg=msg_)
                    pair_order_obj.curr_state = ThreadOrderState.ORDER_STALE
                    aggressive_market = False
            
            else:
                msg_ = "Aggressive Market Order Interval not reached"; pair_order_obj._log_message(main_case=5, sub_case=11, msg=msg_)
                aggressive_market = False

        if aggressive_market:
            ## Send market order for leg1 and leg2 for the remaining qty
            if pair_order_obj.filled_qty1 < pair_order_obj.sent_qty1:
                ## Get side of each leg
                leg1_side = pair_order_obj.order_params_obj.leg1_info.side
                tick_size = symbol_info.symbol1_tick
                quote_price = pair_order_obj.leg1_sent_limit_price
                use_floor = True
                 ## Round to increment of tick size
                quote_price = round_to_increment(quote_price, tick_size, floor=use_floor)
                pair_order_obj.leg1_sent_limit_price = quote_price # Checking if this works

                msg_ = f"Sending Leg1 Market Order. Leg1 Price: {quote_price}, Leg1 Sent Order ID: {pair_order_obj.sent_order_id_leg1}"
                pair_order_obj._log_message(main_case=5, sub_case=12, msg=msg_)

                self.__build_send_modify_order_pairs(pair_order_obj, order_id=pair_order_obj.sent_order_id_leg1, qty=pair_order_obj.sent_qty1, limit_price=quote_price, order_type=OrderType.MARKET, leg_num=1,
                                                     tif=fix.TimeInForce_IMMEDIATE_OR_CANCEL)

            if pair_order_obj.filled_qty2 < pair_order_obj.sent_qty2:
                ## Get side of each leg
                leg2_side = pair_order_obj.order_params_obj.leg2_info.side
                tick_size = symbol_info.symbol2_tick
                quote_price = pair_order_obj.leg2_sent_limit_price
                use_floor = True

                 ## Round to increment of tick size
                quote_price = round_to_increment(quote_price, tick_size, floor=use_floor)
                pair_order_obj.leg2_sent_limit_price = quote_price

                msg_ = f"Sending Leg2 Market Order. Leg2 Price: {quote_price}, Leg2 Sent Order ID: {pair_order_obj.sent_order_id_leg2}"
                pair_order_obj._log_message(main_case=5, sub_case=13, msg=msg_)

                self.__build_send_modify_order_pairs(pair_order_obj, order_id=pair_order_obj.sent_order_id_leg2, qty=pair_order_obj.sent_qty2, limit_price=quote_price, order_type=OrderType.MARKET, leg_num=2,
                                                    tif=fix.TimeInForce_IMMEDIATE_OR_CANCEL)

        else:
            if leg1_aggresive_order:
                leg1_bid0, leg1_ask0 = symbol_info.price_info1.bid0, symbol_info.price_info1.ask0
                tick_size_leg1 = symbol_info.symbol1_tick
                leg1_price = quote_price_aggresion(side=pair_order_obj.side1, best_bid=leg1_bid0, best_ask=leg1_ask0, tick_size=tick_size_leg1, aggression=pair_order_obj.order_params_obj.leg1_aggression)
                leg1_tick_round = self.symbol_info_dict[pair_order_obj.symbol1]["tick_round"]

                leg1_price = limit_price_check(limit_price=leg1_price, best_bid=leg1_bid0, best_ask=leg1_ask0, tick_size=tick_size_leg1, side=pair_order_obj.side1, 
                                               aggression=pair_order_obj.order_params_obj.leg1_aggression, tick_round=leg1_tick_round)
                
                # leg1_price = round_to_increment(leg1_price, symbol_info.symbol1_tick)

                if leg1_price != pair_order_obj.leg1_sent_limit_price:
                    msg_ = f"Modifying Leg1 order price to {leg1_price}"; pair_order_obj._log_message(main_case=5, sub_case=14, msg=msg_)
                    self.__build_send_modify_order_pairs(pair_order_obj, order_id=pair_order_obj.sent_order_id_leg1, qty=pair_order_obj.sent_qty1, limit_price=leg1_price, order_type=OrderType.LIMIT, 
                                                         leg_num=1)
                    pair_order_obj.leg1_sent_limit_price = leg1_price
                
                else:
                    msg_ = f"Leg2 order price is same as previous modified price. Not modifying order"
                    pair_order_obj._log_message(main_case=5, sub_case=15, msg=msg_)
                
                ##
                pair_order_obj.last_touch_time = time.time()
            
            if leg2_aggressive_order:
                leg2_bid0, leg2_ask0 = symbol_info.price_info2.bid0, symbol_info.price_info2.ask0
                tick_size_leg2 = symbol_info.symbol2_tick
                leg2_price = quote_price_aggresion(side=pair_order_obj.side2, best_bid=leg2_bid0, best_ask=leg2_ask0, tick_size=tick_size_leg2, aggression=pair_order_obj.order_params_obj.leg2_aggression)
                leg2_tick_round = self.symbol_info_dict[pair_order_obj.symbol2]["tick_round"]

                leg2_price = limit_price_check(limit_price=leg2_price, best_bid=leg2_bid0, best_ask=leg2_ask0, tick_size=tick_size_leg2, side=pair_order_obj.side2, 
                                               aggression=pair_order_obj.order_params_obj.leg2_aggression, tick_round=leg2_tick_round)
                
                # leg2_price = round_to_increment(leg2_price, symbol_info.symbol2_tick)

                if leg2_price != pair_order_obj.leg2_sent_limit_price:
                    msg_ = f"Modifying Leg2 order price to {leg2_price}"; pair_order_obj._log_message(main_case=5, sub_case=16, msg=msg_)
                    self.__build_send_modify_order_pairs(pair_order_obj, order_id=pair_order_obj.sent_order_id_leg2, qty=pair_order_obj.sent_qty2, limit_price=leg2_price, order_type=OrderType.LIMIT, 
                                                        leg_num=2)
                    pair_order_obj.leg2_sent_limit_price = leg2_price
                
                else:
                    msg_ = f"Leg2 order price is same as previous modified price. Not modifying order"
                    pair_order_obj._log_message(main_case=5, sub_case=17, msg=msg_)
                
                ##
                pair_order_obj.last_touch_time = time.time()

    def order_stale_state(self, pair_order_obj: PAIR_THREAD_ORDERS):
        ## Cancel both leg1 and leg 2 order
        msg_ = f"Order Stale State. Leg1 ID: {pair_order_obj.sent_order_id_leg1}, Leg2 ID: {pair_order_obj.sent_order_id_leg2}. Please check and take action accordingly"
        configObject.masterlog.get_logger(f"fix_{pair_order_obj.child_trading_model}", "critical")(msg_)

        if pair_order_obj.sent_order_id_leg1 is not None:
            msg_ = f"Canceling Leg1 order. Order ID: {pair_order_obj.sent_order_id_leg1}"; pair_order_obj._log_message(main_case=6, sub_case=1, msg=msg_)
            self.__send_cancel_order(pair_order_obj.sent_order_id_leg1)
        
        if pair_order_obj.sent_order_id_leg2 is not None:
            msg_ = f"Canceling Leg2 order. Order ID: {pair_order_obj.sent_order_id_leg2}"; pair_order_obj._log_message(main_case=6, sub_case=2, msg=msg_)
            self.__send_cancel_order(pair_order_obj.sent_order_id_leg2)
            
            
    def check_tp_hit(self, pair_order_obj: PAIR_THREAD_ORDERS):
        pair_symbol_info = self._fetch_pair_symbols_info(pair_order_obj)
        ba_mid_ratio = get_current_ratio(pair_symbol_info.price_info1, pair_symbol_info.price_info2)

        tp_hit = False
        if pair_order_obj.side1 == SideEnum.BUY:
            if ba_mid_ratio < pair_order_obj.signal_ratio:
                tp_hit = True
        
        elif pair_order_obj.side1 == SideEnum.SELL:
            if ba_mid_ratio > pair_order_obj.signal_ratio:
                tp_hit = True

        if tp_hit:
            pair_order_obj._init_states(state=ThreadOrderState.ORDER_INIT)
            pair_order_obj._init_all_timers()

            msg_ = f"LIMIT Hit. Current Ratio: {ba_mid_ratio}, Signal Ratio: {pair_order_obj.signal_ratio}"
            pair_order_obj._log_message(main_case=7, sub_case=1, msg=msg_)


    def check_sl_hit(self, pair_order_obj: PAIR_THREAD_ORDERS):
        pair_symbol_info = self._fetch_pair_symbols_info(pair_order_obj)
        ba_mid_ratio = get_current_ratio(pair_symbol_info.price_info1, pair_symbol_info.price_info2)

        sl_hit = False
        if pair_order_obj.side1 == SideEnum.BUY:
            if ba_mid_ratio > pair_order_obj.signal_ratio:
                sl_hit = True

        elif pair_order_obj.side1 == SideEnum.SELL:
            if ba_mid_ratio < pair_order_obj.signal_ratio:
                sl_hit = True

        if sl_hit:
            pair_order_obj._init_states(state=ThreadOrderState.ORDER_INIT)
            pair_order_obj._init_all_timers()

            msg_ = f"SL Hit. Current Ratio: {ba_mid_ratio}, Signal Ratio: {pair_order_obj.signal_ratio}"
            pair_order_obj._log_message(main_case=8, sub_case=1, msg=msg_)


    def modify_order_pair_client(self, pair_order_obj: PAIR_THREAD_ORDERS, modify_req_obj: MofifyOrderRequestMsgMleg):
        if pair_order_obj.curr_state in [ThreadOrderState.ORDER_SL_CHECK, ThreadOrderState.ORDER_TP_CHECK]:
            msg_ = f"Order is in SL/TP check state. Modifying order.: {pair_order_obj.curr_state}. {modify_req_obj}"
            pair_order_obj._log_message(main_case=12, sub_case=1, msg=msg_)

            if modify_req_obj.new_price is not None and pair_order_obj.curr_state == ThreadOrderState.ORDER_TP_CHECK:
                pair_order_obj.signal_ratio = modify_req_obj.new_price
                msg_ = f"Modifying order. New Price: {modify_req_obj.new_price}. \n PAIR OBJECT: {modify_req_obj}"
                pair_order_obj._log_message(main_case=12, sub_case=2, msg=msg_)

            elif modify_req_obj.stop_px is not None and pair_order_obj.curr_state == ThreadOrderState.ORDER_SL_CHECK:
                pair_order_obj.signal_ratio = modify_req_obj.stop_px
                msg_ = f"Modifying order. New Price: {modify_req_obj.stop_px}. \n PAIR OBJECT: {modify_req_obj}"
                pair_order_obj._log_message(main_case=12, sub_case=3, msg=msg_)
            
            else:
                msg_ = f"Invalid modify request. modify_req_obj: {modify_req_obj}. \n PAIR OBJECT: {pair_order_obj}"
                pair_order_obj._log_message(main_case=12, sub_case=4, msg=msg_)

        else:
            msg_ = f"Can not modify order. Current state: {pair_order_obj.curr_state}"
            pair_order_obj._log_message(main_case=12, sub_case=5, msg=msg_)


    def cancel_order_pair_client(self, pair_order_obj: PAIR_THREAD_ORDERS):
        """
        Cancel order from client.
        """
        msg_ = f"Cancel order from client. Leg1 ID: {pair_order_obj.sent_order_id_leg1}, Leg2 ID: {pair_order_obj.sent_order_id_leg2}"
        pair_order_obj._log_message(main_case=9, sub_case=1, msg=msg_)
        
        ##
        """
        ORDER_MODIFIED_SENT
        ORDER_PLACED
        ORDER_SENT
        ORDER_SL_CHECK
        ORDER_TP_CHECK
        """
        send_cancel_order = False
        if pair_order_obj.curr_state in [ThreadOrderState.ORDER_COMPLETED, ThreadOrderState.ORDER_STALE]:
            msg_ = f"Order is already completed or stale. Cannot cancel order.: {pair_order_obj.curr_state}. {pair_order_obj}"
            pair_order_obj._log_message(main_case=9, sub_case=2, msg=msg_)
        
        elif pair_order_obj.curr_state in [ThreadOrderState.ORDER_SL_CHECK, ThreadOrderState.ORDER_TP_CHECK]:
            pair_order_obj.curr_state = ThreadOrderState.ORDER_CANCEL_CLOSE
            msg_ = f"Order is in SL/TP check state. Cannot cancel order.: {pair_order_obj.curr_state}. {pair_order_obj}"
            pair_order_obj._log_message(main_case=9, sub_case=3, msg=msg_)
        
        elif pair_order_obj.curr_state == ThreadOrderState.ORDER_AGGRESSIVE_QUOTE:
            msg_ = f"Order is in Aggressive Quote state. Cannot cancel order.: {pair_order_obj.curr_state}. {pair_order_obj}"
            pair_order_obj._log_message(main_case=9, sub_case=4, msg=msg_)
        
        elif pair_order_obj.curr_state in [ThreadOrderState.ORDER_INIT, ThreadOrderState.ORDER_MODIFIED_SENT, ThreadOrderState.ORDER_PLACED, ThreadOrderState.ORDER_SENT]:
            pair_order_obj.curr_state = ThreadOrderState.ORDER_CANCEL_CLOSE_SENT
            send_cancel_order = True
            msg_ = f"STATE: {pair_order_obj.curr_state} state. Canceling order. {pair_order_obj}"
            pair_order_obj._log_message(main_case=9, sub_case=5, msg=msg_)
        
        if send_cancel_order:
            if pair_order_obj.sent_order_id_leg1 is not None and pair_order_obj.curr_state_leg1 != ThreadOrderState.ORDER_COMPLETED:
                pair_order_obj.curr_state_leg1 = ThreadOrderState.ORDER_CANCEL_CLOSE_SENT
                self.__send_cancel_order(pair_order_obj.sent_order_id_leg1)
                msg_ = f"Canceling Leg1 order. Order ID: {pair_order_obj.sent_order_id_leg1}. STATE: {pair_order_obj.curr_state_leg1}"
                pair_order_obj._log_message(main_case=9, sub_case=6, msg=msg_)
            
            if pair_order_obj.sent_order_id_leg2 is not None and pair_order_obj.curr_state_leg2 != ThreadOrderState.ORDER_COMPLETED:
                pair_order_obj.curr_state_leg2 = ThreadOrderState.ORDER_CANCEL_CLOSE_SENT
                self.__send_cancel_order(pair_order_obj.sent_order_id_leg2)
                msg_ = f"Canceling Leg2 order. Order ID: {pair_order_obj.sent_order_id_leg2}. STATE: {pair_order_obj.curr_state_leg2}"
                pair_order_obj._log_message(main_case=9, sub_case=6, msg=msg_)


    def _leg_cancel_close_sent(self, pair_order_obj: PAIR_THREAD_ORDERS, leg_num: int):
        if leg_num == 1:
            order_id = pair_order_obj.sent_order_id_leg1
        
        elif leg_num == 2:
            order_id = pair_order_obj.sent_order_id_leg2
        
        ##
        order_info_obj = None
        if order_id in self._order_update_dict:
            order_info_obj = self._order_update_dict[order_id]

        if order_info_obj:
            if order_info_obj.raw_order_status in [OrderStatusState.OPEN]:
                msg_ = f"Order is in open state. Order ID: {order_id}"
                pair_order_obj._log_message(main_case=10, sub_case=1, msg=msg_)
            
            elif order_info_obj.raw_order_status in [OrderStatusState.CLOSED]:
                pair_order_obj.curr_state = ThreadOrderState.ORDER_CANCEL_CLOSE
                msg_ = f"Order is in closed state. Canceling order. Order ID: {order_id}"
                pair_order_obj._log_message(main_case=10, sub_case=2, msg=msg_)
            
            elif order_info_obj.raw_order_status in [OrderStatusState.CANCELLED]:
                pair_order_obj.curr_state = ThreadOrderState.ORDER_CANCEL_CLOSE
                msg_ = f"Order ID cancelled state. Order ID: {order_id}"
                pair_order_obj._log_message(main_case=10, sub_case=3, msg=msg_)
            
            elif order_info_obj.raw_order_status in [OrderStatusState.REJECTED, OrderStatusState.ERROR]:
                pair_order_obj.curr_state = ThreadOrderState.ORDER_CANCEL_CLOSE
                msg_ = f"Order ID rejected state. Safe to assume its cancelled. Order ID: {order_id}"
                pair_order_obj._log_message(main_case=10, sub_case=4, msg=msg_)
            
            elif (time.time() - pair_order_obj.redis_time) > REDIS_CHECK_INTERVAL:
                self.trading_application.get_order_details_redis(order_id)
                pair_order_obj.ts_redis_time()
                msg_ = f"Updating Order Status from Redis. Order ID: {order_id}"
                pair_order_obj._log_message(main_case=10, sub_case=5, msg=msg_)
        
        else:
            if (time.time() - pair_order_obj.redis_time) > REDIS_CHECK_INTERVAL:
                self.trading_application.get_order_details_redis(order_id)
                pair_order_obj.ts_redis_time()
                msg_ = f"Order ID not found in order update dict. Checking redis. Order ID: {order_id}"
                pair_order_obj._log_message(main_case=10, sub_case=6, msg=msg_)
            
            elif (time.time() - pair_order_obj.last_touch_time) > configObject.request_timeout_config['cancel_order']:
                pair_order_obj.curr_state = ThreadOrderState.ORDER_CANCEL_CLOSE
                msg_ = f"Order ID Timeout Exceeded. Order ID: {order_id}"
                pair_order_obj._log_message(main_case=10, sub_case=7, msg=msg_)

    
    def cancel_close_sent(self, pair_order_obj: PAIR_THREAD_ORDERS):
        """
        Cancel order from client.
        """
        msg_ = f"Cancel order close sent. Leg1 ID: {pair_order_obj.sent_order_id_leg1}, Leg2 ID: {pair_order_obj.sent_order_id_leg2}"
        pair_order_obj._log_message(main_case=11, sub_case=2, msg=msg_)

        if pair_order_obj.curr_state_leg1 == ThreadOrderState.ORDER_CANCEL_CLOSE_SENT:
            self._leg_cancel_close_sent(pair_order_obj, leg_num=1)
        
        if pair_order_obj.curr_state_leg2 == ThreadOrderState.ORDER_CANCEL_CLOSE_SENT:
            self._leg_cancel_close_sent(pair_order_obj, leg_num=2)

        if pair_order_obj.curr_state_leg1 != ThreadOrderState.ORDER_CANCEL_CLOSE_SENT and pair_order_obj.curr_state_leg2 != ThreadOrderState.ORDER_CANCEL_CLOSE_SENT:
            msg_ = "Both orders are cancelled"; pair_order_obj._log_message(main_case=11, sub_case=3, msg=msg_)
            pair_order_obj.curr_state = ThreadOrderState.ORDER_CANCEL_CLOSE
            pair_order_obj.last_touch_time = time.time()
    
    ###
    def hard_cancel_order(self, pair_order_obj: PAIR_THREAD_ORDERS):
        """
        Hard cancel order from client.
        """
        msg_ = f"Hard cancel order from client. Leg1 ID: {pair_order_obj.sent_order_id_leg1}, Leg2 ID: {pair_order_obj.sent_order_id_leg2}"
        pair_order_obj._log_message(main_case=13, sub_case=1, msg=msg_)

        ## Cancel both leg1 and leg 2 order
        if pair_order_obj.sent_order_id_leg1 is not None:
            msg_ = f"Canceling Leg1 order. Order ID: {pair_order_obj.sent_order_id_leg1}"; pair_order_obj._log_message(main_case=13, sub_case=2, msg=msg_)
            self.__send_cancel_order(pair_order_obj.sent_order_id_leg1)
            pair_order_obj.curr_state_leg1 = ThreadOrderState.ORDER_CANCEL_CLOSE_SENT
        
        if pair_order_obj.sent_order_id_leg2 is not None:
            msg_ = f"Canceling Leg2 order. Order ID: {pair_order_obj.sent_order_id_leg2}"; pair_order_obj._log_message(main_case=13, sub_case=3, msg=msg_)
            self.__send_cancel_order(pair_order_obj.sent_order_id_leg2)
            pair_order_obj.curr_state_leg2 = ThreadOrderState.ORDER_CANCEL_CLOSE_SENT
        
        ##
        pair_order_obj.curr_state = ThreadOrderState.ORDER_CANCEL_CLOSE_SENT
        

class CUSTOM_EXECUTION_1_SA:
    """
    Execution of Single Leg Orders. 

    Logic:
        1. Place init order, which is x (init) bps away (ATR*slope*exp(-decay_factor*t)) from the `arrival_price`.
            - If `init order` is being placed after market open(MARKET_OPEN_DIFF), then arrival_price is (bid+ask)/2
        2. If order is placed, then check order state. 
            - If Filled:
                - Order Completed
            - If Rejected;
                - Retry (if retry count < max retry)
            - If Stale:
                - Order has hit max retry limit
            - If Cancelled:
                - Retry (if retry count < max retry)
            - If No Acknowledgement:
                - Retry (if retry count < max retry) after cooling period. `configObject.request_timeout_config['place_order']`
            - If Open:
                - if time.time() - order_time > chunk_seconds
                    - If yes, then modify order to new price. (Modify: ltp*(1+-(init_bps_away*exp(-decay_factor*t))) # t-> time_passed
                        - Modify price is never better than `previous limit` price. BUY: 99 -> 99.5 (the next modified price can never be 99.4)
                        - If modified price is same as previous modified price, then we do not modify the order.
        
                - if time.time() - order_time > max_timeout
                    - If yes, we start aggressive quoting as per the aggression level
                        - AGGRESSION LEVELS:
                            0 : BA/2. If only 1 tick diff, then best bid/ask
                            1 : Best Bid/Ask
                            2: Best Bid/Ask + 1 tick

                - If time.time() - order_time > max_timeout + max_timeout_end_duration
                    - If yes, we quote IOC n ticks above the best BA to get market fill. 
                    - If not filled, we go market order

                - Check if ltp > arrival_price*(1+-max_mvnt). If `ltp` stale by 60 seconds, use bid+ask / 2
                    - If yes, send cancel and place market order
                
            - If cancel order send from client
                - If the order is in sent market state, then it will wait for market order to be completed
                
                    
        ** If at any time, retry_limit > max_retry.. The order is considered stale and a critical error is logged and the same message will send on slack as well. 
    
    """
    def __init__(self, trading_application: TradingApplication):
        self.trading_application = trading_application
    
    def data_init(self, _symbol_info_dict, order_update_dict, modify_order_status_dict, symbol_info_dict):
        self.__symbol_info_dict = _symbol_info_dict
        self._order_update_dict = order_update_dict
        self._modify_order_status_dict = modify_order_status_dict
        self.symbol_info_dict = symbol_info_dict

    def _get_quote_below(self, side: SideEnum, price, tick_size, sa_order_obj: SA_THREAD_ORDERS):
        
        time_passed = time.time() - sa_order_obj.init_time
        exp_decay = np.exp(-sa_order_obj.decay_factor * time_passed)
        bps_away = sa_order_obj.init_bps_away * exp_decay
        
        msg_ = f"Quote below: {bps_away}, Time Passed: {time_passed}, Decay Factor: {sa_order_obj.decay_factor} Init BPS Away: {sa_order_obj.init_bps_away}"
        configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "info")(msg_)

        ##
        limit_price = get_quote_price(side=side, price=price, tick_size=tick_size, quote_below=bps_away)
        return limit_price

    def order_init(self, sa_order_obj: SA_THREAD_ORDERS):
        dt_now_tz = dt.datetime.now().astimezone()
        symbol_ = sa_order_obj.order_params_obj.symbol
        best_bid, best_ask = self.__symbol_info_dict[symbol_].bid0, self.__symbol_info_dict[symbol_].ask0
        tick_size = self.symbol_info_dict[symbol_]["tick_size"]
        signal_price = sa_order_obj.signal_price
        side = sa_order_obj.order_params_obj.side

        mkt_open_time = self.__symbol_info_dict[symbol_].status_ts

        underlying = self.symbol_info_dict[symbol_]["underlying"]
        mkt_open_time2 = get_last_market_open_time(underlying, dt_now_tz)
        if mkt_open_time2 is not None:
            mkt_open_time2 = mkt_open_time2.replace(tzinfo=None)
            mkt_open_time = max(mkt_open_time, mkt_open_time2)

        mkt_open_diff = abs((dt.datetime.utcnow() - mkt_open_time).total_seconds())
        if mkt_open_diff < MARKET_OPEN_DIFF:
            ## This is very important.
            sa_order_obj.init_time = time.time()

            signal_price = (best_bid + best_ask)/2
            sa_order_obj.signal_price = signal_price
            sa_order_obj.calcaulate_init_bps_away()

            ##
            msg_ = f"ORDER INIT POST MARKET OPEN: Signal Price: {signal_price}, Best Bid: {best_bid}, Best Ask: {best_ask}"
            sa_order_obj._log_message(main_case=1, sub_case=1, msg=msg_)
        
        ##
        limit_price = self._get_quote_below(side=side, price=signal_price, tick_size=tick_size, sa_order_obj=sa_order_obj)

        ##
        tick_round = self.symbol_info_dict[symbol_]["tick_round"]
        limit_price = limit_price_check(limit_price=limit_price, best_bid=best_bid, best_ask=best_ask, tick_size=tick_size, side=side, aggression=sa_order_obj.order_params_obj.aggression, tick_round=tick_round) 
        remaining_qty = sa_order_obj.sent_qty - sa_order_obj.filled_qty

        ##
        sa_order_obj.limit_price = limit_price
        sa_order_obj.init_limit_price = limit_price
        
        if remaining_qty == 0:
            sa_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
            msg_ = "Order Init SA when order is Completed: {}".format(sa_order_obj)
            configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "error")(msg_)
            return

        self.trading_application.limit_order(sa_order_obj.sent_order_id, sa_order_obj.order_params_obj, limit_price=limit_price, qty=remaining_qty)
        sa_order_obj.curr_state = ThreadOrderState.ORDER_SENT
        sa_order_obj.ts_update_init_placed()
        
        msg_ = f"Init Order Sent: Symbol: {symbol_} Signal Price: {signal_price}, Limit Price: {limit_price}, Side: {side}, "
        msg_ += f"Aggression: {sa_order_obj.order_params_obj.aggression}, Order ID: {sa_order_obj.sent_order_id} "
        msg_ += f" Best Bid: {best_bid}, Best Ask: {best_ask}, Tick Size: {tick_size}, Remaining Qty: {remaining_qty} "
        msg_ += f"mkt_open_diff: {mkt_open_diff:.6f} mkt_open_time: {mkt_open_time} "
        sa_order_obj._log_message(main_case=1, sub_case=2, msg=msg_)

    def order_sent(self, sa_order_obj: SA_THREAD_ORDERS):
        order_info_obj = None
        sent_order_id = sa_order_obj.sent_order_id
        if sent_order_id in self._order_update_dict:
            order_info_obj = self._order_update_dict[sent_order_id]

        ##
        if order_info_obj:
            msg_ = "State --> {}".format(order_info_obj.raw_order_status); sa_order_obj._log_message(main_case=2, sub_case=1, msg=msg_)
            if order_info_obj.raw_order_status in [OrderStatusState.OPEN]:
                sa_order_obj.curr_state = ThreadOrderState.ORDER_PLACED
            
            elif order_info_obj.raw_order_status in [OrderStatusState.ERROR]:
                sa_order_obj.curr_state = ThreadOrderState.ORDER_REJECTED
            
            elif order_info_obj.raw_order_status in [OrderStatusState.CLOSED]:
                sa_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
            
            elif order_info_obj.raw_order_status in [OrderStatusState.CANCELLED]:
                order_id = str(time.time_ns())[-12:]
                sa_order_obj.sent_order_id = order_id
                if sa_order_obj.retry_count <  configObject.max_retry_config["place_order"]["max_retry"]:
                    msg_ = "Order Cancelled: {}. Retrying...".format(sa_order_obj)
                    sa_order_obj._log_message(main_case=2, sub_case=2, msg=msg_)
                    sa_order_obj.retry_count += 1
                    self.order_init(sa_order_obj)

                else: # Else retry
                    sa_order_obj.curr_state = ThreadOrderState.ORDER_STALE
                    msg_ = "Order Stale: {}".format(sa_order_obj)
                    configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "critical")(msg_)
                    return

        ## Handle order cancelled state as well
        else:
            if (time.time() - sa_order_obj.last_touch_time) > configObject.request_timeout_config['place_order']:
                if sa_order_obj.retry_count <  configObject.max_retry_config["place_order"]["max_retry"]:
                    ##
                    msg_ = "Order {} not found in memory. Retrying...".format(sa_order_obj)
                    sa_order_obj._log_message(main_case=2, sub_case=3, msg=msg_)

                    order_id = str(time.time_ns())[-12:]
                    sa_order_obj.sent_order_id = order_id
                    sa_order_obj.retry_count += 1
                    self.order_init(sa_order_obj)
                
                else:
                    ## Handle this
                    msg_ = "Order Stale: {}".format(sent_order_id)
                    configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "critical")(msg_)
                    sa_order_obj.curr_state = ThreadOrderState.ORDER_STALE
            
            elif (time.time() - sa_order_obj.redis_time) > REDIS_CHECK_INTERVAL:
                msg_ = f"Order not found in memory. Query redis for order details: {sent_order_id}"
                sa_order_obj._log_message(main_case=2, sub_case=4, msg=msg_)
                self.trading_application.get_order_details_redis(sent_order_id)
                sa_order_obj.redis_time = time.time()

    def order_placed_modified(self, sa_order_obj: SA_THREAD_ORDERS):
        sent_order_id = sa_order_obj.sent_order_id
        if sent_order_id in self._order_update_dict:
            order_info_obj = self._order_update_dict[sent_order_id]
        
        ##
        if order_info_obj.raw_order_status in [OrderStatusState.CLOSED]:
            sa_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
            msg_ = "Order Completed:"
            sa_order_obj._log_message(main_case=3, sub_case=1, msg=msg_)
        
        elif order_info_obj.raw_order_status in [OrderStatusState.CANCELLED]:
            if sa_order_obj.retry_count <  configObject.max_retry_config["place_order"]["max_retry"]:
                ##
                msg_ = f"Retrying. Order Cancelled: {sent_order_id}"
                sa_order_obj._log_message(main_case=3, sub_case=2, msg=msg_)

                order_id = str(time.time_ns())[-12:]
                sa_order_obj.sent_order_id = order_id
                sa_order_obj.retry_count += 1
                self.order_init(sa_order_obj)
            
            else:
                ## Handle this
                msg_ = "Order Stale: {}".format(sent_order_id)
                configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "critical")(msg_)
                sa_order_obj.curr_state = ThreadOrderState.ORDER_STALE

        else:
            # ltp_ = self.__symbol_info_dict[sa_order_obj.order_params_obj.symbol].ltp
            symbol_ = sa_order_obj.order_params_obj.symbol
            ltp_ = get_current_price(self.__symbol_info_dict[symbol_])
            best_bid, best_ask = self.__symbol_info_dict[symbol_].bid0, self.__symbol_info_dict[symbol_].ask0
            tick_size = self.symbol_info_dict[symbol_]["tick_size"]
            side = sa_order_obj.order_params_obj.side
            if (time.time() - sa_order_obj.init_time) > sa_order_obj.order_params_obj.max_timeout:
                ## SEND CANCEL -> SEND MARKET
                sa_order_obj.ts_init_max_timeout()
                quote_price = quote_price_aggresion(side, best_bid, best_ask, tick_size, sa_order_obj.order_params_obj.aggression)

                if quote_price == sa_order_obj.limit_price:
                    order_id = sa_order_obj.sent_order_id
                    self.trading_application.MAIN_THREAD_MESSAGE_QUEUE.put((UpdateMainQueueType.ModifyOrderStatus, (order_id, 1)))
                    sa_order_obj.curr_state = ThreadOrderState.ORDER_TIMEOUT_MODIFY

                    msg_ = f"Order Timeout Modify: {order_id}. Price: {quote_price} Best Bid: {best_bid}, Best Ask: {best_ask}"
                    sa_order_obj._log_message(main_case=3, sub_case=4, msg=msg_)
                    return

                sa_order_obj.limit_price = quote_price
                order_id = self._build_send_modify(sa_order_obj=sa_order_obj, new_price=quote_price, side=side, order_type=OrderType.LIMIT)
                sa_order_obj.curr_state = ThreadOrderState.ORDER_TIMEOUT_MODIFY

                msg_ = f"Max Timeout Agressive Order Modified Sent: {order_id}. Price: {quote_price} Best Bid: {best_bid}, Best Ask: {best_ask}"
                sa_order_obj._log_message(main_case=3, sub_case=5, msg=msg_)

            
            elif side == SideEnum.SELL and (ltp_ < ((1-sa_order_obj.order_params_obj.max_mvnt)*sa_order_obj.signal_price)):
                ## SEND CANCEL -> SEND MARKET
                quote_price = quote_price_aggresion(side, best_bid, best_ask, tick_size, sa_order_obj.order_params_obj.aggression)
                msg_ = f"Max Mvnt Breached:. LTP: {ltp_}. Signal Price: {sa_order_obj.signal_price}. Max Movement: {sa_order_obj.order_params_obj.max_mvnt}. Side: {side}"
                msg_ += f" Quote Price: {quote_price} Best Bid: {best_bid}, Best Ask: {best_ask}"
                sa_order_obj._log_message(main_case=3, sub_case=6, msg=msg_)

                sa_order_obj.curr_state = ThreadOrderState.ORDER_MODIFIED_SENT
                self._build_send_modify(sa_order_obj=sa_order_obj, new_price=quote_price, side=side, order_type=OrderType.MARKET,
                                        tif=fix.TimeInForce_IMMEDIATE_OR_CANCEL)

            elif side == SideEnum.BUY and (ltp_ > ((1+sa_order_obj.order_params_obj.max_mvnt)*sa_order_obj.signal_price)):
                quote_price = quote_price_aggresion(side, best_bid, best_ask, tick_size, sa_order_obj.order_params_obj.aggression)

                msg_ = f"Max Mvnt Breached:. LTP: {ltp_}. Signal Price: {sa_order_obj.signal_price}. Max Movement: {sa_order_obj.order_params_obj.max_mvnt}. Side: {side}"
                msg_ += f" Quote Price: {quote_price} Best Bid: {best_bid}, Best Ask: {best_ask}"
                sa_order_obj._log_message(main_case=3, sub_case=7, msg=msg_)

                sa_order_obj.curr_state = ThreadOrderState.ORDER_MODIFIED_SENT
                self._build_send_modify(sa_order_obj=sa_order_obj, new_price=quote_price, side=sa_order_obj.order_params_obj.side, order_type=OrderType.MARKET,
                                        tif=fix.TimeInForce_IMMEDIATE_OR_CANCEL)

            elif (time.time() - sa_order_obj.chunk_time) > sa_order_obj.order_params_obj.chunk_seconds:
                ## Modify Order
                side = sa_order_obj.order_params_obj.side
                curr_price = get_current_price(self.__symbol_info_dict[sa_order_obj.order_params_obj.symbol])
                # new_price = get_quote_price(side=side, price=curr_price, tick_size=tick_size, quote_below=sa_order_obj.order_params_obj.quote_below)
                tick_round = self.symbol_info_dict[sa_order_obj.order_params_obj.symbol]["tick_round"]
                new_price = self._get_quote_below(side=side, price=curr_price, tick_size=tick_size, sa_order_obj=sa_order_obj)

                ##
                msg_ = f"Modify Chunk. Price: {curr_price}. New Price: {new_price}. Side: {side}. Best Bid: {best_bid}, Best Ask: {best_ask}"
                sa_order_obj._log_message(main_case=3, sub_case=8, msg=msg_)

                if sa_order_obj.order_params_obj.side == SideEnum.SELL:
                    # new_price1 = max(new_price, sa_order_obj.signal_price)
                    new_price = min(new_price, sa_order_obj.init_limit_price)
                
                else:
                    # new_price1 = min(new_price, sa_order_obj.signal_price)
                    new_price = max(new_price, sa_order_obj.init_limit_price)

                ##
                if new_price == sa_order_obj.limit_price:
                    sa_order_obj.chunk_time = time.time()
                    msg_ = "Order Price Unchanged: {}".format(sa_order_obj.sent_order_id)
                    sa_order_obj._log_message(main_case=3, sub_case=9, msg=msg_)
                    return
                
                ##
                sa_order_obj.init_limit_price = new_price # This is important as we wont be modifying against this price.
                sa_order_obj.limit_price = new_price

                order_id = self._build_send_modify(sa_order_obj=sa_order_obj, new_price=new_price, side=side, order_type=OrderType.LIMIT)
                sa_order_obj.curr_state = ThreadOrderState.ORDER_MODIFIED_SENT

                msg_ = "Order Modified Sent: {}".format(order_id)
                sa_order_obj._log_message(main_case=3, sub_case=10, msg=msg_)
    
    def _build_send_modify(self, sa_order_obj: SA_THREAD_ORDERS, new_price, side, order_type: OrderType, tif=None):
        original_order_id = sa_order_obj.sent_order_id
        source_ = sa_order_obj.order_params_obj.child_trading_model
        req_type = ZmqServerReqMsgType.MODIFY_ORDER
        account = sa_order_obj.order_params_obj.account
        new_qty = sa_order_obj.order_params_obj.qty

        ##
        symbol_ = sa_order_obj.order_params_obj.symbol
        best_bid, best_ask = self.__symbol_info_dict[symbol_].bid0, self.__symbol_info_dict[symbol_].ask0
        tick_size = self.symbol_info_dict[symbol_]["tick_size"]
        tick_round = self.symbol_info_dict[symbol_]["tick_round"]

        new_price = limit_price_check(limit_price=new_price, best_bid=best_bid, best_ask=best_ask, tick_size=tick_size, side=side, aggression=sa_order_obj.order_params_obj.aggression, tick_round=tick_round)


        mdf_ord_obj = MofifyOrderRequestMsg(source=source_, req_type=req_type, order_id=original_order_id, child_trading_model=source_, side=side, order_type=order_type, 
                                            account=account, new_qty=new_qty,  new_price=new_price, tif=tif)


        msg_ = f"Sending Modify Order Request: {original_order_id}. New Price: {new_price}"
        configObject.masterlog.get_logger(f"fix_{source_}", "info")(msg_)

        order_id = self.trading_application.modify_order(mdf_ord_obj)
        sa_order_obj.ts_modify_sent()
        
        return order_id 

    def order_modified_sent(self, sa_order_obj: SA_THREAD_ORDERS):
        modified_order_id = sa_order_obj.sent_order_id
        modified_status = None
        order_info_obj = None

        if modified_order_id in self._modify_order_status_dict:
            modified_status = self._modify_order_status_dict[modified_order_id]

            if modified_order_id in self._order_update_dict:
                order_info_obj = self._order_update_dict[modified_order_id]

        ##
        if modified_status:
            sa_order_obj.curr_state = ThreadOrderState.ORDER_MODIFIED_SUCCESS
            msg_ = "Order Modified Success: {}".format(modified_order_id)
            sa_order_obj._log_message(main_case=4, sub_case=1, msg=msg_)
        
        elif modified_status == 0: # Failed Place limit order
            remaining_qty = sa_order_obj.sent_qty - sa_order_obj.filled_qty
            if remaining_qty == 0:
                sa_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
                msg_ = "Order Completed: {}".format(modified_order_id)
                sa_order_obj._log_message(main_case=4, sub_case=2, msg=msg_)
                return
        
            else:
                ## Just to safe as the order might still sit in the market
                msg_ = "Order Modify Failed. Sending Cancel/Limit: {}".format(modified_order_id)
                configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "error")(msg_)

                self.trading_application.send_cancel_order(sa_order_obj.sent_order_id)
                self._build_send_limit_order(sa_order_obj, retry_cnt=sa_order_obj.retry_count+1, curr_state=ThreadOrderState.ORDER_SENT)

        elif modified_status is None:
            remaining_qty = sa_order_obj.sent_qty - sa_order_obj.filled_qty
            if remaining_qty == 0:
                sa_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
                msg_ = "Order Completed: {}".format(sa_order_obj.sent_order_id)
                sa_order_obj._log_message(main_case=4, sub_case=3, msg=msg_)
                return

            if time.time() - sa_order_obj.modify_sent_time > configObject.request_timeout_config['place_order']:
                if sa_order_obj.retry_count <  configObject.max_retry_config["place_order"]["max_retry"]:
                    msg_ = "Order Modify Timeout. Retrying: {}".format(sa_order_obj.sent_order_id)
                    sa_order_obj._log_message(main_case=4, sub_case=4, msg=msg_)

                    ## Just to safe as the order might still sit in the market
                    self.trading_application.send_cancel_order(sa_order_obj.sent_order_id)
                    self._build_send_limit_order(sa_order_obj, retry_cnt=sa_order_obj.retry_count+1, curr_state=ThreadOrderState.ORDER_SENT)
                
                else:
                    sa_order_obj.curr_state = ThreadOrderState.ORDER_STALE
                    msg_ = "Order Modify Timeout. Max Retry Reached: {}".format(sa_order_obj.retry_count)
                    configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "critical")(msg_)
    
    def _build_send_limit_order(self, sa_order_obj: SA_THREAD_ORDERS, retry_cnt: int, curr_state: ThreadOrderState):
        order_id = str(time.time_ns())[-12:]
        sa_order_obj.sent_order_id = order_id
        sa_order_obj.retry_count = retry_cnt
        remaining_qty = sa_order_obj.sent_qty - sa_order_obj.filled_qty

        ##
        symbol_ = sa_order_obj.order_params_obj.symbol
        best_bid, best_ask = self.__symbol_info_dict[symbol_].bid0, self.__symbol_info_dict[symbol_].ask0
        tick_size = self.symbol_info_dict[symbol_]["tick_size"]
        side = sa_order_obj.order_params_obj.side
        tick_round = self.symbol_info_dict[symbol_]["tick_round"]
        limit_price = limit_price_check(limit_price=sa_order_obj.limit_price, best_bid=best_bid, best_ask=best_ask, tick_size=tick_size, side=side, aggression=sa_order_obj.order_params_obj.aggression, tick_round=tick_round)
        limit_price = round_to_increment(limit_price, tick_size)
        sa_order_obj.limit_price = limit_price

        self.trading_application.limit_order(order_id, sa_order_obj.order_params_obj, limit_price=limit_price, qty=remaining_qty)
        sa_order_obj.curr_state = curr_state

        sa_order_obj.ts_limit_order()

        msg_ = f"BEST BID: {best_bid}, BEST ASK: {best_ask}, LIMIT PRICE: {limit_price}, SIDE: {side}, AGGRESSION: {sa_order_obj.order_params_obj.aggression}\n"
        msg_ += "Order Resent: {}".format(sa_order_obj)
        sa_order_obj._log_message(main_case=99, sub_case=0, msg=msg_)

    
    def order_rejected(self, sa_order_obj: SA_THREAD_ORDERS):
        remaining_qty = sa_order_obj.sent_qty - sa_order_obj.filled_qty
        if remaining_qty == 0:
            sa_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
            msg_ = "Order Completed: {}".format(sa_order_obj)
            sa_order_obj._log_message(main_case=5, sub_case=1, msg=msg_)
            return

        ##
        if sa_order_obj.retry_count <  configObject.max_retry_config["place_order"]["max_retry"]:
            msg_ = "Order Rejected. Retrying: {}".format(sa_order_obj)
            sa_order_obj._log_message(main_case=5, sub_case=2, msg=msg_)

            self._build_send_limit_order(sa_order_obj, retry_cnt=sa_order_obj.retry_count+1, curr_state=ThreadOrderState.ORDER_SENT)
        
        else:
            sa_order_obj.curr_state = ThreadOrderState.ORDER_STALE
            msg_ = "Order Rejected. Max Retry Reached: {}".format(sa_order_obj)
            configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "critical")(msg_)
            
    
    def order_cancel_market_sent(self, sa_order_obj: SA_THREAD_ORDERS):
        """
        When the order is cancelled, we need to check if the order is completely filled or not. If not, we need to place a market order. 

        This is deprecated and no more used. 
        """
        sent_order_id = sa_order_obj.sent_order_id
        order_info_obj = self._order_update_dict[sent_order_id]

        ##
        if order_info_obj.raw_order_status in [OrderStatusState.CLOSED, OrderStatusState.CANCELLED, OrderStatusState.REJECTED]:
            if sa_order_obj.filled_qty == sa_order_obj.sent_qty:
                msg_ = "Order Cancel Market Filled: {}".format(sa_order_obj)
                sa_order_obj._log_message(main_case=6, sub_case=1, msg=msg_)
                sa_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
            
            else:
                msg_ = "Sending Market: {}".format(sa_order_obj)
                sa_order_obj._log_message(main_case=6, sub_case=2, msg=msg_)

                self._build_send_market(sa_order_obj)
        
        ##
        elif (time.time() - sa_order_obj.last_touch_time) > configObject.sleep_wait:
            sa_order_obj.last_touch_time = time.time()
            msg_ = "Order Cancel Market Sent. Querying Order from Redis: {}".format(sa_order_obj)
            sa_order_obj._log_message(main_case=6, sub_case=3, msg=msg_)
            self.trading_application.get_order_details_redis(sent_order_id)

        elif (time.time() - sa_order_obj.last_touch_time) > configObject.request_timeout_config['cancel_order']:
            sa_order_obj.last_touch_time = time.time()
            ## Assume the order is cancelled and send market order
            if sa_order_obj.filled_qty == sa_order_obj.sent_qty:
                sa_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
            elif sa_order_obj.retry_count <  configObject.max_retry_config["place_order"]["max_retry"]:
                msg_ = "Order Cancel Market Timeout. Retrying: {}".format(sa_order_obj)
                configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "error")(msg_)
                self._build_send_market(sa_order_obj)
                sa_order_obj.retry_count += 1
            else:
                sa_order_obj.curr_state = ThreadOrderState.ORDER_STALE
                msg_ = "Order Stale. Cancel Market Timeout. Max Retry Reached: {}".format(sa_order_obj)
                configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "critical")(msg_)

    def _build_send_market(self, sa_order_obj: SA_THREAD_ORDERS):
        order_id = str(time.time_ns())[-12:]
        sa_order_obj.sent_order_id = order_id
        remaining_qty = sa_order_obj.sent_qty - sa_order_obj.filled_qty
        market_order_obj = build_market_order_obj(remaining_qty, sa_order_obj.order_params_obj)
        self.trading_application.market_order(order_id, market_order_obj)
        sa_order_obj.curr_state = ThreadOrderState.ORDER_MARKET_SENT

        sa_order_obj.last_touch_time = time.time()

        msg_ = "Sending Market Order: {}".format(sa_order_obj)
        configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "info")(msg_)

    def order_market_sent(self, sa_order_obj: SA_THREAD_ORDERS):
        order_info_obj = None
        sent_order_id = sa_order_obj.sent_order_id
        if sent_order_id in self._order_update_dict:
            order_info_obj = self._order_update_dict[sent_order_id]

        ##
        if order_info_obj:
            if order_info_obj.raw_order_status in [OrderStatusState.CLOSED]:
                sa_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
                msg_ = "Order Market Filled: {}".format(sa_order_obj.sent_order_id)
                sa_order_obj._log_message(main_case=7, sub_case=1, msg=msg_)
            
            elif order_info_obj.raw_order_status in [OrderStatusState.ERROR]:
                remaining_qty = sa_order_obj.sent_qty - sa_order_obj.filled_qty
                if remaining_qty == 0:
                    sa_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
                    msg_ = "Order Market Filled: {}".format(sa_order_obj.sent_order_id)
                    sa_order_obj._log_message(main_case=7, sub_case=2, msg=msg_)
                    return

                elif sa_order_obj.retry_count <  configObject.max_retry_config["place_order"]["max_retry"]:
                    self._build_send_market(sa_order_obj)
                    msg_ = "Order Market Retry: {}".format(sa_order_obj)
                    sa_order_obj._log_message(main_case=7, sub_case=3, msg=msg_)
                
                else:
                    sa_order_obj.curr_state = ThreadOrderState.ORDER_STALE
                    msg_ = "Order Market Retry Max Retry Reached: {}".format(sa_order_obj.sent_order_id)
                    configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "critical")(msg_)

        elif (time.time() - sa_order_obj.init_time) > sa_order_obj.order_params_obj.max_timeout:
            sa_order_obj.curr_state = ThreadOrderState.ORDER_STALE
            msg_ = "Order Market Sent. Timeout: {}".format(sa_order_obj)
            configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "critical")(msg_)
    
    def cancel_order_client(self, sa_order_obj: SA_THREAD_ORDERS):
        """
        Called when the client wants to cancel the order. We need to check if the order is placed or not. If placed, we need to cancel the order
        """
        if (sa_order_obj.filled_qty == sa_order_obj.sent_qty) or sa_order_obj.curr_state == ThreadOrderState.ORDER_COMPLETED:
            sa_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
            msg_ = "Order Cancel Close: {}".format(sa_order_obj)
            sa_order_obj._log_message(main_case=8, sub_case=1, msg=msg_)
        
        elif sa_order_obj.curr_state in [ThreadOrderState.ORDER_SENT, ThreadOrderState.ORDER_PLACED, ThreadOrderState.ORDER_MODIFIED_SUCCESS, ThreadOrderState.ORDER_MODIFIED_SENT, ThreadOrderState.ORDER_TIMEOUT_MODIFY]:
            ## Send cancel order
            self.trading_application.send_cancel_order(sa_order_obj.sent_order_id)
            sa_order_obj.curr_state = ThreadOrderState.ORDER_CANCEL_CLOSE_SENT
            sa_order_obj.cancel_time = time.time()
            msg_ = "Order Cancel Close Sent: {}".format(sa_order_obj.sent_order_id)
            sa_order_obj._log_message(main_case=8, sub_case=2, msg=msg_)

        elif sa_order_obj.curr_state in [ThreadOrderState.ORDER_INIT, ThreadOrderState.ORDER_REJECTED]:
            msg_ = "Order Cancel Close Sent error: {}".format(sa_order_obj)
            configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "critical")(msg_)
            sa_order_obj.curr_state = ThreadOrderState.ORDER_CANCEL_CLOSE

        elif sa_order_obj.curr_state in [ThreadOrderState.ORDER_STALE]:
            msg_ = "ORDER ALREADY STALE: {}".format(sa_order_obj)
            configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "critical")(msg_)
            sa_order_obj.curr_state = ThreadOrderState.ORDER_STALE
        
        elif sa_order_obj.curr_state in [ThreadOrderState.ORDER_CANCEL_MARKET_SENT, ThreadOrderState.ORDER_MARKET_SENT]:
            msg_ = "Doing Nothing. Order Cancel Market Sent: {}".format(sa_order_obj)
            sa_order_obj._log_message(main_case=8, sub_case=5, msg=msg_)
            
        else:
            msg_ = "Invalid Current State: {}".format(sa_order_obj)
            configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "critical")(msg_)

    
    def order_timeout_modify(self, sa_order_obj: SA_THREAD_ORDERS):
        modified_status = None
        sent_order_id = sa_order_obj.sent_order_id
        if sent_order_id in self._order_update_dict:
            order_info_obj = self._order_update_dict[sent_order_id]

        if sent_order_id in self._modify_order_status_dict:
            modified_status = self._modify_order_status_dict[sent_order_id]

        ##
        symbol_ = sa_order_obj.order_params_obj.symbol
        ltp_ = get_current_price(self.__symbol_info_dict[symbol_])
        best_bid, best_ask = self.__symbol_info_dict[symbol_].bid0, self.__symbol_info_dict[symbol_].ask0
        tick_size = self.symbol_info_dict[symbol_]["tick_size"]
        side = sa_order_obj.order_params_obj.side
        aggressive_market = 0
        if modified_status:
            if order_info_obj.raw_order_status in [OrderStatusState.CLOSED]:
                sa_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
                msg_ = "Order Completed: {}".format(sa_order_obj)
                sa_order_obj._log_message(main_case=9, sub_case=1, msg=msg_)
            
            elif (time.time() - sa_order_obj.modify_sent_time) > sa_order_obj.order_params_obj.max_timeout_order_update_interval:
                quote_price = quote_price_aggresion(side, best_bid, best_ask, tick_size, sa_order_obj.order_params_obj.aggression)
                if quote_price == sa_order_obj.limit_price:
                    sa_order_obj.curr_state = ThreadOrderState.ORDER_TIMEOUT_MODIFY
                    sa_order_obj.modify_sent_time = time.time()

                    msg_ = f"Order Timeout Modify: {sa_order_obj.sent_order_id}. Price: {sa_order_obj.limit_price} Best Bid: {best_bid}, Best Ask: {best_ask}"
                    sa_order_obj._log_message(main_case=9, sub_case=2, msg=msg_)
                    return

                sa_order_obj.limit_price = quote_price
                order_id = self._build_send_modify(sa_order_obj=sa_order_obj, new_price=quote_price, side=side, order_type=OrderType.LIMIT)
                sa_order_obj.curr_state = ThreadOrderState.ORDER_TIMEOUT_MODIFY

                msg_ = f"Max Timeout Agressive Order Modified Sent: {order_id}. Price: {quote_price} Best Bid: {best_bid}, Best Ask: {best_ask}"
                sa_order_obj._log_message(main_case=9, sub_case=3, msg=msg_)
            
            ##
            elif sa_order_obj.order_params_obj.side == SideEnum.SELL and (ltp_ < ((1-sa_order_obj.order_params_obj.max_mvnt)*sa_order_obj.signal_price)):
                msg_ = f"Max Mvnt Breached:. LTP: {ltp_}. Signal Price: {sa_order_obj.signal_price}. Max Movement: {sa_order_obj.order_params_obj.max_mvnt}. Side: {sa_order_obj.order_params_obj.side}"
                sa_order_obj._log_message(main_case=9, sub_case=4, msg=msg_)
                aggressive_market = 1
            
            elif sa_order_obj.order_params_obj.side == SideEnum.BUY and (ltp_ > ((1+sa_order_obj.order_params_obj.max_mvnt)*sa_order_obj.signal_price)):
                msg_ = f"Max Mvnt Breached:. LTP: {ltp_}. Signal Price: {sa_order_obj.signal_price}. Max Movement: {sa_order_obj.order_params_obj.max_mvnt}. Side: {sa_order_obj.order_params_obj.side}"
                sa_order_obj._log_message(main_case=9, sub_case=5, msg=msg_)
                aggressive_market = 1

            elif (time.time() - sa_order_obj.timeout_start_time) > sa_order_obj.order_params_obj.max_timeout_end_duration:
                aggressive_market = 1
            
            ##
            if aggressive_market:
                quote_price = quote_price_aggresion(side, best_bid, best_ask, tick_size, sa_order_obj.order_params_obj.aggression)
                
                quote_price = round_to_increment(quote_price, tick_size)
                sa_order_obj.limit_price = quote_price

                sa_order_obj.curr_state = ThreadOrderState.ORDER_CANCEL_MARKET_SENT
                order_id = self._build_send_modify(sa_order_obj=sa_order_obj, new_price=quote_price, side=side, order_type=OrderType.MARKET,
                                                   tif=fix.TimeInForce_IMMEDIATE_OR_CANCEL)

                msg_ = f"Max Timeout Agressive Order Modified Sent: {order_id}. Price: {quote_price} Best Bid: {best_bid}, Best Ask: {best_ask}"
                sa_order_obj._log_message(main_case=10, sub_case=1, msg=msg_)

        elif modified_status == 0: # Modify failed. Hit market
            remaining_qty = sa_order_obj.sent_qty - sa_order_obj.filled_qty
            if remaining_qty == 0:
                sa_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
                msg_ = "Order Completed: {}".format(sa_order_obj.sent_order_id)
                sa_order_obj._log_message(main_case=10, sub_case=2, msg=msg_)
                return
        
            else:
                if sa_order_obj.retry_count <  configObject.max_retry_config["place_order"]["max_retry"]:
                    msg_ = "Order Modify Failed. Retrying: {}".format(sa_order_obj.sent_order_id)
                    sa_order_obj._log_message(main_case=10, sub_case=3, msg=msg_)

                    sa_order_obj.retry_count += 1
                    self.trading_application.send_cancel_order(sa_order_obj.sent_order_id)
                    self._build_send_limit_order(sa_order_obj, retry_cnt=sa_order_obj.retry_count+1, curr_state=ThreadOrderState.ORDER_TIMEOUT_MODIFY)
                    sent_order_id = sa_order_obj.sent_order_id
                    self.trading_application.MAIN_THREAD_MESSAGE_QUEUE.put((UpdateMainQueueType.ModifyOrderStatus, (sent_order_id, 1)))
                
                else:
                    sa_order_obj.curr_state = ThreadOrderState.ORDER_STALE
                    msg_ = "Order Modify Failed. Max Retry Reached: {}".format(sa_order_obj)
                    configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "critical")(msg_)

        elif modified_status is None:
            remaining_qty = sa_order_obj.sent_qty - sa_order_obj.filled_qty
            if remaining_qty == 0:
                sa_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED
                msg_ = "Order Completed: {}".format(sa_order_obj.sent_order_id)
                sa_order_obj._log_message(main_case=10, sub_case=5, msg=msg_)
                return

            if time.time() - sa_order_obj.modify_sent_time > configObject.request_timeout_config['place_order']:
                if sa_order_obj.retry_count <  configObject.max_retry_config["place_order"]["max_retry"]:
                    msg_ = "Order Modify Timeout. Retrying: {}".format(sa_order_obj.sent_order_id)
                    sa_order_obj._log_message(main_case=10, sub_case=6, msg=msg_)
                    
                    self.trading_application.send_cancel_order(sa_order_obj.sent_order_id)
                    self._build_send_limit_order(sa_order_obj, retry_cnt=sa_order_obj.retry_count+1, curr_state=ThreadOrderState.ORDER_TIMEOUT_MODIFY)
                    sent_order_id = sa_order_obj.sent_order_id
                    self.trading_application.MAIN_THREAD_MESSAGE_QUEUE.put((UpdateMainQueueType.ModifyOrderStatus, (sent_order_id, 1)))
                
                else:
                    sa_order_obj.curr_state = ThreadOrderState.ORDER_STALE
                    msg_ = "Order Modify Timeout. Max Retry Reached: {}".format(sa_order_obj.retry_count)
                    configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "critical")(msg_)

    ####
    def hard_cancel_order(self, sa_order_obj: SA_THREAD_ORDERS):

        ## Send cancel order
        msg_ = "Hard Cancel Order: {}".format(sa_order_obj.sent_order_id)
        sa_order_obj._log_message(main_case=12, sub_case=1, msg=msg_)

        self.trading_application.send_cancel_order(sa_order_obj.sent_order_id)
        sa_order_obj.curr_state = ThreadOrderState.ORDER_CANCEL_CLOSE_SENT


    def order_cancel_close_sent(self, sa_order_obj: SA_THREAD_ORDERS):
        order_info_obj = None
        cancel_status = None

        sent_order_id = sa_order_obj.sent_order_id
        order_info_obj = self._order_update_dict[sent_order_id]

        if sent_order_id in self._modify_order_status_dict:
            cancel_status = self._modify_order_status_dict[sent_order_id]

        ##        
        if cancel_status == 0:
            sa_order_obj.curr_state = ThreadOrderState.ORDER_CANCEL_CLOSE
            msg_ = "Order Cancel Close Sent Failed: {}".format(sa_order_obj.sent_order_id)
            configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "error")(msg_)

        elif order_info_obj.raw_order_status in [OrderStatusState.CLOSED, OrderStatusState.CANCELLED]:
            if sa_order_obj.filled_qty == sa_order_obj.sent_qty:
                sa_order_obj.curr_state = ThreadOrderState.ORDER_COMPLETED

            else:
                sa_order_obj.curr_state = ThreadOrderState.ORDER_CANCEL_CLOSE
            
            ##
            msg_ = "Current State: {}. Order Cancel Close Sent: {}".format(sa_order_obj.curr_state, sa_order_obj.sent_order_id)
            sa_order_obj._log_message(main_case=11, sub_case=2, msg=msg_)
        ##
        elif (time.time() - sa_order_obj.redis_time) > REDIS_CHECK_INTERVAL:
            self.trading_application.get_order_details_redis(sent_order_id)
            sa_order_obj.redis_time = time.time()
            msg_ = "Order Cancel Close Sent. Waiting for response: {}".format(sa_order_obj.sent_order_id)
            sa_order_obj._log_message(main_case=11, sub_case=3, msg=msg_)

        elif (time.time() - sa_order_obj.cancel_time) > configObject.request_timeout_config['cancel_order']:
            sa_order_obj.curr_state = ThreadOrderState.ORDER_STALE
            msg_ = "Order Cancel Close Sent. Timeout: {}".format(sa_order_obj.sent_order_id)
            configObject.masterlog.get_logger(f"fix_{sa_order_obj.order_params_obj.child_trading_model}", "critical")(msg_)



if __name__ == "__main__":
    
    '''
    1. TimeInForce (59): for 1 GTC works for all orders in Crypto really since there is not Day order, anything that can be cancelled can be considered GTC with CR  
    2. OrdType (40): use "1" when you DON'T give limit/stop price else use "2" for limit/stop orders
    '''
    
    # Load the configuration file
    settings = fix.SessionSettings("fix_engine.cfg")
    storeFactory = fix.FileStoreFactory(settings)
    logFactory = fix.FileLogFactory(settings)
    app = TradingApplication()

    # Start the initiator with the provided settings
    initiator = fix.SocketInitiator(app, storeFactory, settings, logFactory)
    initiator.start()
    
    time.sleep(5)

    # Keep the script running to maintain the connection
    # app.sendSmartPost()
    # app.twap_schedule()
    # app.smart_stop()
    while True:
        time.sleep(45)  

