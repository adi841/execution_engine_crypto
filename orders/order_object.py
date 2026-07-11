
import numpy as np
import datetime as dt
import pytz
from prettytable import PrettyTable
import traceback
from collections import namedtuple, OrderedDict
from typing import Dict
import asyncio
import pandas as pd

from utils.async_utils import async_dump_dust_orders
from server_client.client import ZMQ_TRADING_CLIENT
from config import configObject
from utils.zmq_server_schema import TradeObjectStatus, SideEnum, OrderInfo, OrderInfoMleg, ExecPurpose

import warnings
warnings.filterwarnings("ignore")

if configObject.run_destination in ['magha_som_execution']:
    from orders.parameter_object import init_execution_vaisakha_som_params as init_execution_params
    from orders.parameter_object import pft_take_vaisakha_som_params as pft_take_execution_params
    from orders.parameter_object import stop_loss_vaisakha_som_params as stop_loss_execution_params

elif configObject.run_destination in ['phalguna_mangal_execution']:
    from orders.parameter_object import init_execution_phalguna_mangal_params as init_execution_params
    from orders.parameter_object import pft_take_phalguna_mangal_params as pft_take_execution_params
    from orders.parameter_object import stop_loss_phalguna_mangal_params as stop_loss_execution_params

elif configObject.run_destination in ['chaitra_som_execution']:
    from orders.parameter_object import init_execution_chaitra_som_params as init_execution_params
    from orders.parameter_object import pft_take_chaitra_som_params as pft_take_execution_params
    from orders.parameter_object import stop_loss_chaitra_som_params as stop_loss_execution_params

elif configObject.run_destination in ['vaisakha_som_execution']:
    from orders.parameter_object import init_execution_vaisakha_som_params as init_execution_params
    from orders.parameter_object import pft_take_vaisakha_som_params as pft_take_execution_params
    from orders.parameter_object import stop_loss_vaisakha_som_params as stop_loss_execution_params

else:
    raise ValueError("Invalid run_destination: {}".format(configObject.run_destination))

EPS = 2.220446049250313e-16
EPS = 2.220446049250313e-16
SA_EXEC_STATS = namedtuple('SA_EXEC_STATS', ['avg_price', 'total_qty_executed', 'total_executed_dollar_value'])
MLEG_EXEC_STATS = namedtuple('MLEG_EXEC_STATS', ['avg_price_leg1', 'avg_price_leg2', 'total_qty_executed_leg1', 'total_qty_executed_leg2', 'total_executed_dollar_value_leg1', 'total_executed_dollar_value_leg2', 
                                                'total_sent_qty_leg1', 'total_sent_qty_leg2', 'trading_fee_leg1', 'trading_fee_leg2'])

QUOTE_REVERSAL_INFO = namedtuple('QUOTE_REVERSAL_INFO', ['ts', 'sl', 'atr', 'pft_take', 'atr_sl_mult', 'atr_mult_second_entry_perc'])
MAX_QUOTE_REVERSAL_DICT_SIZE = 15 # 15 different timestamps

class profitTake_stopLoss_order(object):
    def __init__(self, order_id, signal_id, order_details, qty_, price, exec_purpose, order_type, trading_model, side: SideEnum, signal_time, symbol, lot_size):

        self.order_id = order_id
        self.signal_id = signal_id
        self.qty = qty_
        self.price = price
        self.exec_purpose = exec_purpose
        self.order_type = order_type
        self.trading_model = trading_model
        self.last_update = None
        self.is_completed = False
        self.side : SideEnum = side
        self.signal_time = signal_time
        self.symbol = symbol
        order_details: OrderInfo
        self.order_dict : Dict[str:OrderInfo] = {order_id: order_details}
        self.lot_size = lot_size

    def __str__(self):
        x = PrettyTable()
        x.field_names = ["Attribute", "Value"]

        # Automatically add all attributes
        for attr, value in self.__dict__.items():
            if attr.startswith("__") or attr.startswith("_"):
                continue
            ##
            x.add_row([attr, value])
        
        return str(x)

    @property
    def curr_status(self):
        return self.order_dict[self.order_id].trd_obj_status

    @property
    def order_details(self):
        return self.order_dict[self.order_id]

    ##
    async def exec_stats(self):
        try:
            self.avg_price, self.total_qty_executed, self.total_executed_dollar_value = get_sa_exec_stats(self.order_dict, self.trading_model, self.side, self.lot_size, second_trade_executed=False, second_trade_order_set=set())

            msg_ = 'PB/SL: Type: {}, total_qty_executed: {}, total_executed_dollar_value: {}, avg_price: {}'.format(self.order_type, self.total_qty_executed, self.total_executed_dollar_value, self.avg_price)
            configObject.masterlog.get_logger(self.trading_model, 'info')(msg_)

            if self.total_qty_executed < EPS:
                msg_ = 'PB/SL: total_qty_executed is less than eps. {}'.format(self.total_qty_executed)
                configObject.masterlog.get_logger(self.trading_model, 'info')(msg_)
                return None
            
            ###
            try:
                signal_time = get_signal_time(self.order_dict[self.order_id].updated_time)
            except Exception as e:
                tb = traceback.format_exc()
                msg_ = 'Error in getting signal_time: {}'.format(tb)
                configObject.masterlog.get_logger(self.trading_model, 'error')(msg_)

                signal_time = get_signal_time(self.signal_time)

            ##
            order_id_ls = [x for x in self.order_dict.keys()]

            ## Dump into execution db            
            _ = await dump_exec_stats(
                            signal_time=signal_time, child_trading_model=self.trading_model, security_symbol=self.symbol, signal_price=self.price, \
                            avg_exec_price=self.avg_price, quantity=self.total_qty_executed, signal_id=int(self.signal_id), exec_value=self.total_executed_dollar_value, \
                            side=self.side, exec_purpose = self.exec_purpose, order_type=self.order_type, order_ids=order_id_ls
                            )
        
        except:
            tb = traceback.format_exc()
            msg_ = 'Error in exec_stats: {}'.format(tb)
            configObject.masterlog.get_logger(self.trading_model, 'critical')(msg_)
            

#####
class profitTake_stopLoss_orderMleg(object):
    def __init__(self, order_id, signal_id, order_details, qty1, qty2, price, exec_purpose, order_type, trading_model, side1, signal_time, symbol1, symbol2, lot_size1, lot_size2):

        self.order_id = order_id
        self.signal_id = signal_id
        self.qty1 = qty1
        self.qty2 = qty2
        self.price = price
        self.exec_purpose = exec_purpose
        self.order_type = order_type
        self.trading_model = trading_model
        self.last_update = None
        self.is_completed = False
        self.side1 = side1
        self.signal_time = signal_time
        self.symbol1 = symbol1
        self.symbol2 = symbol2
        order_details: OrderInfoMleg
        self.order_dict : Dict[str:OrderInfoMleg] = {order_id: order_details}
        self.exec_purpose = exec_purpose
        self.lot_size1 = lot_size1
        self.lot_size2 = lot_size2

    def __str__(self):
        x = PrettyTable()
        x.field_names = ["Attribute", "Value"]

        # Automatically add all attributes
        for attr, value in self.__dict__.items():
            if attr.startswith("__") or attr.startswith("_"):
                continue
            ##
            x.add_row([attr, value])
        
        return str(x)

    @property
    def curr_status(self):
        return self.order_dict[self.order_id].trd_obj_status

    @property
    def order_details(self):
        return self.order_dict[self.order_id]

    async def exec_stats(self):
        mleg_exec_info : MLEG_EXEC_STATS = get_mleg_exec_stats_som(self.order_dict, self.trading_model, self.side1, lot_size1=self.lot_size1, lot_size2=self.lot_size2, second_trade_executed=False, second_trade_order_set=set())
        
        self.avg_price_leg1 = mleg_exec_info.avg_price_leg1
        self.avg_price_leg2 = mleg_exec_info.avg_price_leg2
        self.total_qty_executed_leg1 = mleg_exec_info.total_qty_executed_leg1
        self.total_qty_executed_leg2 = mleg_exec_info.total_qty_executed_leg2
        self.total_executed_dollar_value_leg1 = mleg_exec_info.total_executed_dollar_value_leg1
        self.total_executed_dollar_value_leg2 = mleg_exec_info.total_executed_dollar_value_leg2

        ##
        self.avg_price = self.avg_price_leg1 / (self.avg_price_leg2 + EPS)
        
        msg_ = f'PB/SL EXEC: side1: {self.side1}, total_qty_executed_leg1: {self.total_qty_executed_leg1}, total_executed_dollar_value_leg1: {self.total_executed_dollar_value_leg1}, avg_price_leg1: {self.avg_price_leg1}'
        msg_ += f' total_qty_executed_leg2: {self.total_qty_executed_leg2}, total_executed_dollar_value_leg2: {self.total_executed_dollar_value_leg2}, avg_price_leg2: {self.avg_price_leg2}'
        msg_ += f' signal_time: {self.signal_time}, signal_id: {self.signal_id}'
        configObject.masterlog.get_logger(self.trading_model, "info")(msg_)

        ## Dump into execution db
        side2 = SideEnum.SELL if self.side1 == SideEnum.BUY else SideEnum.BUY
        
        # signal_time = get_signal_time(self.signal_time)
        try:
            signal_time = get_signal_time(self.order_dict[self.order_id].updated_time)
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = 'Error in getting signal_time: {}'.format(tb)
            configObject.masterlog.get_logger(self.trading_model, 'error')(msg_)
            
            signal_time = get_signal_time(self.signal_time)
        
        ##
        order_ids = [x for x in self.order_dict.keys()]

        ## FIX THE SIDE
        try:
            _ = await dump_exec_stats(
                    signal_time=signal_time, child_trading_model=self.trading_model, security_symbol=self.symbol1, signal_price=self.avg_price_leg1, avg_exec_price=self.avg_price_leg1, \
                    quantity=self.total_qty_executed_leg1, signal_id=self.signal_id, exec_value=self.total_executed_dollar_value_leg1, side=self.side1, \
                    exec_purpose = self.exec_purpose, order_type=self.order_type, order_ids=order_ids, pair_ratio=self.price, trading_fee=mleg_exec_info.trading_fee_leg1)
            
            ## Sleep for 1 sec as to avoid timestamp conflict Primary key (timestamp, signal_id)
            await asyncio.sleep(1)
            _ = await dump_exec_stats(
                    signal_time=signal_time, child_trading_model=self.trading_model, security_symbol=self.symbol2, signal_price=self.avg_price_leg2, avg_exec_price=self.avg_price_leg2, \
                    quantity=self.total_qty_executed_leg2, signal_id=self.signal_id, exec_value=self.total_executed_dollar_value_leg2, side=side2, \
                    exec_purpose = self.exec_purpose, order_type=self.order_type, order_ids=order_ids, pair_ratio=self.price, trading_fee=mleg_exec_info.trading_fee_leg2)

        except:
            tb = traceback.format_exc()
            msg_ = 'Error in exec_stats: {}'.format(tb)
            configObject.masterlog.get_logger(self.trading_model, 'error')(msg_)
            

class BaseOrderObject(object):
    def __init__(self, signal_price, signal, signal_time, signal_floor_time, signal_id, trading_model, init_exec_params, pft_take_params, stop_loss_params, exit_exec_params, second_entry_exec_params, off_hours_exec_params, \
                strategy_type, execution_type, account, destination, client_id, exchange, trading_params, is_pb_sl, initial_stop_loss, second_entry_perc_away, init_order_tag):
        
        self.signal_price = signal_price
        self.signal = signal
        self.signal_time = signal_time
        self.signal_floor_time = signal_floor_time
        self.signal_id = signal_id
        self.trading_model = trading_model
        self.init_execution_params : init_execution_params = init_exec_params
        self.pft_take_params : pft_take_execution_params | None = pft_take_params
        self.stop_loss_params : stop_loss_execution_params | None = stop_loss_params
        self.exit_exec_params : init_execution_params | None = exit_exec_params
        self.second_entry_exec_params : init_execution_params | None = second_entry_exec_params
        self.off_hours_exec_params : init_execution_params | None = off_hours_exec_params
        self.strategy_type = strategy_type
        self.execution_type = execution_type # 1. Normal with signal 2. With QTY
        self.account = account
        self.destination = destination
        self.client_id = client_id
        self.exchange = exchange
        self.trading_params = trading_params
        self.is_pb_sl = is_pb_sl
        self.initial_stop_loss = initial_stop_loss
        self.second_entry_perc_away = second_entry_perc_away
        self.init_order_tag = init_order_tag # Order tag for 1st entry/exit

        ## COMMON FOR BOTH SA AND MLEG
        self.second_trade_order_id = None
        self.second_trade_executed = False
        self.second_entry_limit_price = None
        self.second_entry_order_tag = None # Order tag for 2nd entry
        self.second_entry_order_set = set()
        self.quote_reversal_info_dict = OrderedDict()

        ## Error state timer
        self.error_state_timer = None
    
    def update_quote_reversal_info(self, ts: pd.Timestamp, sl, atr, pft_take, atr_sl_mult, atr_mult_second_entry_perc, is_first_entry_executed):
        ####
        if is_first_entry_executed:
            last_key = next(reversed(self.quote_reversal_info_dict))
            value : QUOTE_REVERSAL_INFO = self.quote_reversal_info_dict[last_key]
            prev_atr = value.atr
            atr = max(atr, prev_atr)
            self.second_entry_perc_away = atr_mult_second_entry_perc * atr/100
            self.second_entry_sl = atr_sl_mult * atr / 100

        ##
        self.quote_reversal_info_dict[ts] = QUOTE_REVERSAL_INFO(ts, sl, atr, pft_take, atr_sl_mult, atr_mult_second_entry_perc)

        ##
        if len(self.quote_reversal_info_dict) > MAX_QUOTE_REVERSAL_DICT_SIZE:
            self.quote_reversal_info_dict.popitem(last=False)
    
    def update_order_tag_second_entry(self, second_entry_order_tag: str):
        self.second_entry_order_tag = second_entry_order_tag


class order_object(BaseOrderObject):
    def __init__(self, symbol, signal_price, signal, signal_time, signal_floor_time, signal_id, trading_model, init_exec_params, pft_take_params, stop_loss_params, exit_exec_params, \
                 second_entry_exec_params, off_hours_exec_params, min_order_size, tick_round, tick_size, lot_size, min_qty_increment, strategy_type, execution_type, expected_qty, account, destination, client_id, exchange, \
                 trading_params, is_pb_sl, initial_stop_loss, init_order_tag, second_entry_perc_away=None, underlying_symbol: str = None):
        
        super().__init__(signal_price=signal_price, 
                    signal=signal, 
                    signal_time=signal_time, 
                    signal_floor_time=signal_floor_time, 
                    signal_id=signal_id, 
                    trading_model=trading_model, 
                    init_exec_params=init_exec_params, 
                    pft_take_params=pft_take_params, 
                    stop_loss_params=stop_loss_params,
                    exit_exec_params=exit_exec_params,
                    second_entry_exec_params=second_entry_exec_params,
                    off_hours_exec_params=off_hours_exec_params,
                    strategy_type=strategy_type, 
                    execution_type=execution_type, 
                    account=account, 
                    destination=destination, 
                    client_id=client_id, 
                    exchange=exchange, 
                    trading_params=trading_params, 
                    is_pb_sl=is_pb_sl, 
                    initial_stop_loss=initial_stop_loss, 
                    init_order_tag=init_order_tag,
                    second_entry_perc_away=second_entry_perc_away) 
        
        ########
        self.symbol = symbol
        self.underlying_symbol = underlying_symbol
        
        self.min_order_size = min_order_size
        self.tick_round = tick_round
        self.tick_size = tick_size
        self.lot_size = lot_size
        self.min_qty_increment = min_qty_increment # order size increment. (order multiple)
        self.order_qty_round = len(str(float(self.min_qty_increment)).split(".")[1])
        self.position = signal
        self.strategy_type = strategy_type

        self.expected_qty = expected_qty

        #########
        self.current_price = signal_price # in case shm price is None or 0
        self.order_id = None
        self.place_order_flag = None
        self.init_order_sent_time : dt.datetime = None
        self.side : SideEnum = None
        self.total_qtty = None
        self.intial_total_qtty = None
        self.status = TradeObjectStatus.INIT
        self.init_place_ord_obj = None

        self.avg_price = None
        self.total_qty_executed = 0
        self.total_executed_dollar_value = 0

        self.order_id_dict : Dict[str:OrderInfo] = {} # key: orderId, value: OrderInfo

        self.hit_market = True # Flag used when modifying stop loss order

        self.stop_loss_order_object : profitTake_stopLoss_order = None
        self.profit_take_order_object : profitTake_stopLoss_order = None

        self.pending_qty = None
        self.executed_qty = None ## sigalDiff * totalEquitys

        #### STORING net side
        self.qty_side_dict = {}            

        ## goFlat flag
        self.go_flat = False
        if expected_qty == 0:
            self.go_flat = True

    def __str__(self):
        x = PrettyTable()
        x.field_names = ["Attribute", "Value"]

        # Automatically add all attributes
        for attr, value in self.__dict__.items():
            if attr.startswith("__") or attr.startswith("_"):
                continue
            ##
            x.add_row([attr, value])
        
        return str(x)

    def _get_executed_info_str(self):
        msg_ = f"TOTAL EXECUTED: {self.symbol} {self.total_qty_executed}  {self.total_executed_dollar_value}  {self.avg_price}"
        return msg_

    async def calculate_exec_stats(self):
        sa_exec_info : SA_EXEC_STATS = get_sa_exec_stats(self.order_id_dict, self.trading_model, self.side, self.lot_size, second_trade_executed=self.second_trade_executed, 
                                                         second_trade_order_set=self.second_entry_order_set)
        
        ## Dump into execution db
        signal_time = get_signal_time(self.signal_floor_time)
        
        ## FIX THE SIDE
        exec_purpose = ExecPurpose.SA_INIT_EXEC_ENTRY if self.go_flat == False else ExecPurpose.SA_INIT_EXEC_EXIT
        order_id_ls = [x for x in self.order_id_dict.keys() if x not in self.second_entry_order_set]
        if self.second_trade_executed:
            exec_purpose = ExecPurpose.SA_INIT_EXEC_2ND_ENTRY
            order_id_ls = list(self.second_entry_order_set)

            ###
            self.avg_price = (sa_exec_info.avg_price * sa_exec_info.total_executed_dollar_value + self.avg_price * self.total_executed_dollar_value) / (sa_exec_info.total_executed_dollar_value + self.total_executed_dollar_value + EPS)
            self.total_qty_executed += sa_exec_info.total_qty_executed
            self.total_executed_dollar_value += sa_exec_info.total_executed_dollar_value

            ###
            msg_ = 'INIT EXEC 2nd trade: side: {}, total_qty_executed: {}, total_executed_dollar_value: {}, avg_price: {}'.format(self.side, sa_exec_info.total_qty_executed, sa_exec_info.total_executed_dollar_value, sa_exec_info.avg_price)
        
        else:
            self.avg_price = sa_exec_info.avg_price
            self.total_qty_executed = sa_exec_info.total_qty_executed
            self.total_executed_dollar_value  = sa_exec_info.total_executed_dollar_value
            msg_ = ""

        ####
        msg_ += '\nINIT EXEC: side: {}, total_qty_executed: {}, total_executed_dollar_value: {}, avg_price: {}'.format(self.side, self.total_qty_executed, self.total_executed_dollar_value, self.avg_price)        
        configObject.masterlog.get_logger(self.trading_model, "info")(msg_)

        try:
            _ = await dump_exec_stats(
                    signal_time=signal_time, child_trading_model=self.trading_model, security_symbol=self.symbol, signal_price=self.signal_price, avg_exec_price=sa_exec_info.avg_price, \
                    quantity=sa_exec_info.total_qty_executed, signal_id=self.signal_id, exec_value=sa_exec_info.total_executed_dollar_value, side=self.side, \
                    exec_purpose = exec_purpose, order_type=self.init_execution_params.order_type, order_ids = order_id_ls)

        except:
            tb = traceback.format_exc()
            msg_ = 'Error in exec_stats: {}'.format(tb)
            configObject.masterlog.get_logger(self.trading_model, 'error')(msg_)


##
class order_objectMleg(BaseOrderObject):

    def __init__(self, symbol1, symbol2, signal_price, signal_price1, signal_price2, signal, signal_time, signal_floor_time, signal_id, trading_model, init_exec_params, pft_take_params, \
                 stop_loss_params, exit_exec_params, second_entry_exec_params, off_hours_exec_params, min_order_size1, tick_round1, tick_size1, lot_size1, min_qty_increment1, min_order_size2, tick_round2, tick_size2, lot_size2, min_qty_increment2, \
                strategy_type, execution_type, expected_qty1, expected_qty2, account, destination, client_id, exchange, trading_params, is_pb_sl, initial_stop_loss, init_order_tag, second_entry_perc_away=None, \
                underlying1_symbol: str = None, underlying2_symbol: str = None):

        super().__init__(signal_price=signal_price, # This will be A/B ratio in case of Mleg
                    signal=signal, 
                    signal_time=signal_time, 
                    signal_floor_time=signal_floor_time, 
                    signal_id=signal_id, 
                    trading_model=trading_model, 
                    init_exec_params=init_exec_params, 
                    pft_take_params=pft_take_params, 
                    stop_loss_params=stop_loss_params,
                    exit_exec_params=exit_exec_params,
                    second_entry_exec_params=second_entry_exec_params,
                    off_hours_exec_params=off_hours_exec_params,
                    strategy_type=strategy_type, 
                    execution_type=execution_type, 
                    account=account, 
                    destination=destination, 
                    client_id=client_id, 
                    exchange=exchange, 
                    trading_params=trading_params, 
                    is_pb_sl=is_pb_sl, 
                    initial_stop_loss=initial_stop_loss, 
                    init_order_tag=init_order_tag,
                    second_entry_perc_away=second_entry_perc_away) 
        '''
        Object to store order information

        Parameters
        ----------
        place_order : bool
            True if order is placed, False if not
        
        signal_diff: int 
            
        
        '''
        self.signal_price1 = signal_price1
        self.signal_price2 = signal_price2
        
        self.symbol1 = symbol1
        self.symbol2 = symbol2

        self.underlying1_symbol = underlying1_symbol
        self.underlying2_symbol = underlying2_symbol

        ##        
        self.min_order_size1 = min_order_size1
        self.tick_round1 = tick_round1
        self.tick_size1 = tick_size1
        self.lot_size1 = lot_size1
        self.min_qty_increment1 = min_qty_increment1

        self.min_order_size2 = min_order_size2
        self.tick_round2 = tick_round2
        self.tick_size2 = tick_size2
        self.lot_size2 = lot_size2
        self.min_qty_increment2 = min_qty_increment2

        self.order_qty_round1 = len(str(float(self.min_qty_increment1)).split(".")[1])
        self.order_qty_round2 = len(str(float(self.min_qty_increment2)).split(".")[1])

        self.position = signal
        self.expected_qty1 = expected_qty1
        self.expected_qty2 = expected_qty2

        #########
        self.current_price = signal_price
        self.order_id = None
        self.place_order_flag = None
        self.init_order_sent_time : dt.datetime = None
        self.side1 : SideEnum = None
        self.side2 : SideEnum = None
        self.total_qtty = None
        self.intial_total_qtty = None
        self.status = TradeObjectStatus.INIT
        self.init_place_ord_obj = None

        self.avg_price_leg1 = None
        self.avg_price_leg2 = None
        self.total_qty_executed_leg1 = 0
        self.total_qty_executed_leg2 = 0
        self.total_executed_dollar_value_leg1 = 0
        self.total_executed_dollar_value_leg2 = 0

        self.order_id_dict : Dict[str:OrderInfoMleg] = {} # key: orderId, value: OrderInfo
        
        self.stop_loss_order_object : profitTake_stopLoss_orderMleg = None
        self.profit_take_order_object : profitTake_stopLoss_orderMleg = None

        self.pending_qty = None
        self.executed_qty1 = None ## sigalDiff * totalEquitys
        self.executed_qty2 = None ## sigalDiff * totalEquitys

        #### STORING net side
        self.qty_side_dict = {}            

        ## goFlat flag
        self.go_flat = False
        if self.expected_qty1 == 0:
            self.go_flat = True

    def __str__(self):
        x = PrettyTable()
        x.field_names = ["Attribute", "Value"]

        # Automatically add all attributes
        for attr, value in self.__dict__.items():
            if attr.startswith("__") or attr.startswith("_"):
                continue
            ##
            x.add_row([attr, value])
        
        return str(x)
    
    def _get_executed_info_str(self):
        msg_ = f"TOTAL EXECUTED: {self.symbol1} {self.total_qty_executed_leg1}  {self.total_executed_dollar_value_leg1}  {self.avg_price_leg1}"
        msg_ += f" {self.symbol2} {self.total_qty_executed_leg2}  {self.total_executed_dollar_value_leg2}  {self.avg_price_leg2}"
        return msg_

    async def calculate_exec_stats(self):
        mleg_exec_info : MLEG_EXEC_STATS = get_mleg_exec_stats(self.order_id_dict, self.trading_model, self.side1, lot_size1=self.lot_size1, lot_size2=self.lot_size2, 
                                                               second_trade_executed=self.second_trade_executed, second_trade_order_set=self.second_entry_order_set)
                                                                                  
        exec_purpose = ExecPurpose.PAIRS_INIT_EXEC_ENTRY if self.go_flat == False else ExecPurpose.PAIRS_INIT_EXEC_EXIT
        order_id_ls = [x for x in self.order_id_dict.keys() if x not in self.second_entry_order_set]
        if self.second_trade_executed:
            exec_purpose = ExecPurpose.PAIRS_INIT_EXEC_2ND_ENTRY
            order_id_ls = list(self.second_entry_order_set)
            order_tag = self.second_entry_order_tag

            self.avg_price_leg1 = (mleg_exec_info.avg_price_leg1 * mleg_exec_info.total_executed_dollar_value_leg1 + self.avg_price_leg1 * self.total_executed_dollar_value_leg1) / (mleg_exec_info.total_executed_dollar_value_leg1 + self.total_executed_dollar_value_leg1 + EPS)
            self.avg_price_leg2 = (mleg_exec_info.avg_price_leg2 * mleg_exec_info.total_executed_dollar_value_leg2 + self.avg_price_leg2 * self.total_executed_dollar_value_leg2) / (mleg_exec_info.total_executed_dollar_value_leg2 + self.total_executed_dollar_value_leg2 + EPS)

            self.total_qty_executed_leg1 += mleg_exec_info.total_qty_executed_leg1
            self.total_qty_executed_leg2 += mleg_exec_info.total_qty_executed_leg2

            self.total_executed_dollar_value_leg1 += mleg_exec_info.total_executed_dollar_value_leg1
            self.total_executed_dollar_value_leg2 += mleg_exec_info.total_executed_dollar_value_leg2

            msg_ = 'INIT EXEC 2nd trade: side1: {}, total_qty_executed_leg1: {}, total_executed_dollar_value_leg1: {}, avg_price_leg1: {}'.format(self.side1, self.total_qty_executed_leg1, self.total_executed_dollar_value_leg1, self.avg_price_leg1)
            msg_ += f' side2: {self.side2}, total_qty_executed_leg2: {self.total_qty_executed_leg2}, total_executed_dollar_value_leg2: {self.total_executed_dollar_value_leg2}, avg_price_leg2: {self.avg_price_leg2}'

        else:
            order_tag = self.init_order_tag
            
            self.avg_price_leg1 = mleg_exec_info.avg_price_leg1
            self.avg_price_leg2 = mleg_exec_info.avg_price_leg2
            self.total_qty_executed_leg1 = mleg_exec_info.total_qty_executed_leg1
            self.total_qty_executed_leg2 = mleg_exec_info.total_qty_executed_leg2
            self.total_executed_dollar_value_leg1 = mleg_exec_info.total_executed_dollar_value_leg1
            self.total_executed_dollar_value_leg2 = mleg_exec_info.total_executed_dollar_value_leg2
            msg_ = ""

        if self.go_flat:
            side1 = "buy" if self.side1 == SideEnum.BUY else "sell"
            side2 = "buy" if self.side2 == SideEnum.BUY else "sell"
            
            await async_dump_dust_orders(id=self.trading_model, symbol=self.symbol1, side=side1, sent_qty=mleg_exec_info.total_sent_qty_leg1, executed_qty=self.total_qty_executed_leg1, price=self.avg_price_leg1, source="order_objectMleg")
            await async_dump_dust_orders(id=self.trading_model, symbol=self.symbol2, side=side2, sent_qty=mleg_exec_info.total_sent_qty_leg2, executed_qty=self.total_qty_executed_leg2, price=self.avg_price_leg2, source="order_objectMleg")

        ##
        self.avg_price = self.avg_price_leg1 / (self.avg_price_leg2 + EPS)

        if (self.avg_price > (self.signal_price * 1.5)) or (self.avg_price < (self.signal_price * 0.5)):
            msg_ = 'Avg price is not in range of signal price:. {}  {}'.format(self.signal_price, self.avg_price)
            configObject.masterlog.get_logger(self.trading_model, "critical")(msg_)
            self.avg_price = self.signal_price

        msg_ += f'\nINIT EXEC: side1: {self.side1}, total_qty_executed_leg1: {self.total_qty_executed_leg1}, total_executed_dollar_value_leg1: {self.total_executed_dollar_value_leg1}, avg_price_leg1: {self.avg_price_leg1}'
        msg_ += f' side2: {self.side2}, total_qty_executed_leg2: {self.total_qty_executed_leg2}, total_executed_dollar_value_leg2: {self.total_executed_dollar_value_leg2}, avg_price_leg2: {self.avg_price_leg2}'
        msg_ += f' signal_price1: {self.signal_price1}, signal_price2: {self.signal_price2}'
        msg_ += f' signal_time: {self.signal_floor_time}, signal_id: {self.signal_id}'
        configObject.masterlog.get_logger(self.trading_model, "info")(msg_)

        ## Dump into execution db
        signal_time = get_signal_time(self.signal_floor_time)

        ## FIX THE SIDE
        try:
            _ = await dump_exec_stats(
                    signal_time=signal_time, child_trading_model=self.trading_model, security_symbol=self.symbol1, signal_price=self.signal_price1, avg_exec_price=mleg_exec_info.avg_price_leg1, \
                    quantity=mleg_exec_info.total_qty_executed_leg1, signal_id=self.signal_id, exec_value=mleg_exec_info.total_executed_dollar_value_leg1, side=self.side1, \
                    exec_purpose = exec_purpose, order_type=self.init_execution_params.order_type, order_ids = order_id_ls, pair_ratio=self.signal_price, trading_fee=mleg_exec_info.trading_fee_leg1, 
                    order_tag=order_tag)
            
            ## Sleep for 1 sec as to avoid timestamp conflict Primary key (timestamp, signal_id)
            await asyncio.sleep(1)

            _ = await dump_exec_stats(
                    signal_time=signal_time, child_trading_model=self.trading_model, security_symbol=self.symbol2, signal_price=self.signal_price2, avg_exec_price=mleg_exec_info.avg_price_leg2, \
                    quantity=mleg_exec_info.total_qty_executed_leg2, signal_id=self.signal_id, exec_value=mleg_exec_info.total_executed_dollar_value_leg2, side=self.side2, \
                    exec_purpose = exec_purpose, order_type=self.init_execution_params.order_type, order_ids = order_id_ls, pair_ratio=self.signal_price, trading_fee=mleg_exec_info.trading_fee_leg2, 
                    order_tag=order_tag)

        except:
            tb = traceback.format_exc()
            msg_ = 'Error in exec_stats: {}'.format(tb)
            configObject.masterlog.get_logger(self.trading_model, 'error')(msg_)


##############
def get_signal_time(signal_time):
    if isinstance(signal_time, dt.datetime):
        signal_time = signal_time.replace(tzinfo=pytz.timezone("UTC"))
    elif isinstance(signal_time, pd.Timestamp):
        if signal_time.tzinfo is None:
            signal_time = signal_time.tz_localize(pytz.timezone("UTC"))
    
    return signal_time


def get_sa_exec_stats(order_id_dict, trading_model, side, lot_size, second_trade_executed: bool, second_trade_order_set: set):
    avg_price = 0
    total_qty_executed = 0
    total_executed_dollar_value = 0

    num_open_orders = 0
    for cl_order_id, item in order_id_dict.items():
        item: OrderInfo

        if second_trade_executed and (cl_order_id not in second_trade_order_set):
            continue
        
        msg_ = "Order: {}  {}".format(cl_order_id, item)
        configObject.masterlog.get_logger(trading_model, "info")(msg_)

        if item.executed_qty is None and item.order_status_state == TradeObjectStatus.CANCELLED:
            msg_ = 'executed_qty is None. {}  {}'.format(trading_model, item)
            configObject.masterlog.get_logger(trading_model, "warning")(msg_)
            continue
        
        if num_open_orders > 1:
            msg_ = 'More than 1 open orders. NOT POSSIBLE {}'.format(trading_model)
            configObject.masterlog.get_logger(trading_model, "critical")(msg_)

        try:
            if item.side == side:
                total_qty_executed += float(item.executed_qty)
                total_executed_dollar_value += float(item.executed_qty) * float(item.avg_price) * lot_size
            
            ## For stop loss and profit take orders
            elif item.side != side:
                msg_ = 'side is not same as signal side. {}  {}'.format(cl_order_id, item)
                configObject.masterlog.get_logger(trading_model, "critical")(msg_)
        
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = 'Error in calculate_exec_stats: {}'.format(tb_)
            configObject.masterlog.get_logger(trading_model, "critical")(msg_)
            
        
    ####
    avg_price = total_executed_dollar_value / ((total_qty_executed + EPS) * lot_size)
    return SA_EXEC_STATS(avg_price=avg_price, total_qty_executed=total_qty_executed, total_executed_dollar_value=total_executed_dollar_value)



def get_mleg_exec_stats(order_id_dict, trading_model, side1, lot_size1, lot_size2, second_trade_executed: bool, second_trade_order_set: set):
    avg_price_leg1 = 0
    avg_price_leg2 = 0

    total_qty_executed_leg1 = 0
    total_qty_executed_leg2 = 0

    total_executed_dollar_value_leg1 = 0
    total_executed_dollar_value_leg2 = 0

    total_trading_fee_leg1 = 0
    total_trading_fee_leg2 = 0

    total_sent_qty_leg1 = 0
    total_sent_qty_leg2 = 0

    for cl_order_id, item in order_id_dict.items():
        item: OrderInfoMleg

        if second_trade_executed and (cl_order_id not in second_trade_order_set):
            continue

        ####
        msg_ = "Order: {}  {}".format(cl_order_id, item)
        configObject.masterlog.get_logger(trading_model, "info")(msg_)
        try:
            if item.side1 == side1:
                total_qty_executed_leg1 += float(item.executed_qty1)
                # total_executed_dollar_value_leg1 += float(item.executed_qty1) * float(item.avg_price1) * lot_size1
                total_trading_fee_leg1 += float(item.fees1)

                ##
                total_qty_executed_leg2 += float(item.executed_qty2)
                # total_executed_dollar_value_leg2 += float(item.executed_qty2) * float(item.avg_price2) * lot_size2
                total_trading_fee_leg2 += float(item.fees2)

                total_executed_dollar_value_leg1 += float(item.executed_qty1) * float(item.avg_price1) * lot_size1
                total_executed_dollar_value_leg2 += float(item.executed_qty2) * float(item.avg_price2) * lot_size2

                total_sent_qty_leg1 += float(item.sent_qty1)
                total_sent_qty_leg2 += float(item.sent_qty2)

            ## For stop loss and profit take orders
            elif item.side1 != side1:
                msg_ = 'side is not same as signal side. {}  {}'.format(cl_order_id, item)
                configObject.masterlog.get_logger(trading_model, "critical")(msg_)
        
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = 'Error in calculate_exec_stats: {}'.format(tb_)
            configObject.masterlog.get_logger(trading_model, "critical")(msg_)
    
    ##
    avg_price_leg1 = total_executed_dollar_value_leg1 / ((total_qty_executed_leg1 + EPS) * lot_size1)
    avg_price_leg2 = total_executed_dollar_value_leg2 / ((total_qty_executed_leg2 + EPS) * lot_size2)

    ##
    return MLEG_EXEC_STATS(avg_price_leg1=avg_price_leg1, avg_price_leg2=avg_price_leg2, total_qty_executed_leg1=total_qty_executed_leg1, total_qty_executed_leg2=total_qty_executed_leg2, 
            total_sent_qty_leg1=total_sent_qty_leg1, total_sent_qty_leg2=total_sent_qty_leg2, total_executed_dollar_value_leg1=total_executed_dollar_value_leg1, total_executed_dollar_value_leg2=total_executed_dollar_value_leg2, 
            trading_fee_leg1=total_trading_fee_leg1, trading_fee_leg2=total_trading_fee_leg2)



def __old_get_mleg_exec_stats(order_id_dict, trading_model, side1, lot_size1, lot_size2, second_trade_executed: bool, second_trade_order_set: set):
    """
    Previous implementation of get_mleg_exec_stats_som when dollar value was used instead of quantity
    """
    avg_price_leg1 = 0
    avg_price_leg2 = 0

    total_qty_executed_leg1 = 0
    total_qty_executed_leg2 = 0

    total_executed_dollar_value_leg1 = 0
    total_executed_dollar_value_leg2 = 0

    total_trading_fee_leg1 = 0
    total_trading_fee_leg2 = 0
    
    total_sent_qty_leg1 = 0
    total_sent_qty_leg2 = 0

    leg1_price_quantity_map = {}
    leg2_price_quantity_map = {}
    for cl_order_id, item in order_id_dict.items():
        item: OrderInfoMleg

        if second_trade_executed and (cl_order_id not in second_trade_order_set):
            continue

        ####
        msg_ = "Order: {}  {}".format(cl_order_id, item)
        configObject.masterlog.get_logger(trading_model, "info")(msg_)
        try:
            if item.side1 == side1:
                total_qty_executed_leg1 += float(item.executed_qty1)
                # total_executed_dollar_value_leg1 += float(item.executed_qty1) * float(item.avg_price1) * lot_size1
                total_trading_fee_leg1 += float(item.fees1)
                leg1_price_quantity_map.setdefault(item.avg_price1, []).append(item.executed_qty1)

                ##
                total_qty_executed_leg2 += float(item.executed_qty2)
                # total_executed_dollar_value_leg2 += float(item.executed_qty2) * float(item.avg_price2) * lot_size2
                total_trading_fee_leg2 += float(item.fees2)

                ##
                total_sent_qty_leg1 += float(item.sent_qty1)
                total_sent_qty_leg2 += float(item.sent_qty2)

                total_executed_dollar_value_leg1 += abs(item.executed_qty1)
                total_executed_dollar_value_leg2 += abs(item.executed_qty2)
                leg2_price_quantity_map.setdefault(item.avg_price2, []).append(item.executed_qty2)

            ## For stop loss and profit take orders
            elif item.side1 != side1:
                msg_ = 'side is not same as signal side. {}  {}'.format(cl_order_id, item)
                configObject.masterlog.get_logger(trading_model, "critical")(msg_)
        
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = 'Error in calculate_exec_stats: {}'.format(tb_)
            configObject.masterlog.get_logger(trading_model, "critical")(msg_)
    
    ## avg_price1, avg_price2 is the vwap of key,value pairs in leg1_price_quantity_map, leg2_price_quantity_map
    avg_price_leg1 = sum(key * sum(value) for key, value in leg1_price_quantity_map.items()) / (sum([sum(value) for value in leg1_price_quantity_map.values()])+EPS)
    avg_price_leg2 = sum(key * sum(value) for key, value in leg2_price_quantity_map.items()) / (sum([sum(value) for value in leg2_price_quantity_map.values()])+EPS)

    ##
    return MLEG_EXEC_STATS(avg_price_leg1=avg_price_leg1, avg_price_leg2=avg_price_leg2, total_qty_executed_leg1=total_qty_executed_leg1, total_qty_executed_leg2=total_qty_executed_leg2, 
            total_executed_dollar_value_leg1=total_executed_dollar_value_leg1, total_executed_dollar_value_leg2=total_executed_dollar_value_leg2, 
            total_sent_qty_leg1=total_sent_qty_leg1, total_sent_qty_leg2=total_sent_qty_leg2, trading_fee_leg1=total_trading_fee_leg1, trading_fee_leg2=total_trading_fee_leg2)
            

##
async def dump_exec_stats(**kwargs):
    side_str = "buy" if kwargs["side"] == SideEnum.BUY else "sell"
    data_dict = {"signal_time": kwargs["signal_time"], "child_trading_model": kwargs["child_trading_model"], "security_symbol": kwargs["security_symbol"], \
                "signal_price": kwargs["signal_price"], "avg_exec_price": kwargs["avg_exec_price"], "quantity": kwargs["quantity"], "signal_id": kwargs["signal_id"], \
                "exec_value": kwargs["exec_value"], "side": side_str, "order_type": kwargs['order_type'], "exec_purpose": kwargs['exec_purpose'].value, \
                "order_ids": kwargs["order_ids"], "pair_ratio": kwargs.get("pair_ratio", None), "trading_fee": kwargs.get("trading_fee", None), 
                "order_tag": kwargs["order_tag"]
                }

    data_dict['timestamp'] = dt.datetime.utcnow()
    
    msg_ = "Dumping into execution_report table: {}".format(data_dict)
    configObject.masterlog.get_logger(kwargs["child_trading_model"], "info")(msg_)
    
    ##
    conflict_target = ['timestamp', 'signal_id']

    ##
    update_columns = ['child_trading_model', 'security_symbol', 'signal_time', 'signal_price', 'avg_exec_price', 'quantity', 'signal_id', \
                    'exec_value', 'side', 'order_type', 'exec_purpose', 'order_ids', 'pair_ratio', "trading_fee"]
    
    await configObject.db_manager.upsert_dict("execution_report", data_dict, conflict_target, update_columns)

