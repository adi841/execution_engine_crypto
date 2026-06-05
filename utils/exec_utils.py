import datetime as dt
import time
import copy
import numpy as np
import pandas as pd
import pickle
import asyncio
import traceback
from abc import ABC, abstractmethod

from config import configObject
from orders.order_utils import place_market_order, get_float, cancel_order, get_order_details
from orders.order_object import order_object
from server_client.client import ZMQ_TRADING_CLIENT
from utils.zmq_server_schema import TradeObjectStatus, OrderInfo
from shared_codes.utils.dataclass_utils import StrategyType

import warnings
warnings.filterwarnings("ignore")

class BaseExecutionUtils(ABC):
    def __init__(self):
        pass


    @staticmethod
    def update_post_fill_parameters(tradeObjectModel: order_object):

        if tradeObjectModel.strategy_type == StrategyType.QUOTE_REVERSAL:
            order_details : OrderInfo = tradeObjectModel.order_id_dict[tradeObjectModel.order_id]
            filled_time : dt.datetime = order_details.updated_time
            filled_time = filled_time.replace(second=0, microsecond=0)

            ##
            min_key = next(iter(tradeObjectModel.quote_reversal_info_dict.keys()))
            for indx, key in enumerate(tradeObjectModel.quote_reversal_info_dict.keys()):
                if indx == 0:
                    continue

                ##
                if key < filled_time:
                    min_key = key
                
                if key == filled_time:
                    min_key = key
                    break
                
                if key > filled_time:
                    break

            ####
            tradeObjectModel.initial_stop_loss = tradeObjectModel.quote_reversal_info_dict[min_key].sl
            tradeObjectModel.stop_loss_params.stop_loss = tradeObjectModel.initial_stop_loss

            tradeObjectModel.second_entry_perc_away = tradeObjectModel.quote_reversal_info_dict[min_key].atr_mult_second_entry_perc * tradeObjectModel.quote_reversal_info_dict[min_key].atr/100

    ##
    @staticmethod
    async def first_entry_pre_update_checks(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT, signal_row: pd.Series):
        if tradeObjectModel.strategy_type == StrategyType.QUOTE_REVERSAL:
            signal_row_ts = signal_row["timestamp"]
            if dt.datetime.utcnow().minute != signal_row_ts.minute:
                return False
            
            ##
            sl = signal_row["sl"] # Used for initial stop loss
            pft_take = signal_row["pft_take"]
            atr = signal_row["atr"]
            atr_sl_mult = signal_row["atr_sl_mult"]
            atr_mult_second_entry = signal_row["atr_mult_second_entry"]
            tradeObjectModel.update_quote_reversal_info(ts=signal_row_ts, sl=sl, pft_take=pft_take, atr=atr, atr_sl_mult=atr_sl_mult, 
                                                        atr_mult_second_entry=atr_mult_second_entry, is_first_entry_executed=False)
        
        ##
        return True

    @staticmethod
    async def post_first_entry_completed_checks(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT, signal_row: pd.Series):

        ##
        if tradeObjectModel.strategy_type in [StrategyType.REVERSAL, StrategyType.QUOTE_REVERSAL]:
            ts = signal_row["signal_floor_time"]
             
            # if ts.minute != dt.datetime.utcnow().minute:
            #     return False
            
            if tradeObjectModel.strategy_type == StrategyType.QUOTE_REVERSAL:
                sl = signal_row["sl"]
                atr = signal_row["atr"]
                pft_take = signal_row["pft_take"]
                atr_sl_mult = signal_row["atr_sl_mult"]
                atr_mult_second_entry_perc = signal_row["atr_mult_second_entry_perc"]
                
                ##
                tradeObjectModel.update_quote_reversal_info(ts=ts, sl=sl, atr=atr, pft_take=pft_take, atr_sl_mult=atr_sl_mult, 
                                                            atr_mult_second_entry_perc=atr_mult_second_entry_perc, is_first_entry_executed=True)
                                                            
        ###
        return True

    @abstractmethod
    async def first_entry_post_update_checks(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT, signal_row: pd.Series):
        pass


##
def get_str_exec_state(state: TradeObjectStatus):
    if state == TradeObjectStatus.OPEN:
        return "open"
    elif state == TradeObjectStatus.CLOSED:
        return "closed"
    elif state == TradeObjectStatus.TP_SL_EXECUTED:
        return "tp_sl_executed"
    elif state == TradeObjectStatus.COMPLETED:
        return "completed"
    else:
        return "unknown"



##
def check_exit(model_num, status: TradeObjectStatus):
    
    if status == TradeObjectStatus.COMPLETED: # ["completed"]:
        msg_ = f"Task Completed for model: {model_num}"
        configObject.masterlog.get_logger(model_num, "info")(msg_)
        return 1
        
    elif status == TradeObjectStatus.TP_SL_EXECUTED: # ["tp_sl_executed"]:
        msg_ = f"Task tp_sl_executed for model: {model_num}"
        configObject.masterlog.get_logger(model_num, "info")(msg_)
        return 1
        
    else:
        return 0



##
async def cancel_tp_sl_orders(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT):
    """Used to cancel TP and SL orders after the order is closed. Used `get_position_dict` function to call this function."""

    msg_ = "Cancelling SL and PT Orders"
    configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

    ####
    cancel_tasks = []
    if tradeObjectModel.profit_take_order_object:
        ord_id_tp = tradeObjectModel.profit_take_order_object.order_id
        # cancel_tasks.append(zmq_client.send_request(req_type="cancel_order", order_id=copy.deepcopy(ord_id_tp), model=tradeObjectModel.trading_model, account=tradeObjectModel.account, ex_destination=tradeObjectModel.destination))
        cancel_tasks.append(cancel_order(tradeObjectModel=tradeObjectModel, order_id=copy.deepcopy(ord_id_tp), zmq_client=zmq_client))
    
    if tradeObjectModel.stop_loss_order_object:
        ord_id_sl = tradeObjectModel.stop_loss_order_object.order_id
        # cancel_tasks.append(zmq_client.send_request(req_type="cancel_order", order_id=copy.deepcopy(ord_id_sl), model=tradeObjectModel.trading_model, account=tradeObjectModel.account, ex_destination=tradeObjectModel.destination))
        cancel_tasks.append(cancel_order(tradeObjectModel=tradeObjectModel, order_id=copy.deepcopy(ord_id_sl), zmq_client=zmq_client))
    
    ##
    if cancel_tasks:
        await asyncio.gather(*cancel_tasks)

