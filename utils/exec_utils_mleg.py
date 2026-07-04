
import datetime as dt
import copy
import pickle
import asyncio
import pandas as pd

from orders.order_utils import get_float, cancel_order, get_order_details
from orders.order_object import order_objectMleg
from orders.pfttake_stoplossMleg import ProfitTakeStopLossMleg
from server_client.client import ZMQ_TRADING_CLIENT
from utils.zmq_server_schema import TradeObjectStatus, OrderInfoMleg, SideEnum
from shared_codes.utils.dataclass_utils import TradingParams, StrategyType
from config import configObject
from utils.exec_utils import BaseExecutionUtils

import warnings
warnings.filterwarnings("ignore")

class RunExecutionMleg(ProfitTakeStopLossMleg, BaseExecutionUtils):

    def __init__(self):
        super().__init__()
        print("RunExecution object created")
    
    @staticmethod
    def datetime_floor_ceil(dt_, type_='floor'):
        if type_ == 'floor':
            return dt_.replace(second=0, microsecond=0)
        elif type_ == 'ceil':
            return dt_.replace(second=0, microsecond=0) + dt.timedelta(minutes=1)
        else:
            raise Exception('Invalid type_')


    @staticmethod
    async def completed_order(tradeObjectModel: order_objectMleg, zmq_client: ZMQ_TRADING_CLIENT):
        msg_ = f"Order Closed: {tradeObjectModel.order_id} "
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        tradeObjectModel.status = TradeObjectStatus.CLOSED
        await tradeObjectModel.calculate_exec_stats()

        msg_ = f"Intial Total Qty L1 {tradeObjectModel.total_qty_executed_leg1} L2 {tradeObjectModel.total_qty_executed_leg2}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        msg_ = f"Execution Completed: {tradeObjectModel.trading_model}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        if not tradeObjectModel.go_flat: ## Not to Put stoploss and profit take orders in case of goFlat
            msg_ = "sending pft_take_stop_loss_order"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            
            await RunExecutionMleg.profitTake_stopLoss_order(tradeObjectModel, zmq_client)

        else:
            tradeObjectModel.status = TradeObjectStatus.COMPLETED
    
    @staticmethod
    async def update_order_id_dict(tradeObjectModel: order_objectMleg, zmq_client: ZMQ_TRADING_CLIENT, put_sl_tp=True):
        '''
        Update order_id_dict
        '''
        if not tradeObjectModel.order_id:
            return
        
        msg_ = f"Updating order_id_dict: {tradeObjectModel.order_id} "
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "debug")(msg_)

        order_details : OrderInfoMleg = await get_order_details(tradeObjectModel, zmq_client, tradeObjectModel.order_id)
        
        ## Order status and remaining quantity
        msg_ = f"Order Status: {order_details.trd_obj_status} "
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "debug")(msg_)

        msg_ = f"Order Remaining Qty Leg1: {order_details.remaining_qty1} Leg2: {order_details.remaining_qty2}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "debug")(msg_)
        
        ## Updating
        tradeObjectModel.order_id_dict[tradeObjectModel.order_id] = order_details
        tradeObjectModel.status = order_details.trd_obj_status
        
        if order_details.trd_obj_status == TradeObjectStatus.CLOSED and put_sl_tp:
            await RunExecutionMleg.completed_order(tradeObjectModel, zmq_client)
            

    @staticmethod
    async def first_entry_post_update_checks(tradeObjectModel: order_objectMleg, zmq_client: ZMQ_TRADING_CLIENT, signal_row: pd.Series):
        return True

    @staticmethod
    async def check_init_mkt_order(*args, **kwargs):
        return 
            

async def cancel_tp_sl_orders(tradeObjectModel: order_objectMleg, zmq_client: ZMQ_TRADING_CLIENT):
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


def get_position_dictMleg_som(tradeObjectModel: order_objectMleg, trading_params: TradingParams, zmq_client: ZMQ_TRADING_CLIENT):
    
    ##
    prev_current_position1 = tradeObjectModel.qty_side_dict.get('current_position1', 0.0)
    prev_current_position2 = tradeObjectModel.qty_side_dict.get('current_position2', 0.0)

    if tradeObjectModel.status in  [TradeObjectStatus.TP_SL_EXECUTED, TradeObjectStatus.COMPLETED]: # ["tp_sl_executed", "completed"]:
        return {'current_position1': 0.0, 'current_position2': 0.0}

    if tradeObjectModel.status == TradeObjectStatus.OPEN: # open, 
        msg_ = "Order is open. Sending init position"
        msg_ += f"\nSymbol1: {tradeObjectModel.symbol1} Expected Qty1: {tradeObjectModel.expected_qty1} Symbol2: {tradeObjectModel.symbol2} Expected Qty2: {tradeObjectModel.expected_qty2}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "warning")(msg_)

        ###
        return {'current_position1': tradeObjectModel.expected_qty1, 'current_position2': tradeObjectModel.expected_qty2}

        
    if tradeObjectModel.strategy_type == StrategyType.REVERSAL:
        if (tradeObjectModel.second_trade_order_id is not None) and (not tradeObjectModel.second_trade_executed):
            second_trade_order_id = tradeObjectModel.second_trade_order_id

            ## 
            executed_qty1 = tradeObjectModel.total_qty_executed_leg1
            executed_qty1 = (executed_qty1 * -1) if tradeObjectModel.side1 == SideEnum.SELL else executed_qty1

            executed_qty2 = tradeObjectModel.total_qty_executed_leg2
            executed_qty2 = (executed_qty2 * -1) if tradeObjectModel.side2 == SideEnum.SELL else executed_qty2

            ##
            executed_qty1 += (tradeObjectModel.expected_qty1 + prev_current_position1)
            executed_qty2 += (tradeObjectModel.expected_qty2 + prev_current_position2)

            ##
            msg_ = f"Second Trade Order Not executed. Sending init executed position + second trade order position."
            msg_ += f"\nSymbol1: {tradeObjectModel.symbol1} Executed Qty1: {executed_qty1} Symbol2: {tradeObjectModel.symbol2} Executed Qty2: {executed_qty2}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "warning")(msg_)

            return {'current_position1': executed_qty1, 'current_position2': executed_qty2}
    
    ##
    current_executed_qty1 = tradeObjectModel.total_qty_executed_leg1
    current_executed_qty1 = (current_executed_qty1 * -1) if tradeObjectModel.side1 == SideEnum.SELL else current_executed_qty1
    current_executed_qty1 = current_executed_qty1 + prev_current_position1
    
    current_executed_qty2 = tradeObjectModel.total_qty_executed_leg2
    current_executed_qty2 = (current_executed_qty2 * -1) if tradeObjectModel.side2 == SideEnum.SELL else current_executed_qty2
    current_executed_qty2 = current_executed_qty2 + prev_current_position2

    ## A hack to avoid floating point errors
    current_executed_qty1 = current_executed_qty1 if abs(current_executed_qty1) > (configObject.qty_eps) else 0
    current_executed_qty2 = current_executed_qty2 if abs(current_executed_qty2) > (configObject.qty_eps) else 0

    return {'current_position1': current_executed_qty1, 'current_position2': current_executed_qty2}

##
async def get_position_dictMleg(tradeObjectModel: order_objectMleg, trading_params: TradingParams, zmq_client: ZMQ_TRADING_CLIENT):
    ###
    '''
    1. Cancel Open Orders
    2. return position dict    
    '''
    msg_ = f'CALLING get_position_dict'
    configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

    msg_ = trading_params.signal_df.to_string()
    configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

    if tradeObjectModel.status is None and tradeObjectModel.order_id is None and tradeObjectModel.side is None:
        return {}

    if configObject.asset_class == 'som':
        return get_position_dictMleg_som(tradeObjectModel, trading_params, zmq_client)

    ##    
    if tradeObjectModel.status in  [TradeObjectStatus.TP_SL_EXECUTED, TradeObjectStatus.COMPLETED]: # ["tp_sl_executed", "completed"]:
        return {'current_position1': 0.0, 'current_position2': 0.0}

    if tradeObjectModel.status == TradeObjectStatus.OPEN: # open, 
        msg_ = "Cancelling Open Orders"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        # await zmq_client.send_request(req_type="cancel_order", order_id=tradeObjectModel.order_id, model=tradeObjectModel.trading_model, account=tradeObjectModel.account, ex_destination=tradeObjectModel.destination)
        await cancel_order(tradeObjectModel=tradeObjectModel, order_id=tradeObjectModel.order_id, zmq_client=zmq_client)
        await RunExecutionMleg.update_order_id_dict(tradeObjectModel, zmq_client, put_sl_tp=False)

        ########. Only Calculate when the order is open
        await tradeObjectModel.calculate_exec_stats()
        
    if tradeObjectModel.strategy_type == StrategyType.REVERSAL:
        if (tradeObjectModel.second_trade_order_id is not None) and (not tradeObjectModel.second_trade_executed):
            second_trade_order_id = tradeObjectModel.second_trade_order_id

            msg_ = f"Second Trade Order ID: {tradeObjectModel.second_trade_order_id}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

            await cancel_order(tradeObjectModel=tradeObjectModel, order_id=second_trade_order_id, zmq_client=zmq_client)

            ##
            order_details : OrderInfoMleg = await get_order_details(tradeObjectModel=tradeObjectModel, zmq_client=zmq_client, order_id=second_trade_order_id)
            
            ## Order status and remaining quantity
            msg_ = f"Second Order Status: {order_details.trd_obj_status}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "debug")(msg_)

            msg_ = f"Order Remaining Quantity: L1 {order_details.remaining_qty1} L2 {order_details.remaining_qty2}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "debug")(msg_)
            
            ## Updating
            tradeObjectModel.order_id_dict[second_trade_order_id] = order_details

            ## In case the order was filled
            await tradeObjectModel.calculate_exec_stats()

    
    tp_sl_exec_qty1 = 0
    tp_sl_exec_qty2 = 0
    if tradeObjectModel.status == TradeObjectStatus.CLOSED: # 'closed': # closed
        await cancel_tp_sl_orders(tradeObjectModel, zmq_client)
        
        pft_take_exec1 = 0
        pft_take_exec2 = 0
        if tradeObjectModel.profit_take_order_object:
            ord_id_tp = tradeObjectModel.profit_take_order_object.order_id
            tradeObjectModel.profit_take_order_object.order_dict[ord_id_tp] = await get_order_details(tradeObjectModel, zmq_client=zmq_client, order_id=ord_id_tp)    # zmq_client.send_request(req_type="get_order_detail", order_id=ord_id_tp)

            # executed_qty
            tp_sl_exec_qty1 += get_float(tradeObjectModel.profit_take_order_object.order_dict[ord_id_tp].executed_qty1)
            pft_take_exec1 += get_float(tradeObjectModel.profit_take_order_object.order_dict[ord_id_tp].executed_qty1)

            tp_sl_exec_qty2 += get_float(tradeObjectModel.profit_take_order_object.order_dict[ord_id_tp].executed_qty2)
            pft_take_exec2 += get_float(tradeObjectModel.profit_take_order_object.order_dict[ord_id_tp].executed_qty2)
            
            ##
            await tradeObjectModel.profit_take_order_object.exec_stats()
            

        sl_exec1 = 0
        sl_exec2 = 0
        if tradeObjectModel.stop_loss_order_object:
            ord_id_sl = tradeObjectModel.stop_loss_order_object.order_id
            tradeObjectModel.stop_loss_order_object.order_dict[ord_id_sl] = await get_order_details(tradeObjectModel, zmq_client=zmq_client, order_id=ord_id_sl) #  zmq_client.send_request(req_type="get_order_detail", order_id=ord_id_sl)
            
            ##
            tp_sl_exec_qty1 += get_float(tradeObjectModel.stop_loss_order_object.order_dict[ord_id_sl].executed_qty1)
            sl_exec1 += get_float(tradeObjectModel.stop_loss_order_object.order_dict[ord_id_sl].executed_qty1)

            tp_sl_exec_qty2 += get_float(tradeObjectModel.stop_loss_order_object.order_dict[ord_id_sl].executed_qty2)
            sl_exec2 += get_float(tradeObjectModel.stop_loss_order_object.order_dict[ord_id_sl].executed_qty2)

            await tradeObjectModel.stop_loss_order_object.exec_stats()
            
        ##
        msg_ = f"Total Profit Take Executed Qty: Leg1 {pft_take_exec1} Leg2 {pft_take_exec2}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        msg_ = f"Total Stop Loss Executed Qty: Leg1 {sl_exec1} Leg2 {sl_exec2}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
    ##
    msg_ = f"Total TP/SL Executed Qty: Leg1 {tp_sl_exec_qty1} Leg2 {tp_sl_exec_qty2}"
    configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
    
    ##
    current_executed_qty1 = tradeObjectModel.total_qty_executed_leg1 - tp_sl_exec_qty1
    current_executed_qty1 = (current_executed_qty1 * -1) if tradeObjectModel.side1 == SideEnum.SELL else current_executed_qty1
    
    current_executed_qty2 = tradeObjectModel.total_qty_executed_leg2 - tp_sl_exec_qty2
    current_executed_qty2 = (current_executed_qty2 * -1) if tradeObjectModel.side2 == SideEnum.SELL else current_executed_qty2
    prev_current_position1 = tradeObjectModel.qty_side_dict.get('current_position1', 0.0)
    prev_current_position2 = tradeObjectModel.qty_side_dict.get('current_position2', 0.0)

    ## A hack to avoid floating point errors
    current_position1 = current_executed_qty1 + prev_current_position1
    current_position1 = current_position1 if abs(current_position1) > (configObject.qty_eps) else 0

    current_position2 = current_executed_qty2 + prev_current_position2
    current_position2 = current_position2 if abs(current_position2) > (configObject.qty_eps) else 0

    ##
    msg_ = f"Order Status: {tradeObjectModel.status}"
    configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

    msg_ = f'prev_current_position: Leg1 {prev_current_position1}, Leg2 {prev_current_position2}, ' \
           f'current_executed_qty: Leg1 {current_executed_qty1}, Leg2 {current_executed_qty2}, ' \
           f'current_position: Leg1 {current_position1}, Leg2 {current_position2}, ' \
           f'total_qty_executed: Leg1 {tradeObjectModel.total_qty_executed_leg1}, Leg2 {tradeObjectModel.total_qty_executed_leg2}'
    configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

    return {'current_position1': current_position1, 'current_position2': current_position2} # 

