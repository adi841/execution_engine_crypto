
import numpy as np
import time
import copy
import asyncio
import datetime as dt
import math
import traceback

from config import configObject
from orders.order_object import order_object, order_objectMleg
from orders.order_parameter_factory import get_order_kwargs, market_order_kwargs, get_cancel_order_kwargs, get_order_kwargs_mleg
from server_client.client import ZMQ_TRADING_CLIENT
from utils.zmq_server_schema import TradeObjectStatus, GetOrderDetailsRequestMsg, ZmqServerReqMsgType, OrderInfo, OrderType, SideEnum, CancelOrderRequestMsg, CancelOrderResponseMsg
from utils.zmq_server_schema import ExecPurpose
from shared_codes.utils.market_timings_utils import is_within_non_regular_hours


def get_float(value):
    if isinstance(value, type(None)):
        return 0

    return float(value)


def round_to_increment(value, increment, floor=True):
    if floor:
        return math.floor(value / increment) * increment
    
    else:
        return math.ceil(value / increment) * increment


def CancelOutstandingOrders(tradeObjectModel: order_object):
    return 0

def calculate_qty(tradeObjectModel: order_object):
    
    ##
    RiskPerTrade = configObject.capital_per_trade/100 ## ASK SUMAN
    qty_round_decimal = tradeObjectModel.order_qty_round
    
    riskAmountUSD = (tradeObjectModel.capital / tradeObjectModel.lot_size) * RiskPerTrade
    qtty = np.round((riskAmountUSD / tradeObjectModel.signal_price), qty_round_decimal)
    
    return qtty


async def new_quantity_order(tradeObjectModel: order_object|order_objectMleg, zmq_client: ZMQ_TRADING_CLIENT):

    dt_now = dt.datetime.now()
    dt_now_tz = dt_now.astimezone()

    if isinstance(tradeObjectModel, order_objectMleg):
        current_position1 = tradeObjectModel.qty_side_dict.get("current_position1", 0)
        current_position2 = tradeObjectModel.qty_side_dict.get("current_position2", 0)

        # quantity to be executed
        qtty1 = raw_qtty1 = tradeObjectModel.expected_qty1 - current_position1
        qtty2 = raw_qtty2 = tradeObjectModel.expected_qty2 - current_position2

        side1 = SideEnum.BUY if qtty1 > 0 else SideEnum.SELL
        side2 = SideEnum.BUY if qtty2 > 0 else SideEnum.SELL

        qtty1 = abs(qtty1)
        qtty2 = abs(qtty2)
        ## increment adjusted qty
        qtty1 = round_to_increment(qtty1, tradeObjectModel.min_qty_increment1)
        qtty1 = round(qtty1, tradeObjectModel.order_qty_round1)

        qtty2 = round_to_increment(qtty2, tradeObjectModel.min_qty_increment2)
        qtty2 = round(qtty2, tradeObjectModel.order_qty_round2)

        msg_ = f"Curr Pos1: {current_position1} Expected Qty1: {tradeObjectModel.expected_qty1} Raw Qty1: {raw_qtty1} New Qty1 Place Order: {qtty1} Side1: {side1}"
        msg_ += f"\nCurr Pos2: {current_position2} Expected Qty2: {tradeObjectModel.expected_qty2} Raw Qty2: {raw_qtty2} New Qty2 Place Order: {qtty2} Side2: {side2}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        if qtty1 >= tradeObjectModel.min_order_size1 or qtty2 >= tradeObjectModel.min_order_size2:
            exec_purpose = ExecPurpose.PAIRS_INIT_EXEC_ENTRY
            if tradeObjectModel.go_flat:
                exec_purpose = ExecPurpose.PAIRS_INIT_EXEC_EXIT

            if is_within_non_regular_hours(tradeObjectModel.underlying1_symbol, dt_now_tz) and (tradeObjectModel.off_hours_exec_params is not None):
                msg_ = f"Placing order during non-regular hours. Current Time: {dt_now_tz}"; configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                order_params = tradeObjectModel.off_hours_exec_params
            elif tradeObjectModel.expected_qty1 == 0 or tradeObjectModel.expected_qty2 == 0:
                msg_ = "Using exit execution params"; configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                order_params = tradeObjectModel.exit_exec_params
            else:
                msg_ = "Using init execution params"; configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                order_params = tradeObjectModel.init_execution_params
            
            ###
            price = tradeObjectModel.signal_price
            place_order_obj = get_order_kwargs_mleg(tradeObjectModel, order_params=order_params, side1=side1, qty1=qtty1, side2=side2, qty2=qtty2, exec_purpose=exec_purpose, price=price, order_tag=tradeObjectModel.init_order_tag)

            msg_ = f"Placing Order: {place_order_obj}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

            ##
            tradeObjectModel.order_id = await zmq_client.send_request(place_order_obj)

            tradeObjectModel.side1 = copy.deepcopy(side1)
            tradeObjectModel.side2 = copy.deepcopy(side2)
            tradeObjectModel.place_order_flag = False
            tradeObjectModel.init_order_sent_time = dt.datetime.utcnow()
            tradeObjectModel.status = TradeObjectStatus.OPEN
            tradeObjectModel.init_place_ord_obj = copy.deepcopy(place_order_obj)


        elif qtty1 == 0 and qtty2 == 0:
            msg_ = f"Quantity is 0. Expected Qty1: {tradeObjectModel.expected_qty1} Current Position1: {current_position1}"
            msg_ += f"\nQuantity is 0. Expected Qty2: {tradeObjectModel.expected_qty2} Current Position2: {current_position2}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "error")(msg_)
            
            tradeObjectModel.init_order_sent_time = dt.datetime.utcnow()
            tradeObjectModel.status = TradeObjectStatus.COMPLETED
        
        else:
            msg_ = f"Quantity is less than minimum order size. Quantity1: {qtty1} Min Order Size1: {tradeObjectModel.min_order_size1}"
            msg_ += f"\nQuantity is less than minimum order size. Quantity2: {qtty2} Min Order Size2: {tradeObjectModel.min_order_size2}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "critical")(msg_)
            
            tradeObjectModel.init_order_sent_time = dt.datetime.utcnow()
            tradeObjectModel.status = TradeObjectStatus.CLOSED

    else:
        current_position = tradeObjectModel.qty_side_dict.get("current_position", 0)
        
        # quantity to be executed
        qtty = raw_qtty = tradeObjectModel.expected_qty - current_position
        side = SideEnum.BUY if qtty > 0 else SideEnum.SELL
        
        qtty = abs(qtty)
        ## increment adjusted qty
        qtty = round_to_increment(qtty, tradeObjectModel.min_qty_increment)
        qtty = round(qtty, tradeObjectModel.order_qty_round)

        msg_ = f"Curr Pos: {current_position} Expected Qty: {tradeObjectModel.expected_qty} Raw Qty: {raw_qtty} New Qty Place Order: {qtty} Side: {side}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        if qtty >= tradeObjectModel.min_order_size:
            exec_purpose = ExecPurpose.SA_INIT_EXEC_ENTRY
            if tradeObjectModel.go_flat:
                exec_purpose = ExecPurpose.SA_INIT_EXEC_EXIT

            ##
            if is_within_non_regular_hours(tradeObjectModel.underlying_symbol, dt_now_tz) and (tradeObjectModel.off_hours_exec_params is not None):
                msg_ = f"Placing order during non-regular hours. Current Time: {dt_now_tz}"; configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                order_params = tradeObjectModel.off_hours_exec_params
            elif tradeObjectModel.expected_qty == 0:
                msg_ = "Using exit execution params"; configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                order_params = tradeObjectModel.exit_exec_params
            else:
                msg_ = "Using init execution params"; configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                order_params = tradeObjectModel.init_execution_params

            ## Place order object
            price = tradeObjectModel.signal_price
            place_order_obj = get_order_kwargs(tradeObjectModel, order_params=order_params, side=side, qty=str(qtty), exec_purpose=exec_purpose, price=price)

            msg_ = f"Placing Order: {place_order_obj}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            tradeObjectModel.order_id = await zmq_client.send_request(place_order_obj)

            tradeObjectModel.side = copy.deepcopy(side)
            tradeObjectModel.place_order_flag = False
            tradeObjectModel.init_order_sent_time = dt.datetime.utcnow()
            tradeObjectModel.status = TradeObjectStatus.OPEN
            tradeObjectModel.init_place_ord_obj = copy.deepcopy(place_order_obj)
        
        elif qtty == 0:
            msg_ = f"Quantity is 0. Expected Qty: {tradeObjectModel.expected_qty} Current Position: {current_position}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "error")(msg_)
            
            tradeObjectModel.init_order_sent_time = dt.datetime.utcnow()
            tradeObjectModel.status = TradeObjectStatus.COMPLETED
        
        else:
            msg_ = f"Quantity is less than minimum order size. Quantity: {qtty} Min Order Size: {tradeObjectModel.min_order_size}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "critical")(msg_)
            
            tradeObjectModel.init_order_sent_time = dt.datetime.utcnow()
            tradeObjectModel.status = TradeObjectStatus.CLOSED


def get_current_positionSA(tradeObjectModel: order_object):
    ##
    prev_pos = tradeObjectModel.qty_side_dict.get("current_position", 0)
    pos_sign = 1 if tradeObjectModel.side == SideEnum.BUY else -1
    if prev_pos == 0:
        current_position = tradeObjectModel.total_qty_executed
    
    else:
        current_position = pos_sign*tradeObjectModel.total_qty_executed + prev_pos
        current_position = abs(current_position)
    
    ##
    return current_position

def get_current_positionMleg(tradeObjectModel: order_objectMleg):
    ##
    prev_pos1 = tradeObjectModel.qty_side_dict.get("current_position_leg1", 0)
    prev_pos2 = tradeObjectModel.qty_side_dict.get("current_position_leg2", 0)

    pos_sign_leg1 = 1 if tradeObjectModel.side1 == SideEnum.BUY else -1
    if prev_pos1 == 0:
        current_position1 = tradeObjectModel.total_qty_executed_leg1
    
    else:
        current_position1 = pos_sign_leg1*tradeObjectModel.total_qty_executed_leg1 + prev_pos1
        current_position = abs(current_position)
    
    ##
    pos_sign_leg2 = 1 if tradeObjectModel.side2 == SideEnum.BUY else -1
    if prev_pos2 == 0:
        current_position2 = tradeObjectModel.total_qty_executed_leg2

    else:
        current_position2 = pos_sign_leg2*tradeObjectModel.total_qty_executed_leg2 + prev_pos2
        current_position2 = abs(current_position2)
    
    ##
    return current_position1, current_position2



##
async def get_order_details(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT, order_id: str):
    '''
    Get Order Details
    '''
    get_ord_det_msg = GetOrderDetailsRequestMsg(source=tradeObjectModel.trading_model, req_type=ZmqServerReqMsgType.GET_ORDER_DETAILS,
                                                order_id=order_id, child_trading_model=tradeObjectModel.trading_model)
                                                
    order_details : OrderInfo = await zmq_client.send_request(get_ord_det_msg)
    
    return order_details
        

async def place_market_order(tradeObjectModel: order_object, side, qtty, zmq_client: ZMQ_TRADING_CLIENT, exec_purpose: ExecPurpose):
    try:
        qtty = float(qtty) 
        
        if qtty < tradeObjectModel.min_order_size:
            msg_ = f"Quantity is less than minimum order size. Quantity: {qtty} Min Order Size: {tradeObjectModel.min_order_size}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "critical")(msg_)
            return None
        
        msg_ = f"Sending market order request. Side: {side} Symbol: {tradeObjectModel.symbol} Qty: {qtty} Model: {tradeObjectModel.trading_model}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        ##
        place_order_obj = market_order_kwargs(tradeObjectModel, side, str(qtty), exec_purpose=exec_purpose)
        
        order_id = await zmq_client.send_request(place_order_obj)

        msg_ = f"Market Order ID: {order_id} Placed"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        #### Waiting for market order to be filled
        iter_ = 0
        while True:
            iter_ += 1
            ord_detail_ : OrderInfo = await get_order_details(tradeObjectModel, zmq_client, order_id)

            msg_ = "Order details: " + str(ord_detail_) + " Iteration: " + str(iter_)
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            
            if ord_detail_.trd_obj_status == TradeObjectStatus.CLOSED:
                break
            
            ##
            await asyncio.sleep(configObject.sleep_fast)

        ##        
        return order_id

    except Exception as error:
        msg_ = f"Exception while placing market order: {error}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "error")(msg_)

        tb = traceback.format_exc()
        msg_ = 'TRACEBACK: \n' + str(tb)
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "error")(msg_)


##
async def cancel_order(tradeObjectModel: order_object, order_id, zmq_client: ZMQ_TRADING_CLIENT):
    try:
        # CancelOrderRequestMsg, CancelOrderResponseMsg
        cancel_order_obj : CancelOrderRequestMsg = get_cancel_order_kwargs(tradeObjectModel, order_id)
        await zmq_client.send_request(cancel_order_obj)
        msg_ = f"Order ID: {order_id} Cancelled"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

    except Exception as error:
        msg_ = f"Exception while cancelling order: {error}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "error")(msg_)

        tb = traceback.format_exc()
        msg_ = 'TRACEBACK: \n' + str(tb)
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "error")(msg_)
