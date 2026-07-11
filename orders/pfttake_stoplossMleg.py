
import copy
import datetime as dt
import numpy as np
import asyncio
import pandas as pd
import math
import traceback

from config import configObject
from orders.order_utils import place_market_order, round_to_increment, get_float, cancel_order, get_order_details, get_current_positionMleg
from orders.order_object import order_objectMleg, profitTake_stopLoss_orderMleg
from orders.order_object_utils import pft_take_execution_params, stop_loss_execution_params
from orders.order_parameter_factory import get_order_kwargs_mleg, limit_order_kwargs_mleg, modify_order_kwargs_mleg
from shared_codes.utils.misc_utils import check_nan
from shared_codes.utils.dataclass_utils import StrategyType
from server_client.client import ZMQ_TRADING_CLIENT
from utils.zmq_server_schema import SideEnum, TradeObjectStatus, OrderStatusState, ExecPurpose, OrderInfoMleg, OrderExecType
from shared_codes.utils.market_timings_utils import is_within_non_regular_hours

class ProfitTakeStopLossMleg(object):
    
    def __init__(self):
        pass
    
    @staticmethod
    def get_init_order_info(order_id, remaining_qty1, remaining_qty2, side):
        return OrderInfoMleg(order_id=order_id, trd_obj_status=TradeObjectStatus.INIT, raw_order_status=OrderStatusState.OPEN, 
                         exec_type=OrderExecType.NEW, updated_time=None, sent_qty1=remaining_qty1, sent_qty2=remaining_qty2, executed_qty1=0.0, executed_qty2=0.0,
                         avg_price1=0.0, avg_price2=0.0, remaining_qty1=remaining_qty1, remaining_qty2=remaining_qty2, side1=side, raw_data=dict())

    @staticmethod
    async def send_target_pft_stop_loss_orders(tradeObjectModel: order_objectMleg, order_params, side1, side2, qty1, qty2, price, exec_purpose, zmq_client: ZMQ_TRADING_CLIENT):
        
        ##
        tp_sl_place_order_obj = get_order_kwargs_mleg(tradeObjectModel=tradeObjectModel, order_params=order_params, side1=side1, side2=side2, qty1=qty1, qty2=qty2, price=price, exec_purpose=exec_purpose)
        id_ = await zmq_client.send_request(tp_sl_place_order_obj)
        
        msg_ = f"STOP LOSS Order ID: {id_} Side1: {side1} Qty1: {qty1} Side2: {side2} Qty2: {qty2} Ratio: {price}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        signal_time = dt.datetime.utcnow().replace(microsecond=0)
        order_details : OrderInfoMleg = ProfitTakeStopLossMleg.get_init_order_info(order_id=id_, remaining_qty1=qty1, remaining_qty2=qty2, side=side1)
        
        return profitTake_stopLoss_orderMleg(order_id=id_, signal_id=tradeObjectModel.signal_id, order_details=order_details, qty1=qty1, qty2=qty2, price=price, exec_purpose=exec_purpose, order_type=order_params.order_type, trading_model=tradeObjectModel.trading_model, 
                                          side1=side1, signal_time=signal_time, symbol1=tradeObjectModel.symbol1, symbol2=tradeObjectModel.symbol2, lot_size1=tradeObjectModel.lot_size1, lot_size2=tradeObjectModel.lot_size2)


    @staticmethod
    def get_stop_loss_price_side(tradeObjectModel: order_objectMleg):
        avg_price = ProfitTakeStopLossMleg.get_avg_price(tradeObjectModel)
        sl_params: stop_loss_execution_params = tradeObjectModel.stop_loss_params

        if tradeObjectModel.side1 == SideEnum.BUY: # 'buy':
            stopLoss_price = avg_price * (1 - sl_params.stop_loss)
            order_side1 = SideEnum.SELL # 'sell'
            order_side2 = SideEnum.BUY # 'buy'
        
        elif tradeObjectModel.side1 == SideEnum.SELL: # 'sell':
            stopLoss_price = avg_price * (1 + sl_params.stop_loss)
            order_side1 = SideEnum.BUY # 'buy'
            order_side2 = SideEnum.SELL # 'sell'

        else:
            msg_ = f"Invalid Side: {tradeObjectModel.side1}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "critical")(msg_)

        ##
        stopLoss_price = round(stopLoss_price, configObject.ratio_round_decimal)
        return stopLoss_price, order_side1, order_side2

    @staticmethod
    async def create_stop_loss_order(tradeObjectModel: order_objectMleg, qty1, qty2, zmq_client: ZMQ_TRADING_CLIENT):
        
        #### CREATING STOP LOSS ORDER
        msg_ = f"Creating StopLoss Order: L1: {qty1} L2: {qty2}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        # sl_params: stop_loss_execution_params = getattr(tradeObjectModel, f"stop_loss_{i}_params")
        sl_params: stop_loss_execution_params = tradeObjectModel.stop_loss_params

        if not sl_params:
            msg_ = f"StopLoss Params is None. Not creating stop loss order. `sl_params` is None"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return
    
        if check_nan(sl_params.stop_loss):
            msg_ = f"StopLoss is NaN. Not creating stop loss order"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return

        ##
        stopLoss_price, order_side1, order_side2 = ProfitTakeStopLossMleg.get_stop_loss_price_side(tradeObjectModel)

        #
        msg_ = f"StopLoss Price: {stopLoss_price} Qty1: {qty1} Qty2: {qty2}. Side1: {order_side1} Side2: {order_side2}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        #
        if qty1 == 0.0 and qty2 == 0.0:
            msg_ = f"StopLoss Order Qty1: {qty1} is 0.0. Qty2: {qty2} is 0.0. Ignoring the order qty"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "warning")(msg_)
            
            # Adding epsilon to the order qty
            tradeObjectModel.status = TradeObjectStatus.TP_SL_EXECUTED # "tp_sl_executed"
            await ProfitTakeStopLossMleg.update_profit_take_stop_loss_dict(tradeObjectModel, zmq_client=zmq_client)
            return
        
        #
        msg_ = f"StopLoss Order Price: {stopLoss_price} Qty1: {qty1}  Qty2: {qty2} Side1: {order_side1} Side2: {order_side2}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        ##
        sl_orderobj = await ProfitTakeStopLossMleg.send_target_pft_stop_loss_orders(tradeObjectModel=tradeObjectModel, order_params=sl_params, side1=order_side1, side2=order_side2, qty1=qty1, 
                                                                                    qty2=qty2, price=stopLoss_price, exec_purpose=ExecPurpose.PAIRS_STOP_LOSS_EXIT, zmq_client=zmq_client)
        
        tradeObjectModel.stop_loss_order_object = copy.deepcopy(sl_orderobj)
    
    @staticmethod
    def get_avg_price(tradeObjectModel: order_objectMleg):
        
        # if the avg price is less than 90% of current price, then use current price as avg price
        avg_price = tradeObjectModel.avg_price
        if (avg_price < 0.5*tradeObjectModel.current_price) or (check_nan(avg_price)) or (avg_price > 1.5*tradeObjectModel.current_price):
            msg_ = f"Avg Price: {avg_price} Current Price: {tradeObjectModel.current_price}. Using Current Price as Avg Price"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "warning")(msg_)
            
            avg_price = tradeObjectModel.current_price
        
        if tradeObjectModel.side1 == SideEnum.BUY:
            avg_price = min(avg_price, tradeObjectModel.signal_price)
        
        elif tradeObjectModel.side1 == SideEnum.SELL:
            avg_price = max(avg_price, tradeObjectModel.signal_price)

        return avg_price

    
    @staticmethod
    def get_pft_take_price_side(tradeObjectModel: order_objectMleg):
        ##
        tp_params: pft_take_execution_params  = tradeObjectModel.pft_take_params
        avg_price = ProfitTakeStopLossMleg.get_avg_price(tradeObjectModel)

        if tradeObjectModel.strategy_type == StrategyType.REVERSAL:
            tp_price = tp_params.pft_take
        
        elif tradeObjectModel.strategy_type == StrategyType.BREAKOUT:
            if tradeObjectModel.side1 == SideEnum.BUY:
                tp_price = avg_price * (1 + tp_params.pft_take)
            
            elif tradeObjectModel.side1 == SideEnum.SELL:
                tp_price = avg_price * (1 - tp_params.pft_take)

            else:
                msg_ = f"Invalid Side: {tradeObjectModel.side1}"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "error")(msg_)
        
        ##
        if tradeObjectModel.side1 == SideEnum.BUY:
            order_side1 = SideEnum.SELL
            order_side2 = SideEnum.BUY
        
        elif tradeObjectModel.side1 == SideEnum.SELL:
            order_side1 = SideEnum.BUY
            order_side2 = SideEnum.SELL

        ##
        tp_price = round(tp_price, configObject.ratio_round_decimal)
        return tp_price, order_side1, order_side2

    @staticmethod
    async def profitTake_stopLoss_order(tradeObjectModel: order_objectMleg, zmq_client: ZMQ_TRADING_CLIENT):
        '''
        ProfitTake orders will be smart post, whereas stopLoss orders will be smart stop
        '''
        ##
        total_qty_exec1, total_qty_exec2 = get_current_positionMleg(tradeObjectModel)
        total_qty_exec1 = round(total_qty_exec1, tradeObjectModel.order_qty_round1)
        total_qty_exec2 = round(total_qty_exec2, tradeObjectModel.order_qty_round2)
                
        #### Creating stop loss orders
        msg_ = "Sending StopLoss"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        await ProfitTakeStopLossMleg.create_stop_loss_order(tradeObjectModel, qty1=total_qty_exec1, qty2=total_qty_exec2, zmq_client=zmq_client)
        
        ###
        msg_ = "ProfitTake Orders"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        ### Creating profit take orders
        msg_ = "Creating ProfitTake Orders"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        ##
        tp_params: pft_take_execution_params  = tradeObjectModel.pft_take_params
        if not tp_params:
            msg_ = f"ProfitTake Params is None. Not creating profit take order. `tp_params` is None"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return
        
        if check_nan(tp_params.pft_take):
            msg_ = f"ProfitTake is NaN. Not creating profit take order"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return
        
        ##
        tp_price, order_side1, order_side2 = ProfitTakeStopLossMleg.get_pft_take_price_side(tradeObjectModel)
        if total_qty_exec1 == 0.0 and total_qty_exec2 == 0.0:
            msg_ = f"Target Order Qty1: {total_qty_exec1} is 0.0. Qty2: {total_qty_exec2} is 0.0. Ignoring the order qty"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "warning")(msg_)
            return
        
        #
        msg_ = f"Profit Take Order Price: {tp_price} Qty1 {total_qty_exec1} Qty2: {total_qty_exec2} Side1: {order_side1} Side2: {order_side2}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        tp_orderobj = await ProfitTakeStopLossMleg.send_target_pft_stop_loss_orders(tradeObjectModel=tradeObjectModel, order_params=tp_params, side1=order_side1, side2=order_side2, qty1=total_qty_exec1, 
                                                                                    qty2=total_qty_exec2, price=tp_price, exec_purpose=ExecPurpose.PAIRS_PFT_TAKE_EXIT, zmq_client=zmq_client)
        ##
        tradeObjectModel.profit_take_order_object = copy.deepcopy(tp_orderobj)

        ## Assuming second entry qty is same as the first entry qty
        second_entry_qty1 = abs(int(tradeObjectModel.expected_qty1))
        second_entry_qty2 = abs(int(tradeObjectModel.expected_qty2))
        if tradeObjectModel.strategy_type in [StrategyType.REVERSAL, StrategyType.QUOTE_REVERSAL] and (not tradeObjectModel.second_trade_executed) and (tradeObjectModel.second_entry_perc_away is not None):
            await ProfitTakeStopLossMleg.send_second_entry_order(tradeObjectModel=tradeObjectModel, zmq_client=zmq_client, second_entry_qty1=second_entry_qty1, second_entry_qty2=second_entry_qty2,
                                                                second_entry_perc_away=tradeObjectModel.second_entry_perc_away, price=tradeObjectModel.signal_price)
    
    @staticmethod
    async def send_second_entry_order(tradeObjectModel: order_objectMleg, zmq_client: ZMQ_TRADING_CLIENT, second_entry_qty1: float, second_entry_qty2: float, second_entry_perc_away: float, price: float, second_entry_order_tag: str):
        if tradeObjectModel.side1 == SideEnum.BUY:
            limit_price_ = price * (1 - second_entry_perc_away)
            
        elif tradeObjectModel.side1 == SideEnum.SELL:
            limit_price_ = price * (1 + second_entry_perc_away)
        
        ##
        dt_now = dt.datetime.now()
        dt_now_tz = dt_now.astimezone()
        if is_within_non_regular_hours(tradeObjectModel.underlying1_symbol, dt_now_tz) and (tradeObjectModel.off_hours_exec_params is not None):
            msg_ = f"Placing order during non-regular hours. Current Time: {dt_now_tz}"; configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            order_params = tradeObjectModel.off_hours_exec_params

        else:
            msg_ = "Using second entry execution params"; configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            order_params = tradeObjectModel.second_entry_exec_params

        ##
        limit_price_ = round(limit_price_, configObject.ratio_round_decimal)
        second_entry_order_obj = get_order_kwargs_mleg(tradeObjectModel=tradeObjectModel, order_params=order_params, side1=tradeObjectModel.side1, qty1=second_entry_qty1, 
                                                       side2=tradeObjectModel.side2, qty2=second_entry_qty2, price=limit_price_, exec_purpose=ExecPurpose.PAIRS_INIT_EXEC_2ND_ENTRY, order_tag=second_entry_order_tag)

        msg_ = f"Sending Reversal Second Entry Order: {limit_price_} Qty1: {second_entry_qty1} Qty2: {second_entry_qty2} Side1: {tradeObjectModel.side1} Side2: {tradeObjectModel.side2}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        ## Creating limit order
        id_ = await zmq_client.send_request(second_entry_order_obj)

        tradeObjectModel.second_trade_order_id = id_
        tradeObjectModel.second_entry_limit_price = limit_price_


    @staticmethod
    async def check_second_entry(tradeObjectModel: order_objectMleg, zmq_client: ZMQ_TRADING_CLIENT, second_entry_sl: float, second_entry_signal: int, second_entry_order_tag: str):
        '''
        Check if the second entry order is executed or not
        Assumning there is only 1 lot. 
        '''
        if tradeObjectModel.second_trade_executed:
            msg_ = f"Second Entry is Executed. Not checking"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return
        
        if second_entry_signal != 0 and tradeObjectModel.second_trade_order_id is None:
            ## place second entry order
            msg_ = f"Sending Second Entry Order. Second Entry Signal: {second_entry_signal}. Order Tag: {second_entry_order_tag}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

            second_entry_qty1 = abs(tradeObjectModel.expected_qty1)
            second_entry_qty2 = abs(tradeObjectModel.expected_qty2)
            second_entry_perc_away = 0.0 if tradeObjectModel.second_entry_perc_away is None else tradeObjectModel.second_entry_perc_away
            tradeObjectModel.update_order_tag_second_entry(second_entry_order_tag)

            await ProfitTakeStopLossMleg.send_second_entry_order(tradeObjectModel=tradeObjectModel, zmq_client=zmq_client, second_entry_qty1=second_entry_qty1, second_entry_qty2=second_entry_qty2,
                                                                 second_entry_perc_away=second_entry_perc_away, price=tradeObjectModel.current_price, second_entry_order_tag=second_entry_order_tag)

            return

        if second_entry_signal == 0 and tradeObjectModel.second_trade_order_id is None:
            return

        ##
        order_id = tradeObjectModel.second_trade_order_id
        order_id_details : OrderInfoMleg = tradeObjectModel.order_id_dict[order_id]
        if check_nan(second_entry_sl):
            msg_ = f"Second Entry SL is NaN or 0. {second_entry_sl}. Order ID: {order_id}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

            ##
            if order_id_details.trd_obj_status == TradeObjectStatus.CLOSED:            
                tradeObjectModel.second_trade_executed = True
                tradeObjectModel.second_trade_order_id = None
                await tradeObjectModel.calculate_exec_stats()
            
            return

        ## check if the order is executed
        if order_id_details.trd_obj_status == TradeObjectStatus.CLOSED:
            msg_ = f"Second Entry Order Executed. Order ID: {order_id}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

            ## VERY IMPORTANT
            tradeObjectModel.second_trade_executed = True
            tradeObjectModel.second_trade_order_id = None

            ## Cancel the stop loss and pft take order
            # If SL filled, cancel pft take and close the model
            ## Cancel pft take order
            msg_ = f"Canceling ProfitTake Order. Order ID: {tradeObjectModel.profit_take_order_object.order_id}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            
            await cancel_order(tradeObjectModel=tradeObjectModel, order_id=tradeObjectModel.profit_take_order_object.order_id, zmq_client=zmq_client)

            ## Check if SL order is executed
            # tradeObjectModel.stop_loss_order_object.order_dict[ord_id_sl]
            msg_ = f"Cancelling Stop Loss Order. Order ID: {tradeObjectModel.stop_loss_order_object.order_id}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

            await cancel_order(tradeObjectModel=tradeObjectModel, order_id=tradeObjectModel.stop_loss_order_object.order_id, zmq_client=zmq_client)

            await tradeObjectModel.calculate_exec_stats()
            await tradeObjectModel.profit_take_order_object.exec_stats()
            await tradeObjectModel.stop_loss_order_object.exec_stats()

            pft_qty_exec1 = abs(get_float(tradeObjectModel.profit_take_order_object.total_qty_executed_leg1))
            pft_qty_exec2 = abs(get_float(tradeObjectModel.profit_take_order_object.total_qty_executed_leg2))
            sl_qty_exec1 = abs(get_float(tradeObjectModel.stop_loss_order_object.total_qty_executed_leg1))
            sl_qty_exec2 = abs(get_float(tradeObjectModel.stop_loss_order_object.total_qty_executed_leg2))

            if pft_qty_exec1 > 0 or pft_qty_exec2 > 0 or sl_qty_exec1 > 0 or sl_qty_exec2 > 0:
                msg_ = f"EITHER TP/SL ORDER EXECUTED. CLOSING THE MODEL\t"
                msg_ += f"PFT EXEC1: {pft_qty_exec1} PFT_EXEC2: {pft_qty_exec2} SL_EXEC1: {sl_qty_exec1} SL_EXEC2: {sl_qty_exec2}"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

                await ProfitTakeStopLossMleg.manage_order_cancellation_and_imbalance(tradeObjectModel=tradeObjectModel, cancel_sl=True, cancel_tp=True, cancel_second_entry=False, zmq_client=zmq_client)
                return

            ##
            second_entry_exec_price = order_id_details.avg_price1/ order_id_details.avg_price2
            traded_price1 = ProfitTakeStopLossMleg.get_avg_price(tradeObjectModel) # Init entry avg price

            new_stop_loss1 = ProfitTakeStopLossMleg.compute_stop_loss(tradeObjectModel=tradeObjectModel, traded_price1=traded_price1, traded_price2=second_entry_exec_price, initial_stop_loss1=tradeObjectModel.initial_stop_loss, 
                                                 second_entry_sl=second_entry_sl, side=tradeObjectModel.side1)

            ##
            if tradeObjectModel.side1 == SideEnum.BUY:
                stop_price1 = traded_price1 * (1 - new_stop_loss1)
            elif tradeObjectModel.side1 == SideEnum.SELL:
                stop_price1 = traded_price1 * (1 + new_stop_loss1)

            ## Compute avg stop loss and use that. 
            avg_price = tradeObjectModel.avg_price

            if tradeObjectModel.side1 == SideEnum.BUY:
                new_stop_loss = abs((avg_price - stop_price1) / avg_price)
            elif tradeObjectModel.side1 == SideEnum.SELL:
                new_stop_loss = abs((stop_price1 - avg_price) / avg_price)

            ##
            tradeObjectModel.stop_loss_params.stop_loss = new_stop_loss

            ##
            msg_ = f"Sending New StopLoss Order. New StopLoss: {new_stop_loss}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            await ProfitTakeStopLossMleg.profitTake_stopLoss_order(tradeObjectModel=tradeObjectModel, zmq_client=zmq_client)
        
        else:
            pass

    @staticmethod
    def compute_stop_loss(tradeObjectModel: order_objectMleg, traded_price1: float, traded_price2: float, initial_stop_loss1: float, second_entry_sl: float, side: SideEnum) -> float:
        """
        Compute the combined stop loss based on two trade entries and their individual stop losses.

        Parameters:
        - traded_price1: Price of the first entry
        - traded_price2: Price of the second entry
        - initial_stop_loss1: Stop loss for the first entry (percentage)
        - second_entry_sl: Stop loss for the second entry (percentage)
        - side: 'buy' or 'sell' to determine formula variation

        Returns:
        - stop_loss1: Combined stop loss percentage
        """
        # Weighted average stop loss (normalized to fraction)
        avg_sl_fraction = (traded_price1 * initial_stop_loss1 + traded_price2 * second_entry_sl) / (traded_price1 + traded_price2)
        # Price difference ratio
        price_diff_ratio = np.abs(traded_price2 - traded_price1) / (traded_price2 + traded_price1)

        if side == SideEnum.BUY:
            stop_loss1 = (avg_sl_fraction + price_diff_ratio - avg_sl_fraction * price_diff_ratio)
        elif side == SideEnum.SELL:
            stop_loss1 = (avg_sl_fraction + price_diff_ratio + avg_sl_fraction * price_diff_ratio)
        else:
            msg_ = f"Invalid Side: {side}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "critical")(msg_)
        
        stop_loss1 = round(stop_loss1, 7)
        return stop_loss1

    
    @staticmethod
    async def check_pft_take_orders(tradeObjectModel: order_objectMleg, zmq_client: ZMQ_TRADING_CLIENT):
        ####
        msg_ = f"Checking ProfitTake Order"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        if tradeObjectModel.profit_take_order_object is None:
            msg_ = f"ProfitTake Order Object is None. Not checking"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return

        ## check pft take status. Not required as this part will be handled by the execution server. 
        # await ProfitTakeStopLossMleg.pft_take_check_exit(tradeObjectModel, zmq_client=zmq_client)
        
        ## This is the first time I will encouter the order state of target order
        if tradeObjectModel.profit_take_order_object.curr_status == TradeObjectStatus.CLOSED:          
            msg_ = f"Pft Take Order Executed: Order ID: {tradeObjectModel.profit_take_order_object.order_id}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            await ProfitTakeStopLossMleg.manage_order_cancellation_and_imbalance(tradeObjectModel=tradeObjectModel, cancel_sl=True, cancel_tp=False, cancel_second_entry=True, zmq_client=zmq_client)

    
    @staticmethod
    async def check_stop_loss_orders(tradeObjectModel: order_objectMleg, zmq_client: ZMQ_TRADING_CLIENT):
        ##
        if tradeObjectModel.stop_loss_order_object is None:
            msg_ = f"StopLoss Order Object is None. Not checking"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return
        
        #### Not required as this part will be handled by the execution server
        # await ProfitTakeStopLoss.check_sl_exit(tradeObjectModel, zmq_client=zmq_client)

        if tradeObjectModel.stop_loss_order_object.curr_status == TradeObjectStatus.CLOSED: # 'closed':            
            msg_ = f"StopLoss Order Executed: Order ID: {tradeObjectModel.stop_loss_order_object.order_id}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

            await ProfitTakeStopLossMleg.manage_order_cancellation_and_imbalance(tradeObjectModel=tradeObjectModel, cancel_sl=False, cancel_tp=True, cancel_second_entry=True, zmq_client=zmq_client)


    @staticmethod
    async def manage_order_cancellation_and_imbalance(tradeObjectModel: order_objectMleg, cancel_sl: bool, cancel_tp: bool, cancel_second_entry: bool, zmq_client: ZMQ_TRADING_CLIENT):
        if cancel_sl:
            if tradeObjectModel.stop_loss_order_object is not None:
                msg_ = f"Canceling StopLoss Order. Order ID: {tradeObjectModel.stop_loss_order_object.order_id}"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                
                sl_order_id = tradeObjectModel.stop_loss_order_object.order_id
                await cancel_order(tradeObjectModel=tradeObjectModel, order_id=sl_order_id, zmq_client=zmq_client)
        
        if cancel_tp:
            if tradeObjectModel.profit_take_order_object is not None:
                msg_ = f"Canceling ProfitTake Order. Order ID: {tradeObjectModel.profit_take_order_object.order_id}"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                
                tp_order_id = tradeObjectModel.profit_take_order_object.order_id
                await cancel_order(tradeObjectModel=tradeObjectModel, order_id=tp_order_id, zmq_client=zmq_client)
        
        if cancel_second_entry:
            if tradeObjectModel.strategy_type == StrategyType.REVERSAL and tradeObjectModel.second_trade_order_id is not None:
                msg_ = f"Canceling Second Entry Order. Order ID: {tradeObjectModel.second_trade_order_id}"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                
                second_entry_order_id = tradeObjectModel.second_trade_order_id
                await cancel_order(tradeObjectModel=tradeObjectModel, order_id=second_entry_order_id, zmq_client=zmq_client)
        
        ##
        await ProfitTakeStopLossMleg.update_profit_take_stop_loss_dict(tradeObjectModel=tradeObjectModel, zmq_client=zmq_client)
        ## Update the order exec stats
        if tradeObjectModel.profit_take_order_object is not None:
            await tradeObjectModel.profit_take_order_object.exec_stats()
        
        if tradeObjectModel.stop_loss_order_object is not None:
            await tradeObjectModel.stop_loss_order_object.exec_stats()
        
        ## Be very careful with the multipliers. 
        init_qty_mult1 = 1 if tradeObjectModel.side1 == SideEnum.BUY else -1
        init_qty_mult2 = init_qty_mult1 * -1

        tp_sl_mult1 = -1 if tradeObjectModel.side1 == SideEnum.BUY else 1
        tp_sl_mult2 = tp_sl_mult1 * -1

        total_qty1, total_qty2 = get_current_positionMleg(tradeObjectModel)
        total_qty1 = total_qty1 * init_qty_mult1
        total_qty2 = total_qty2 * init_qty_mult2

        ##
        tp_qty1, tp_qty2 = 0, 0
        if tradeObjectModel.profit_take_order_object is not None:
            tp_qty1 = tradeObjectModel.profit_take_order_object.total_qty_executed_leg1 * tp_sl_mult1
            tp_qty2 = tradeObjectModel.profit_take_order_object.total_qty_executed_leg2 * tp_sl_mult2
        
        sl_qty1, sl_qty2 = 0, 0
        if tradeObjectModel.stop_loss_order_object is not None:
            sl_qty1 = tradeObjectModel.stop_loss_order_object.total_qty_executed_leg1 * tp_sl_mult1
            sl_qty2 = tradeObjectModel.stop_loss_order_object.total_qty_executed_leg2 * tp_sl_mult2
        
        ##
        second_entry_qty1, second_entry_qty2 = 0, 0
        if tradeObjectModel.strategy_type == StrategyType.REVERSAL and tradeObjectModel.second_trade_order_id is not None:
            second_entry_qty1 = tradeObjectModel.order_id_dict[tradeObjectModel.second_trade_order_id].executed_qty1 * init_qty_mult1
            second_entry_qty2 = tradeObjectModel.order_id_dict[tradeObjectModel.second_trade_order_id].executed_qty2 * init_qty_mult2
        
        ## calculate imbalance quantity
        imbalance_qty1 = total_qty1 + tp_qty1 + sl_qty1 + second_entry_qty1
        imbalance_qty2 = total_qty2 + tp_qty2 + sl_qty2 + second_entry_qty2
        msg_ = f"Total QTY: L1: {total_qty1} L2: {total_qty2} TP: L1: {tp_qty1} L2: {tp_qty2} "
        msg_ += f"SL: L1: {sl_qty1} L2: {sl_qty2} SE: L1: {second_entry_qty1} L2: {second_entry_qty2} Imbalance QTY: L1: {imbalance_qty1} L2: {imbalance_qty2}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        tradeObjectModel.status = TradeObjectStatus.TP_SL_EXECUTED
        if imbalance_qty1 != 0 or imbalance_qty2 != 0:
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "critical")(msg_)

            leg1_side = SideEnum.SELL if imbalance_qty1 >= 0 else SideEnum.BUY # ">=" is very important since we may only have one leg
            leg2_side = SideEnum.SELL if leg1_side == SideEnum.BUY else SideEnum.BUY

            imbalance_qty_send1 = abs(imbalance_qty1)
            imbalance_qty_send2 = abs(imbalance_qty2)

            ## Send individual market orders
            if leg1_side != leg2_side:
                if leg1_side == SideEnum.BUY:
                    limit_price_ = float(11e5)
                elif leg1_side == SideEnum.SELL:
                    limit_price_ = float(1/11e5)

                limit_price_ = round(limit_price_, configObject.ratio_round_decimal)
                limit_order_obj = limit_order_kwargs_mleg(tradeObjectModel=tradeObjectModel, side1=leg1_side, side2=leg2_side, 
                                                          qty1=imbalance_qty_send1, qty2=imbalance_qty_send2, limit_price=limit_price_, exec_purpose=ExecPurpose.PAIRS_IMBALANCE_MARKET_EXIT)

                msg_ = f"Sending Reversal Second Entry Order: {limit_price_} Side 1: {leg1_side} Qty1: {imbalance_qty1} Side2: {leg2_side} Qty2: {imbalance_qty2}"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

                ## Creating limit order
                aggressive_order_id = await zmq_client.send_request(limit_order_obj)

                msg_ = f"Imbalance Order ID: {aggressive_order_id} Side1: {leg1_side} Qty1: {imbalance_qty1} Side2: {leg2_side} Qty2: {imbalance_qty2}"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            
            else: # Send individual mleg order
                if imbalance_qty1 != 0:
                    leg1_side = SideEnum.SELL if imbalance_qty1 >= 0 else SideEnum.SELL # ">=" is very important since we may only have one leg
                    leg2_side = SideEnum.BUY if leg1_side == SideEnum.SELL else SideEnum.SELL

                    if leg1_side == SideEnum.BUY:
                        limit_price_ = float(11e5)
                    elif leg1_side == SideEnum.SELL:
                        limit_price_ = float(1/11e5)
                    
                    ## Qty2 = 0
                    imbalance_qty_send1 = abs(imbalance_qty1)
                    imbalance_qty_send2 = 0
                    limit_price_ = round(limit_price_, configObject.ratio_round_decimal)
                    limit_order_obj = limit_order_kwargs_mleg(tradeObjectModel=tradeObjectModel, side1=leg1_side, side2=leg2_side, qty1=imbalance_qty_send1, 
                                                              qty2=imbalance_qty_send2, limit_price=limit_price_, exec_purpose=ExecPurpose.PAIRS_IMBALANCE_MARKET_EXIT)

                    leg1_imbalance_order_id = await zmq_client.send_request(limit_order_obj)

                    msg_ = f"Imbalance Order ID: {leg1_imbalance_order_id} Side1: {leg1_side} Qty1: {imbalance_qty1} Side2: {leg2_side} Qty2: {imbalance_qty2}"
                    configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                
                if imbalance_qty2 != 0:
                    leg2_side = SideEnum.SELL if imbalance_qty2 >= 0 else SideEnum.SELL # ">=" is very important since we may only have one leg
                    leg1_side = SideEnum.BUY if leg2_side == SideEnum.SELL else SideEnum.SELL

                    if leg1_side == SideEnum.BUY:
                        limit_price_ = float(11e5)
                    
                    elif leg1_side == SideEnum.SELL:
                        limit_price_ = float(1/11e5)

                    ## Qty1 = 0
                    imbalance_qty_send1 = 0
                    imbalance_qty_send2 = abs(imbalance_qty2)
                    limit_price_ = round(limit_price_, configObject.ratio_round_decimal)
                    limit_order_obj = limit_order_kwargs_mleg(tradeObjectModel=tradeObjectModel, side1=leg1_side, side2=leg2_side, qty1=imbalance_qty_send1, 
                                                              qty2=imbalance_qty_send2, limit_price=limit_price_, exec_purpose=ExecPurpose.PAIRS_IMBALANCE_MARKET_EXIT)

                    leg2_imbalance_order_id = await zmq_client.send_request(limit_order_obj)

                    msg_ = f"Imbalance Order ID: {leg2_imbalance_order_id} Side1: {leg1_side} Qty1: {imbalance_qty1} Side2: {leg2_side} Qty2: {imbalance_qty2}"
                    configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)


    @staticmethod
    async def update_second_entry_order(tradeObjectModel: order_objectMleg, zmq_client: ZMQ_TRADING_CLIENT, second_entry_new_price: float):
        second_entry_order_id = tradeObjectModel.second_trade_order_id
        second_entry_new_price = round(second_entry_new_price, configObject.ratio_round_decimal)

        if second_entry_new_price == round(tradeObjectModel.second_entry_limit_price, configObject.ratio_round_decimal):
            msg_ = f"New Second Entry Price: {second_entry_new_price} is same as the existing price. Not updating"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return

        ## Modify the Order
        tradeObjectModel.second_entry_limit_price = second_entry_new_price        

        msg_ = f"Modifying SecondEntry Order. Order ID: {second_entry_order_id} Price: {second_entry_new_price}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        ##
        tp_modify_order_obj = modify_order_kwargs_mleg(tradeObjectModel=tradeObjectModel, order_id=second_entry_order_id, price=second_entry_new_price)
        _ = await zmq_client.send_request(tp_modify_order_obj)


    @staticmethod
    async def update_stop_loss_order(tradeObjectModel: order_objectMleg, zmq_client: ZMQ_TRADING_CLIENT):
        
        ## cancel existing stop loss order
        qty1_exec = abs(get_float(tradeObjectModel.stop_loss_order_object.order_details.executed_qty1))
        qty2_exec = abs(get_float(tradeObjectModel.stop_loss_order_object.order_details.executed_qty2))
        if (qty1_exec >= tradeObjectModel.min_qty_increment1) or (qty2_exec >= tradeObjectModel.min_qty_increment2):
            msg_ = f"Not updating StopLoss Order. Partial Fill L1: {qty1_exec} L2: {qty2_exec}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "warning")(msg_)
            return
        
        ##
        if tradeObjectModel.stop_loss_order_object.curr_status == TradeObjectStatus.CLOSED or tradeObjectModel.stop_loss_order_object.curr_status == TradeObjectStatus.CANCELLED: # 'cancelled':
            msg_ = f"StopLoss Order: {tradeObjectModel.stop_loss_order_object.curr_status}. Not updating"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "warning")(msg_)
            return

        ## TO TEST
        new_sl_price, order_side1, order_side2 = ProfitTakeStopLossMleg.get_stop_loss_price_side(tradeObjectModel)
        
        if new_sl_price == tradeObjectModel.stop_loss_order_object.price:
            msg_ = f"StopLoss Price: {new_sl_price} is same as the existing price. Not updating"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return

        ## Update SL Price in the object
        tradeObjectModel.stop_loss_order_object.price = new_sl_price
        ord_id_sl = tradeObjectModel.stop_loss_order_object.order_id

        ##
        msg_ = f"Modifying StopLoss Order. Order ID: {ord_id_sl}  Price: {new_sl_price}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        ## Modify the Order
        sl_modify_order_obj = modify_order_kwargs_mleg(tradeObjectModel=tradeObjectModel, order_id=ord_id_sl, stop_px=new_sl_price)
        _ = await zmq_client.send_request(sl_modify_order_obj)
        
        
    ## TO TEST
    @staticmethod
    async def update_pft_take_order(tradeObjectModel: order_objectMleg, zmq_client: ZMQ_TRADING_CLIENT):
        
        ## check if pft_take order is partially filled
        qty1_exec = abs(get_float(tradeObjectModel.profit_take_order_object.order_details.executed_qty1))
        qty2_exec = abs(get_float(tradeObjectModel.profit_take_order_object.order_details.executed_qty2))
        if qty1_exec > 0 or qty2_exec > 0:
            msg_ = "Not updating PftTake Order. Partial Fill"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "warning")(msg_)
            return
        
        ##
        if tradeObjectModel.profit_take_order_object.curr_status == TradeObjectStatus.CLOSED or tradeObjectModel.profit_take_order_object.curr_status == TradeObjectStatus.CANCELLED: # 'cancelled':
            msg_ = f"PftTake Order: {tradeObjectModel.profit_take_order_object.curr_status}. Not updating"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return
        
        ##
        new_tp_price, order_side1, order_side2 = ProfitTakeStopLossMleg.get_pft_take_price_side(tradeObjectModel)

        if new_tp_price == tradeObjectModel.profit_take_order_object.price:
            msg_ = f"PftTake Price: {new_tp_price} is same as the existing price. Not updating"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return
        
        ## Update TP Price in the object
        tradeObjectModel.profit_take_order_object.price = new_tp_price
        ord_id_tp = tradeObjectModel.profit_take_order_object.order_id

        ## Modify the Order
        tp_modify_order_obj = modify_order_kwargs_mleg(tradeObjectModel=tradeObjectModel, order_id=ord_id_tp, price=new_tp_price)

        msg_ = f"Modifying PftTake Order. Order ID: {ord_id_tp} Price: {new_tp_price}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        ##
        _ = await zmq_client.send_request(tp_modify_order_obj)


    @staticmethod
    async def update_profit_take_stop_loss_dict(tradeObjectModel: order_objectMleg, zmq_client: ZMQ_TRADING_CLIENT):
        '''
        Update the profitTake and stopLoss dict with the latest order details
        '''
        
        msg_ = f"Updating ProfitTake and StopLoss Dict"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        if tradeObjectModel.profit_take_order_object is not None:        
            ord_id_tp = tradeObjectModel.profit_take_order_object.order_id
            if tradeObjectModel.profit_take_order_object.curr_status == TradeObjectStatus.CLOSED:
                pass
            
            else:
                msg_ = f"Updating ProfitTake Order Dict. Order ID: {ord_id_tp}"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                
                tradeObjectModel.profit_take_order_object.order_dict[ord_id_tp] = await get_order_details(tradeObjectModel=tradeObjectModel, zmq_client=zmq_client, order_id=ord_id_tp)

        ####
        if tradeObjectModel.stop_loss_order_object is not None:
            try:
                ord_id_sl = tradeObjectModel.stop_loss_order_object.order_id
                if tradeObjectModel.stop_loss_order_object.curr_status == TradeObjectStatus.CLOSED:
                    pass
                
                else:
                    #
                    msg_ = f"Updating StopLoss Order Dict. Order ID: {ord_id_sl}"
                    configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                    
                    tradeObjectModel.stop_loss_order_object.order_dict[ord_id_sl] = await get_order_details(tradeObjectModel=tradeObjectModel, zmq_client=zmq_client, order_id=ord_id_sl)
            except Exception as e:
                tb_ = traceback.format_exc()
                msg_ = f"Error in updating StopLoss Order Dict. Order ID: {ord_id_sl}. Error: {e} \n Traceback: {tb_}. \n {tradeObjectModel.stop_loss_order_object}"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "error")(msg_)

                tradeObjectModel.stop_loss_order_object.order_dict[ord_id_sl] = await get_order_details(tradeObjectModel=tradeObjectModel, zmq_client=zmq_client, order_id=ord_id_sl)
            
        ##
        if tradeObjectModel.strategy_type == StrategyType.REVERSAL:
            if not tradeObjectModel.second_trade_executed:
                ord_id = tradeObjectModel.second_trade_order_id
                msg_ = f"Updating Second Entry Order Dict. Order ID: {ord_id}"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                
                if ord_id is not None:
                    tradeObjectModel.second_entry_order_set.add(ord_id)
                    tradeObjectModel.order_id_dict[ord_id] = await get_order_details(tradeObjectModel=tradeObjectModel, zmq_client=zmq_client, order_id=ord_id)
                    
                