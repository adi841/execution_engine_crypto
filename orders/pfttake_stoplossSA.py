
import copy
import datetime as dt
import numpy as np
import asyncio
import pandas as pd
import math
import traceback

from config import configObject
from orders.order_utils import place_market_order, round_to_increment, get_float, cancel_order, get_order_details, get_current_positionSA
from orders.order_object import order_object, profitTake_stopLoss_order
from orders.order_object_utils import pft_take_execution_params, stop_loss_execution_params
from orders.order_parameter_factory import get_order_kwargs, limit_order_kwargs_sa, modify_order_kwargs
from shared_codes.utils.misc_utils import check_nan
from shared_codes.utils.dataclass_utils import StrategyType
from server_client.client import ZMQ_TRADING_CLIENT
from utils.zmq_server_schema import SideEnum, TradeObjectStatus, OrderStatusState, OrderType, OrderInfo, OrderExecType, ExecPurpose

class ProfitTakeStopLossSA(object):
    
    def __init__(self):
        pass
    
    @staticmethod
    def get_init_order_info(order_id, remaining_qty, side):
        return OrderInfo(order_id=order_id, trd_obj_status=TradeObjectStatus.INIT, raw_order_status=OrderStatusState.OPEN, 
                         exec_type=OrderExecType.NEW, updated_time=None, sent_qty=remaining_qty, executed_qty=0.0, avg_price=0.0, remaining_qty=remaining_qty, side=side, 
                         raw_data=dict())
    
    
    @staticmethod
    async def send_target_pft_stop_loss_orders(tradeObjectModel: order_object, order_params, side, qty, price, exec_purpose, zmq_client: ZMQ_TRADING_CLIENT):
        
        ##
        tp_sl_place_order_obj = get_order_kwargs(tradeObjectModel=tradeObjectModel, order_params=order_params, side=side, qty=qty, price=price, exec_purpose=exec_purpose)
        id_ = await zmq_client.send_request(tp_sl_place_order_obj)
        
        msg_ = f"STOP LOSS Order ID: {id_} Side: {side} Qty: {qty} Price: {price} ExecPurpose: {exec_purpose}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        signal_time = dt.datetime.utcnow().replace(microsecond=0)
        order_details : OrderInfo = ProfitTakeStopLossSA.get_init_order_info(order_id=id_, remaining_qty=qty, side=side)
        
        return profitTake_stopLoss_order(order_id=id_, signal_id=tradeObjectModel.signal_id, order_details=order_details, qty_=qty, price=price, exec_purpose=exec_purpose, order_type=order_params.order_type, trading_model=tradeObjectModel.trading_model, 
                                         signal_time=signal_time, symbol=tradeObjectModel.symbol, side=side, lot_size=tradeObjectModel.lot_size)


    @staticmethod
    def get_stop_loss_price_side(tradeObjectModel: order_object):
        avg_price = ProfitTakeStopLossSA.get_avg_price(tradeObjectModel)
        sl_params: stop_loss_execution_params = tradeObjectModel.stop_loss_params

        if tradeObjectModel.side == SideEnum.BUY: # 'buy':
            stopLoss_price = avg_price * (1 - sl_params.stop_loss)
            stopLoss_price = round_to_increment(stopLoss_price, tradeObjectModel.tick_size, floor=True)
            stopLoss_price += tradeObjectModel.tick_size
            order_side = SideEnum.SELL # 'sell'
        
        elif tradeObjectModel.side == SideEnum.SELL: # 'sell':
            stopLoss_price = avg_price * (1 + sl_params.stop_loss)
            stopLoss_price = round_to_increment(stopLoss_price, tradeObjectModel.tick_size, floor=False)
            stopLoss_price -= tradeObjectModel.tick_size
            order_side = SideEnum.BUY # 'buy'
        
        else:
            msg_ = f"Invalid Side: {tradeObjectModel.side}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "critical")(msg_)
        
        if tradeObjectModel.strategy_type == StrategyType.QUOTE_REVERSAL:
            import ipdb; ipdb.set_trace()
            a = 1

        ##
        stopLoss_price = round(stopLoss_price, tradeObjectModel.tick_round)
        return stopLoss_price, order_side

    @staticmethod
    async def create_stop_loss_order(tradeObjectModel: order_object, qty, zmq_client: ZMQ_TRADING_CLIENT):
        
        #### CREATING STOP LOSS ORDER
        msg_ = f"Creating StopLoss Order: {qty}"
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
        stopLoss_price, order_side = ProfitTakeStopLossSA.get_stop_loss_price_side(tradeObjectModel)

        #
        msg_ = f"StopLoss Price: {stopLoss_price} Qty: {qty}. Side: {order_side}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        #
        if qty == 0.0:
            msg_ = f"StopLoss Order Qty: {qty} is 0.0. Adding epsilon to the order qty"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "warning")(msg_)
            
            # Adding epsilon to the order qty
            tradeObjectModel.status = TradeObjectStatus.TP_SL_EXECUTED # "tp_sl_executed"
            await ProfitTakeStopLossSA.update_profit_take_stop_loss_dict(tradeObjectModel, zmq_client=zmq_client)
            return
        
        #
        msg_ = f"StopLoss Order Price: {stopLoss_price} Qty: {qty} Side: {order_side}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        sl_orderobj = await ProfitTakeStopLossSA.send_target_pft_stop_loss_orders(tradeObjectModel=tradeObjectModel, order_params=sl_params, side=order_side, qty=qty, price=stopLoss_price, \
                                                                                exec_purpose=ExecPurpose.SA_STOP_LOSS_EXIT, zmq_client=zmq_client)
        
        tradeObjectModel.stop_loss_order_object = copy.deepcopy(sl_orderobj)
    
    @staticmethod
    def get_avg_price(tradeObjectModel: order_object):
        
        # if the avg price is less than 90% of current price, then use current price as avg price
        avg_price = tradeObjectModel.avg_price
        if avg_price < 0.1*tradeObjectModel.current_price:
            msg_ = f"Avg Price: {avg_price} < 0.1*Current Price: {tradeObjectModel.current_price}. Using Current Price as Avg Price"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "warning")(msg_)
            
            avg_price = tradeObjectModel.current_price
        
        if tradeObjectModel.side == SideEnum.BUY:
            avg_price = min(avg_price, tradeObjectModel.signal_price)
        
        elif tradeObjectModel.side == SideEnum.SELL:
            avg_price = max(avg_price, tradeObjectModel.signal_price)

        return avg_price

    
    @staticmethod
    def get_pft_take_price_side(tradeObjectModel: order_object):
        ##
        tp_params: pft_take_execution_params  = tradeObjectModel.pft_take_params
        avg_price = ProfitTakeStopLossSA.get_avg_price(tradeObjectModel)

        if tradeObjectModel.strategy_type in [StrategyType.REVERSAL, StrategyType.QUOTE_REVERSAL]:
            tp_price = tp_params.pft_take
        
        elif tradeObjectModel.strategy_type == StrategyType.BREAKOUT:
            if tradeObjectModel.side == SideEnum.BUY: #'buy':
                tp_price = avg_price * (1 + tp_params.pft_take)
            
            elif tradeObjectModel.side == SideEnum.SELL: # 'sell':
                tp_price = avg_price * (1 - tp_params.pft_take)

            else:
                msg_ = f"Invalid Side: {tradeObjectModel.side}"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "error")(msg_)
        
        ##
        if tradeObjectModel.side == SideEnum.BUY:
            order_side = SideEnum.SELL # 'sell'
        
        elif tradeObjectModel.side == SideEnum.SELL:
            order_side = SideEnum.BUY

        ##
        use_floor = True if tradeObjectModel.side == SideEnum.BUY else False
        tp_price = round_to_increment(tp_price, tradeObjectModel.tick_size, floor=use_floor)
        tp_price = round(tp_price, tradeObjectModel.tick_round)
        return tp_price, order_side

    @staticmethod
    async def profitTake_stopLoss_order(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT):
        
        '''
        ProfitTake orders will be smart post, whereas stopLoss orders will be smart stop        
        '''

        # prev_pos = tradeObjectModel.qty_side_dict.get("current_position", 0)
        # pos_sign = 1 if tradeObjectModel.side == SideEnum.BUY else -1
                
        # if prev_pos == 0:
        #     total_qty_exec = tradeObjectModel.total_qty_executed
        
        # else:
        #     total_qty_exec = pos_sign*tradeObjectModel.total_qty_executed + prev_pos
        #     total_qty_exec = abs(total_qty_exec)
        
        ##
        total_qty_exec = get_current_positionSA(tradeObjectModel)
        
        #### Creating stop loss orders
        msg_ = "Sending StopLoss"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        await ProfitTakeStopLossSA.create_stop_loss_order(tradeObjectModel, qty=total_qty_exec, zmq_client=zmq_client)
        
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

        # avg_price = ProfitTakeStopLossSA.get_avg_price(tradeObjectModel)
        # if tradeObjectModel.side == SideEnum.BUY: #'buy':
        #     tp_price = avg_price * (1 + tp_params.pft_take)
        #     order_side = SideEnum.SELL # 'sell'
        
        # elif tradeObjectModel.side == SideEnum.SELL: # 'sell':
        #     tp_price = avg_price * (1 - tp_params.pft_take)
        #     order_side = SideEnum.BUY # 'buy'

        # else:
        #     msg_ = f"Invalid Side: {tradeObjectModel.side}"
        #     configObject.masterlog.get_logger(tradeObjectModel.trading_model, "error")(msg_)
            
        # tp_price = round_to_increment(tp_price, tradeObjectModel.tick_size)
        tp_price, order_side = ProfitTakeStopLossSA.get_pft_take_price_side(tradeObjectModel)
        
        total_qty_exec = round(total_qty_exec, tradeObjectModel.order_qty_round)
        if total_qty_exec == 0.0:
            msg_ = f"Target Order Qty: {total_qty_exec} is 0.0. Ignoring the order qty"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "warning")(msg_)
            return
        
        #
        msg_ = f"Profit Take Order Price: {tp_price} Qty: {total_qty_exec} Side: {order_side}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        tp_orderobj = await ProfitTakeStopLossSA.send_target_pft_stop_loss_orders(tradeObjectModel=tradeObjectModel, order_params=tp_params, side=order_side, qty=total_qty_exec, price=tp_price, 
                                                                                exec_purpose=ExecPurpose.SA_PFT_TAKE_EXIT, zmq_client=zmq_client)
        tradeObjectModel.profit_take_order_object = copy.deepcopy(tp_orderobj)

        ## Assuming second entry qty is same as the first entry qty
        second_entry_qty = abs(int(tradeObjectModel.expected_qty))
        if tradeObjectModel.strategy_type == StrategyType.REVERSAL and (not tradeObjectModel.second_trade_executed) and (tradeObjectModel.second_entry_perc_away is not None):
            if tradeObjectModel.side == SideEnum.BUY:
                limit_price_ = tradeObjectModel.signal_price * (1 - tradeObjectModel.second_entry_perc_away)
                use_floor = True
            
            elif tradeObjectModel.side == SideEnum.SELL:
                limit_price_ = tradeObjectModel.signal_price * (1 + tradeObjectModel.second_entry_perc_away)
                use_floor = False

            ##
            limit_price_ = round_to_increment(limit_price_, tradeObjectModel.tick_size, floor=use_floor)
            limit_price_ = round(limit_price_, tradeObjectModel.tick_round)

            second_entry_order_obj = get_order_kwargs(tradeObjectModel, order_params=tradeObjectModel.second_entry_exec_params, side=tradeObjectModel.side, qty=str(second_entry_qty), 
                                                      price=limit_price_, exec_purpose=ExecPurpose.SA_INIT_EXEC_2ND_ENTRY)

            msg_ = f"Sending Reversal Second Entry Order: {limit_price_} Qty: {second_entry_qty} Side: {tradeObjectModel.side}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

            ## Creating limit order
            id_ = await zmq_client.send_request(second_entry_order_obj)

            msg_ = f"Limit Order ID: {id_} Side: {tradeObjectModel.side} Qty: {second_entry_qty} Price: {limit_price_}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

            ##
            tradeObjectModel.second_trade_order_id = id_
            tradeObjectModel.second_entry_limit_price = limit_price_

        
    @staticmethod
    async def cancel_send_mkt_order(tradeObjectModel: order_object, type_: str, zmq_client: ZMQ_TRADING_CLIENT, exec_purpose: ExecPurpose):

        assert type_ in ["stop_loss_order_object", "profit_take_order_object"], "Invalid type_: %s" % type_

        ## Order id
        ord_id = getattr(tradeObjectModel, type_).order_id

        msg_ = f"CANCELLING ORDER. TYPE: {type_} ORDER_ID: {ord_id}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        # await tradeObjectModel.zmq_client.send_request(req_type="cancel_order", order_id=ord_id, model=tradeObjectModel.trading_model, account=tradeObjectModel.account, ex_destination=tradeObjectModel.destination)
        await cancel_order(tradeObjectModel=tradeObjectModel, order_id=ord_id, zmq_client=zmq_client)
        getattr(tradeObjectModel, type_).order_dict[ord_id] = await get_order_details(tradeObjectModel=tradeObjectModel, zmq_client=zmq_client, order_id=ord_id)

        order_id_info = getattr(tradeObjectModel, type_).order_dict[ord_id]

        msg_ = f"Order status after cancelling: {order_id_info.trd_obj_status}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        remaining_qty = int(abs(order_id_info.sent_qty) - abs(order_id_info.executed_qty))
        msg_ = f"Placing Market Order for remaining qty: {remaining_qty}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        mkt_order_id = await place_market_order(tradeObjectModel=tradeObjectModel, side=order_id_info.side, qtty=remaining_qty, zmq_client=zmq_client, exec_purpose=exec_purpose)
        
        getattr(tradeObjectModel, type_).order_id = copy.deepcopy(mkt_order_id)
        # getattr(tradeObjectModel, type_).order_dict[mkt_order_id] = await zmq_client.send_request(req_type="get_order_detail", order_id=mkt_order_id)
        getattr(tradeObjectModel, type_).order_dict[mkt_order_id] = await get_order_details(tradeObjectModel=tradeObjectModel, zmq_client=zmq_client, order_id=mkt_order_id)

    @staticmethod
    async def check_second_entry(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT, second_entry_sl: float, second_entry_signal: int, second_entry_order_tag: str=None):
        '''
        Check if the second entry order is executed or not
        Assumning there is only 1 lot. 
        '''
        if tradeObjectModel.second_trade_executed:
            msg_ = f"Second Entry is Executed. Not checking"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return
        
        if second_entry_signal != 0 and tradeObjectModel.second_trade_order_id is None:
            msg_ = f"Second Entry Signal is 1 and second entry order id is None. Sending second entry order"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "critical")(msg_)
            return 

        ## check if the order is executed
        order_id = tradeObjectModel.second_trade_order_id
        order_id_details : OrderInfo = tradeObjectModel.order_id_dict[order_id]
        if order_id_details.trd_obj_status == TradeObjectStatus.CLOSED:
            msg_ = f"Second Entry Order Executed. Order ID: {order_id}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

            ## VERY IMPORTANT
            tradeObjectModel.second_trade_executed = True
            # Keeping it None, even if `tp/sl` are executed. Since we are calling `calculate_exec_stats`, the quantity will be updated. 
            tradeObjectModel.second_trade_order_id = None

            ## Cancel the stop loss and pft take order
            msg_ = f"Canceling ProfitTake Order. Order ID: {tradeObjectModel.profit_take_order_object.order_id}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            
            await cancel_order(tradeObjectModel=tradeObjectModel, order_id=tradeObjectModel.profit_take_order_object.order_id, zmq_client=zmq_client)

            ## CANCEL SL ORDER
            msg_ = f"Canceling StopLoss Order. Order ID: {tradeObjectModel.stop_loss_order_object.order_id}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

            await cancel_order(tradeObjectModel=tradeObjectModel, order_id=tradeObjectModel.stop_loss_order_object.order_id, zmq_client=zmq_client)

            ## Compute exec stats
            await tradeObjectModel.calculate_exec_stats()
            await tradeObjectModel.stop_loss_order_object.exec_stats()
            await tradeObjectModel.profit_take_order_object.exec_stats()

            ## Check if either SL or TP is executed/partially executed
            sl_exec_qty = tradeObjectModel.stop_loss_order_object.total_qty_executed
            tp_exec_qty = tradeObjectModel.profit_take_order_object.total_qty_executed
            
            if (sl_exec_qty >= tradeObjectModel.min_qty_increment) or (tp_exec_qty >= tradeObjectModel.min_qty_increment):
                msg_ = f"EITHER SL OR TP EXECUTED. SL: {sl_exec_qty} TP: {tp_exec_qty}. Closing the entire order"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "error")(msg_)

                await ProfitTakeStopLossSA.manage_order_cancellation_and_imbalance(tradeObjectModel, cancel_sl=True, cancel_tp=True, cancel_second_entry=False, zmq_client=zmq_client)
                return


            ##
            second_entry_exec_price = order_id_details.avg_price
            traded_price1 = ProfitTakeStopLossSA.get_avg_price(tradeObjectModel) # Init entry avg price

            new_stop_loss1 = ProfitTakeStopLossSA.compute_stop_loss(tradeObjectModel=tradeObjectModel, traded_price1=traded_price1, traded_price2=second_entry_exec_price, initial_stop_loss1=tradeObjectModel.initial_stop_loss, 
                                                 second_entry_sl=second_entry_sl, side=tradeObjectModel.side)

            ## Use stop loss 2. 100 * (1 - traded_price1[i] * (1 - stop_loss1[i]/100)/traded_price2[i])
            if tradeObjectModel.side == SideEnum.BUY:
                stop_price1 = traded_price1 * (1 - new_stop_loss1)
            elif tradeObjectModel.side == SideEnum.SELL:
                stop_price1 = traded_price1 * (1 + new_stop_loss1)

            ##
            avg_price = tradeObjectModel.avg_price

            if tradeObjectModel.side == SideEnum.BUY:
                new_stop_loss = abs((avg_price - stop_price1) / avg_price)
            elif tradeObjectModel.side == SideEnum.SELL:
                new_stop_loss = abs((stop_price1 - avg_price) / avg_price)

            ##
            tradeObjectModel.stop_loss_params.stop_loss = new_stop_loss

            ##
            msg_ = f"Sending New StopLoss Order. New StopLoss: {new_stop_loss}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            await ProfitTakeStopLossSA.profitTake_stopLoss_order(tradeObjectModel=tradeObjectModel, zmq_client=zmq_client)
        
        else:
            pass

    @staticmethod
    def compute_stop_loss(tradeObjectModel: order_object, traded_price1: float, traded_price2: float, initial_stop_loss1: float, second_entry_sl: float, side: SideEnum) -> float:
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
    async def pft_take_check_exit(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT):
        
        ####
        if tradeObjectModel.profit_take_order_object.curr_status == TradeObjectStatus.CLOSED:
            msg_ = f"ProfitTake Order Executed: Order ID: {tradeObjectModel.profit_take_order_object.order_id}. Status: Closed"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "debug")(msg_)            
            return

        # pft take param
        # pft_take_params: pft_take_execution_params = getattr(tradeObjectModel, f"pft_take_{key}_params")
        pft_take_params: pft_take_execution_params = tradeObjectModel.pft_take_params
        
        if abs(get_float(tradeObjectModel.profit_take_order_object.order_details.executed_qty)) > tradeObjectModel.min_qty_increment:
            if tradeObjectModel.profit_take_order_object.last_update is None:
                tradeObjectModel.profit_take_order_object.last_update = dt.datetime.utcnow()

        #### TIME CHECK
        if tradeObjectModel.profit_take_order_object.last_update is not None:
            dt_diff = (dt.datetime.utcnow() - tradeObjectModel.profit_take_order_object.last_update).total_seconds()
            if dt_diff > pft_take_params.max_timeout:
                msg_ = f"ProfitTake Order: Time Check. Time Diff: {dt_diff}. Cancelling and sending market order"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                
                await ProfitTakeStopLossSA.cancel_send_mkt_order(tradeObjectModel, "profit_take_order_object", zmq_client=zmq_client, exec_purpose=ExecPurpose.SA_TP_MARKET_EXIT)
                return

        #### PRICE CHECK
        if tradeObjectModel.profit_take_order_object.last_update is not None:
            current_price = tradeObjectModel.current_price
            # price of the profit take order
            target_price = tradeObjectModel.profit_take_order_object.price

            ## position=buy, order_side=sell. EntPrice=100, PB=110. If curPrice < 110(after partial fill), hit market
            if tradeObjectModel.side == SideEnum.BUY: # 'buy':
                if current_price < (target_price * (1-pft_take_params.max_mvnt)):
                    ## CANCEL, MARKET ORDER AND UPDATE ORDER STATUS
                    msg_ = f"Side: buy ProfitTake Order: Price Check. Current Price: {current_price} < Target Price: {target_price} max mvnt: {pft_take_params.max_mvnt}. Cancelling and sending market order"
                    configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                    
                    await ProfitTakeStopLossSA.cancel_send_mkt_order(tradeObjectModel, "profit_take_order_object", zmq_client=zmq_client, exec_purpose=ExecPurpose.SA_TP_MARKET_EXIT)
                    return

            ## position=sell, order_side=buy. EntPrice=100, PB=90. If curPrice > 90(after partial fill), hit market
            if tradeObjectModel.side == SideEnum.SELL: # 'sell':
                if current_price > (target_price * (1+pft_take_params.max_mvnt)):
                    ## CANCEL, MARKET ORDER AND UPDATE ORDER STATUS
                    msg_ = f"Side: sell ProfitTake Order: Price Check. Current Price: {current_price} > Target Price: {target_price} max mvnt: {pft_take_params.max_mvnt}. Cancelling and sending market order"
                    configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                    
                    await ProfitTakeStopLossSA.cancel_send_mkt_order(tradeObjectModel, "profit_take_order_object", zmq_client=zmq_client, exec_purpose=ExecPurpose.SA_TP_MARKET_EXIT)
                    return
                
    
    @staticmethod
    async def check_pft_take_orders(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT):
        ####
        msg_ = f"Checking ProfitTake Order"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        if tradeObjectModel.profit_take_order_object is None:
            msg_ = f"ProfitTake Order Object is None. Not checking"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return

        ## check pft take status
        await ProfitTakeStopLossSA.pft_take_check_exit(tradeObjectModel, zmq_client=zmq_client)

        ## This is the first time I will encouter the order state of target order
        if tradeObjectModel.profit_take_order_object.curr_status != TradeObjectStatus.CLOSED:
            return
        
        ##
        total_tp_exec = float(tradeObjectModel.profit_take_order_object.qty)

        msg_ = f"ProfitTake Order Executed: {total_tp_exec}. Order ID: {tradeObjectModel.profit_take_order_object.order_id}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        ####
        tradeObjectModel.profit_take_order_object.is_completed = True
        await ProfitTakeStopLossSA.manage_order_cancellation_and_imbalance(tradeObjectModel, cancel_sl=True, cancel_tp=False, cancel_second_entry=True, zmq_client=zmq_client)
    
    ###
    @staticmethod
    async def check_sl_exit(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT):
        
        ####
        if tradeObjectModel.stop_loss_order_object.curr_status == TradeObjectStatus.CLOSED: # 'closed':
            return

        sl_params: stop_loss_execution_params = tradeObjectModel.stop_loss_params
        
        if abs(get_float(tradeObjectModel.stop_loss_order_object.order_details.executed_qty)) > tradeObjectModel.min_qty_increment:
            if tradeObjectModel.stop_loss_order_object.last_update == None:
                msg_ = f"StopLoss Order: First Partial Fill. Setting last_update"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                
                tradeObjectModel.stop_loss_order_object.last_update = dt.datetime.utcnow()
        
        if tradeObjectModel.stop_loss_order_object.last_update is not None:
            dt_diff = (dt.datetime.utcnow() - tradeObjectModel.stop_loss_order_object.last_update).total_seconds()
            if dt_diff > sl_params.max_timeout:
                msg_ = f"StopLoss Order: Time Check. Time Diff: {dt_diff}. Cancelling and sending market order"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                
                ## CANCEL, MARKET ORDER AND UPDATE ORDER STATUS
                await ProfitTakeStopLossSA.cancel_send_mkt_order(tradeObjectModel, "stop_loss_order_object", zmq_client=zmq_client, exec_purpose=ExecPurpose.SA_SL_MARKET_EXIT)
                
                
        ##
        current_price = tradeObjectModel.current_price
        ## price of the stop loss order
        target_price = tradeObjectModel.stop_loss_order_object.price
        
        ## position=buy, order_side=sell. EntPrice=100, SL=90. If curPrice < 90, hit market
        if tradeObjectModel.side == SideEnum.BUY: # 'buy':
            if current_price < (target_price * (1-sl_params.max_mvnt)):
                msg_ = f"Side: buy StopLoss Order: Price Check. Current Price: {current_price} < Target Price: {target_price} max mvnt: {sl_params.max_mvnt}. Cancelling and sending market order"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                
                await ProfitTakeStopLossSA.cancel_send_mkt_order(tradeObjectModel, "stop_loss_order_object", zmq_client=zmq_client, exec_purpose=ExecPurpose.SA_SL_MARKET_EXIT)

        ## position=sell, order_side=buy. EntPrice=100, SL=110. If curPrice > 110, hit market
        if tradeObjectModel.side == SideEnum.SELL: # 'sell':
            if current_price > (target_price * (1+sl_params.max_mvnt)):
                msg_ = f"Side: sell StopLoss Order: Price Check. Current Price: {current_price} > Target Price: {target_price} max mvnt: {sl_params.max_mvnt}. Cancelling and sending market order"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                
                ## CANCEL, MARKET ORDER AND UPDATE ORDER STATUS
                await ProfitTakeStopLossSA.cancel_send_mkt_order(tradeObjectModel, "stop_loss_order_object", zmq_client=zmq_client, exec_purpose=ExecPurpose.SA_SL_MARKET_EXIT)


    @staticmethod
    async def check_stop_loss_orders(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT):
        ##
        if tradeObjectModel.stop_loss_order_object is None:
            msg_ = f"StopLoss Order Object is None. Not checking"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return
        
        ####
        await ProfitTakeStopLossSA.check_sl_exit(tradeObjectModel, zmq_client=zmq_client)

        ####
        """No point cancelling if SL remains partially filled and TP is hit. Only Cancel if SL is fully filled"""
        if tradeObjectModel.stop_loss_order_object.curr_status == TradeObjectStatus.CLOSED: # 'closed':
            msg_ = f"StopLoss Order Executed: Order ID: {tradeObjectModel.stop_loss_order_object.order_id}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            tradeObjectModel.status = TradeObjectStatus.TP_SL_EXECUTED # "tp_sl_executed"
            await ProfitTakeStopLossSA.manage_order_cancellation_and_imbalance(tradeObjectModel, cancel_sl=False, cancel_tp=True, cancel_second_entry=True, zmq_client=zmq_client)
    
    @staticmethod
    async def manage_order_cancellation_and_imbalance(tradeObjectModel: order_object, cancel_sl: bool, cancel_tp: bool, cancel_second_entry: bool, zmq_client: ZMQ_TRADING_CLIENT):
        """
        Manage the cancellation of orders and handle any imbalance in the order book.
        """
        if cancel_sl:
            ## CHeck if sl is present, and if it is, then send cancel order
            if tradeObjectModel.stop_loss_order_object is not None:
                msg_ = f"Canceling StopLoss Order. Order ID: {tradeObjectModel.stop_loss_order_object.order_id}"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                
                sl_order_id = tradeObjectModel.stop_loss_order_object.order_id
                await cancel_order(tradeObjectModel=tradeObjectModel, order_id=sl_order_id, zmq_client=zmq_client)

        if cancel_tp:
            ## CHeck if tp is present, and if it is, then send cancel order
            if tradeObjectModel.profit_take_order_object is not None:
                msg_ = f"Canceling ProfitTake Order. Order ID: {tradeObjectModel.profit_take_order_object.order_id}"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                
                tp_order_id = tradeObjectModel.profit_take_order_object.order_id
                await cancel_order(tradeObjectModel=tradeObjectModel, order_id=tp_order_id, zmq_client=zmq_client)

        if cancel_second_entry:
            ## CHeck if tp is present, and if it is, then send cancel order
            if tradeObjectModel.strategy_type == StrategyType.REVERSAL and tradeObjectModel.second_trade_order_id is not None:
                msg_ = f"Canceling Second Entry Order. Order ID: {tradeObjectModel.second_trade_order_id}"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                
                second_entry_order_id = tradeObjectModel.second_trade_order_id
                await cancel_order(tradeObjectModel=tradeObjectModel, order_id=second_entry_order_id, zmq_client=zmq_client)
        
        ## Query the order status for all
        await ProfitTakeStopLossSA.update_profit_take_stop_loss_dict(tradeObjectModel, zmq_client=zmq_client)

        ## Update the order exec stats
        if tradeObjectModel.stop_loss_order_object is not None:
            await tradeObjectModel.stop_loss_order_object.exec_stats()
        
        if tradeObjectModel.profit_take_order_object is not None:
            await tradeObjectModel.profit_take_order_object.exec_stats()

        """
        if qty sequence:
            +2, -1, +2
            get_current_positionSA(tradeObjectModel) = +2
        """
        total_qty = get_current_positionSA(tradeObjectModel)
        total_qty = total_qty*-1 if tradeObjectModel.side == SideEnum.SELL else total_qty

        ##
        tp_sl_mult = -1 if tradeObjectModel.side == SideEnum.BUY else 1 # This is tp/sl so opposite of the side

        tp_qty = 0
        if tradeObjectModel.profit_take_order_object is not None:
            tp_qty = tradeObjectModel.profit_take_order_object.total_qty_executed * tp_sl_mult
        
        sl_qty = 0
        if tradeObjectModel.stop_loss_order_object is not None:
            sl_qty = tradeObjectModel.stop_loss_order_object.total_qty_executed * tp_sl_mult
        
        ##
        second_entry_qty = 0
        if tradeObjectModel.strategy_type == StrategyType.REVERSAL and tradeObjectModel.second_trade_order_id is not None:
            second_entry_mult = 1 if tradeObjectModel.side == SideEnum.BUY else -1
            second_entry_qty = tradeObjectModel.order_id_dict[tradeObjectModel.second_trade_order_id].executed_qty * second_entry_mult
        
        ##
        imbalance_qty = total_qty + sl_qty + tp_qty + second_entry_qty
        
        msg_ = f"TOTAL QTY: {total_qty} SL QTY: {sl_qty} TP QTY: {tp_qty} Second Entry QTY: {second_entry_qty} Imbalance Qty: {imbalance_qty}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        if imbalance_qty != 0:
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "critical")(msg_)

            ## Sending aggressive order for the rest. Send market order
            side_ = SideEnum.BUY if imbalance_qty < 0 else SideEnum.SELL # if imbalance_qty = -1, then send buy order of 1 qty
            mkt_order_id = await place_market_order(tradeObjectModel=tradeObjectModel, side=side_, qtty=abs(imbalance_qty), zmq_client=zmq_client, exec_purpose=ExecPurpose.SA_IMBALANCE_MARKET_EXIT)

            msg_ = f"Placing Market Order for remaining qty: {imbalance_qty}. Order ID: {mkt_order_id}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        ##
        tradeObjectModel.status = TradeObjectStatus.TP_SL_EXECUTED


    @staticmethod
    async def update_second_entry_order(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT, second_entry_new_price: float):
        
        ##
        if tradeObjectModel.side == SideEnum.BUY:
            use_floor = True
        
        elif tradeObjectModel.side == SideEnum.SELL:
            use_floor = False

        ##
        second_entry_new_price = round_to_increment(second_entry_new_price, tradeObjectModel.tick_size, floor=use_floor)
        second_entry_new_price = round(second_entry_new_price, tradeObjectModel.tick_round)

        ##
        if second_entry_new_price == tradeObjectModel.second_entry_limit_price:
            msg_ = f"New Second Entry Price: {second_entry_new_price} is same as the existing price. Not updating"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return

        ## Modify the Order
        second_entry_order_id = tradeObjectModel.second_trade_order_id

        order_qty = abs(int(float(tradeObjectModel.expected_qty)))
        side = tradeObjectModel.side
        tradeObjectModel.second_entry_limit_price = second_entry_new_price

        msg_ = f"Modifying SecondEntry Order. Order ID: {second_entry_order_id} Side: {side} Qty: {order_qty} Price: {second_entry_new_price}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        ##
        tp_modify_order_obj = modify_order_kwargs(tradeObjectModel=tradeObjectModel, order_id=second_entry_order_id, side=side, order_type=OrderType.LIMIT, qty=order_qty, price=second_entry_new_price, hit_market=False)
        _ = await zmq_client.send_request(tp_modify_order_obj)


    @staticmethod
    async def update_stop_loss_order(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT):
        
        ## cancel existing stop loss order
        if abs(get_float(tradeObjectModel.stop_loss_order_object.order_details.executed_qty)) > 0:
            msg_ = f"Not updating StopLoss Order. Partial Fill: {tradeObjectModel.stop_loss_order_object.order_details.executed_qty}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "warning")(msg_)
            return
        
        ##
        if tradeObjectModel.stop_loss_order_object.curr_status == TradeObjectStatus.CLOSED or tradeObjectModel.stop_loss_order_object.curr_status == TradeObjectStatus.CANCELLED: # 'cancelled':
            msg_ = f"StopLoss Order: {tradeObjectModel.stop_loss_order_object.curr_status}. Not updating"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "warning")(msg_)
            return

        ## TO TEST
        new_sl_price, sl_side = ProfitTakeStopLossSA.get_stop_loss_price_side(tradeObjectModel)
        
        if new_sl_price == tradeObjectModel.stop_loss_order_object.price:
            msg_ = f"StopLoss Price: {new_sl_price} is same as the existing price. Not updating"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return

        ## Update SL Price in the object
        tradeObjectModel.stop_loss_order_object.price = new_sl_price

        ord_id_sl = tradeObjectModel.stop_loss_order_object.order_id

        order_qty = float(tradeObjectModel.stop_loss_order_object.order_details.remaining_qty)
        order_qty = abs(int(round(order_qty, tradeObjectModel.order_qty_round)))

        ##
        msg_ = f"Modifying StopLoss Order. Order ID: {ord_id_sl} Side: {sl_side} Qty: {order_qty} Price: {new_sl_price}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        ## Modify the Order
        sl_modify_order_obj = modify_order_kwargs(tradeObjectModel=tradeObjectModel, order_id=ord_id_sl, side=sl_side, order_type=OrderType.STOP_MARKET, qty=order_qty, stop_px=new_sl_price, hit_market=True)
        _ = await zmq_client.send_request(sl_modify_order_obj)
        
        
    ## TO TEST
    @staticmethod
    async def update_pft_take_order(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT):
        
        ## check if pft_take order is partially filled
        if abs(get_float(tradeObjectModel.profit_take_order_object.order_details.executed_qty)) > 0:
            msg_ = f"Not updating PftTake Order. Partial Fill: {tradeObjectModel.profit_take_order_object.order_details.executed_qty}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "warning")(msg_)
            return
        
        ##
        if tradeObjectModel.profit_take_order_object.curr_status == TradeObjectStatus.CLOSED or tradeObjectModel.profit_take_order_object.curr_status == TradeObjectStatus.CANCELLED: # 'cancelled':
            msg_ = f"PftTake Order: {tradeObjectModel.profit_take_order_object.curr_status}. Not updating"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return
        
        ##
        new_tp_price, order_side = ProfitTakeStopLossSA.get_pft_take_price_side(tradeObjectModel)

        if new_tp_price == tradeObjectModel.profit_take_order_object.price:
            msg_ = f"PftTake Price: {new_tp_price} is same as the existing price. Not updating"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            return
        
        ## Update TP Price in the object
        tradeObjectModel.profit_take_order_object.price = new_tp_price
        ord_id_tp = tradeObjectModel.profit_take_order_object.order_id

        ## Modify the Order
        order_qty = abs(float(tradeObjectModel.profit_take_order_object.qty))
        tp_modify_order_obj = modify_order_kwargs(tradeObjectModel=tradeObjectModel, order_id=ord_id_tp, side=order_side, order_type=OrderType.LIMIT, qty=order_qty, price=new_tp_price, hit_market=False)

        msg_ = f"Modifying PftTake Order. Order ID: {ord_id_tp} Side: {order_side} Qty: {order_qty} Price: {new_tp_price}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        ##
        _ = await zmq_client.send_request(tp_modify_order_obj)


    @staticmethod
    async def update_profit_take_stop_loss_dict(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT):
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
                