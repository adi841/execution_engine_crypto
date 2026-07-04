import datetime as dt
import copy
import pandas as pd

from config import configObject
from orders.order_utils import place_market_order, get_float, cancel_order, get_order_details
from orders.order_object import order_object
from orders.pfttake_stoplossSA import ProfitTakeStopLossSA
from orders.order_parameter_factory import modify_order_kwargs
from server_client.client import ZMQ_TRADING_CLIENT
from utils.zmq_server_schema import TradeObjectStatus, OrderInfo, SideEnum, OrderType
from shared_codes.utils.dataclass_utils import TradingParams, StrategyType
from utils.exec_utils import cancel_tp_sl_orders, BaseExecutionUtils

import warnings
warnings.filterwarnings("ignore")

class RunExecutionSA(ProfitTakeStopLossSA, BaseExecutionUtils):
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
    async def completed_order(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT):
        msg_ = f"Order Closed: {tradeObjectModel.order_id} for model: {tradeObjectModel.trading_model}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        tradeObjectModel.status = TradeObjectStatus.CLOSED
        await tradeObjectModel.calculate_exec_stats()

        msg_ = f"Intial Total Qty {tradeObjectModel.total_qty_executed} for model: {tradeObjectModel.trading_model}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        msg_ = f"Execution Completed: {tradeObjectModel.trading_model}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        if not tradeObjectModel.go_flat: ## Not to Put stoploss and profit take orders in case of goFlat
            msg_ = "sending pft_take_stop_loss_order"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            
            await RunExecutionSA.profitTake_stopLoss_order(tradeObjectModel, zmq_client)

        else:
            tradeObjectModel.status = TradeObjectStatus.COMPLETED
    
    
    @staticmethod
    async def update_order_id_dict(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT, put_sl_tp=True, order_id=None):
        '''
        Update order_id_dict
        '''
        if not tradeObjectModel.order_id:
            return
        
        msg_ = f"Updating order_id_dict: {tradeObjectModel.order_id} for model: {tradeObjectModel.trading_model}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "debug")(msg_)

        if not order_id:
            order_details : OrderInfo = await get_order_details(tradeObjectModel, zmq_client, tradeObjectModel.order_id)

        else:
            order_details : OrderInfo = await get_order_details(tradeObjectModel, zmq_client, order_id)
            return order_details
        
        ## Order status and remaining quantity
        msg_ = f"Order Status: {order_details.trd_obj_status} for model: {tradeObjectModel.trading_model}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "debug")(msg_)

        msg_ = f"Order Remaining Quantity: {order_details.remaining_qty} for model: {tradeObjectModel.trading_model}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "debug")(msg_)
        
        ## Updating
        tradeObjectModel.order_id_dict[tradeObjectModel.order_id] = order_details
        tradeObjectModel.status = order_details.trd_obj_status
        
        if order_details.trd_obj_status == TradeObjectStatus.CLOSED and put_sl_tp:
            RunExecutionSA.update_post_fill_parameters(tradeObjectModel)
            await RunExecutionSA.completed_order(tradeObjectModel, zmq_client)

    
    @staticmethod
    async def first_entry_post_update_checks(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT, signal_row: pd.Series):

        ##
        if tradeObjectModel.status == TradeObjectStatus.CLOSED:
            return
        
        if tradeObjectModel.strategy_type == StrategyType.QUOTE_REVERSAL:
            new_signal_price = signal_row["price"]
            signal = signal_row["signal"]

            ##
            order_id = tradeObjectModel.order_id
            quantity = tradeObjectModel.expected_qty

            ##
            tradeObjectModel.order_id_dict[order_id].limit_price
            if new_signal_price != tradeObjectModel.signal_price:
                init_modify_order_obj = modify_order_kwargs(tradeObjectModel=tradeObjectModel, order_id=order_id, side=tradeObjectModel.side, order_type=OrderType.LIMIT, 
                                                        qty=quantity, price=new_signal_price, hit_market=True)

                ##
                _ = await zmq_client.send_request(init_modify_order_obj)

                ##
                tradeObjectModel.signal_price = new_signal_price
            
            if signal != 0:
                msg_ = f"Signal in not 0. Quoting reversal. Sending market order"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

                await cancel_order(tradeObjectModel=tradeObjectModel, order_id=order_id, zmq_client=zmq_client)
                ord_details : OrderInfo = await get_order_details(tradeObjectModel, zmq_client, order_id)
                tradeObjectModel.order_id_dict[order_id] = copy.deepcopy(ord_details)

                mkt_order_id = await place_market_order(tradeObjectModel=tradeObjectModel, side=tradeObjectModel.side, qtty=str(quantity), zmq_client=zmq_client)
                tradeObjectModel.order_id = copy.deepcopy(mkt_order_id)


    @staticmethod
    async def check_init_mkt_order(tradeObjectModel: order_object, zmq_client: ZMQ_TRADING_CLIENT):

        if tradeObjectModel.init_execution_params.order_type in ["custom_execution_1", "sa_init_exec_1", "pairs_init_exec_1", "pairs_pft_take_1", "pairs_stop_loss_1"]:
            return
        
        if tradeObjectModel.strategy_type == StrategyType.QUOTE_REVERSAL:
            return

        hit_market = False
        now_dt = dt.datetime.utcnow()
        if tradeObjectModel.side == SideEnum.BUY and tradeObjectModel.current_price >= (tradeObjectModel.signal_price*(1+tradeObjectModel.init_execution_params.max_mvnt)):
            hit_market = True
        
        elif tradeObjectModel.side == SideEnum.SELL and tradeObjectModel.current_price <= (tradeObjectModel.signal_price*(1-tradeObjectModel.init_execution_params.max_mvnt)):
            hit_market = True
        
        elif (now_dt - tradeObjectModel.init_order_sent_time).total_seconds() > tradeObjectModel.init_execution_params.max_timeout:
            hit_market = True
            
        if hit_market:
            ord_id = tradeObjectModel.order_id
            msg_ = f"HIT MARKET FOR INIT ORDER. \n CANCELLING INIT ORDER. ORDER_ID: {ord_id}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            
            # await zmq_client.send_request(req_type="cancel_order", order_id=ord_id, model=tradeObjectModel.trading_model, account=tradeObjectModel.account, ex_destination=tradeObjectModel.destination)
            await cancel_order(tradeObjectModel=tradeObjectModel, order_id=ord_id, zmq_client=zmq_client)
            ord_details : OrderInfo = await get_order_details(tradeObjectModel, zmq_client, ord_id)
            tradeObjectModel.order_id_dict[ord_id] = copy.deepcopy(ord_details)
            
            ##
            msg_ = f"Order status after cancelling: {ord_details.trd_obj_status}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

            msg_ = f"Placing Market Order for remaining qty: {ord_details.remaining_qty}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
            
            remaining_qty = float(ord_details.sent_qty - ord_details.executed_qty)
            if remaining_qty >= tradeObjectModel.min_order_size:
                mkt_order_id = await place_market_order(tradeObjectModel=tradeObjectModel, side=ord_details.side, qtty=str(remaining_qty), zmq_client=zmq_client)

                tradeObjectModel.order_id = copy.deepcopy(mkt_order_id)
                tradeObjectModel.order_id_dict[mkt_order_id] = await get_order_details(tradeObjectModel, zmq_client, mkt_order_id)
            
            ##
            await RunExecutionSA.completed_order(tradeObjectModel, zmq_client)



async def get_position_dictSA(tradeObjectModel: order_object, trading_params: TradingParams, zmq_client: ZMQ_TRADING_CLIENT):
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

    ##    
    if tradeObjectModel.status in  [TradeObjectStatus.TP_SL_EXECUTED, TradeObjectStatus.COMPLETED]: # ["tp_sl_executed", "completed"]:
        return {'current_position': 0.0}

    if tradeObjectModel.status == TradeObjectStatus.OPEN: # open, 
        msg_ = "Cancelling Open Orders"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        # await zmq_client.send_request(req_type="cancel_order", order_id=tradeObjectModel.order_id, model=tradeObjectModel.trading_model, account=tradeObjectModel.account, ex_destination=tradeObjectModel.destination)
        await cancel_order(tradeObjectModel=tradeObjectModel, order_id=tradeObjectModel.order_id, zmq_client=zmq_client)
        await RunExecutionSA.update_order_id_dict(tradeObjectModel, zmq_client, put_sl_tp=False)

        ########. Only Calculate when the order is open
        await tradeObjectModel.calculate_exec_stats()
        
    if tradeObjectModel.strategy_type == StrategyType.REVERSAL:
        if (tradeObjectModel.second_trade_order_id is not None) and (not tradeObjectModel.second_trade_executed):
            second_trade_order_id = tradeObjectModel.second_trade_order_id

            msg_ = f"Second Trade Order ID: {tradeObjectModel.second_trade_order_id}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

            await cancel_order(tradeObjectModel=tradeObjectModel, order_id=second_trade_order_id, zmq_client=zmq_client)

            ##
            order_details : OrderInfo = await get_order_details(tradeObjectModel=tradeObjectModel, zmq_client=zmq_client, order_id=second_trade_order_id)
            
            ## Order status and remaining quantity
            msg_ = f"Second Order Status: {order_details.trd_obj_status}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "debug")(msg_)

            msg_ = f"Order Remaining Quantity: {order_details.remaining_qty}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "debug")(msg_)
            
            ## Updating
            tradeObjectModel.order_id_dict[second_trade_order_id] = order_details

            ## In case the order was filled
            await tradeObjectModel.calculate_exec_stats()

    
    tp_sl_exec_qty = 0
    if tradeObjectModel.status == TradeObjectStatus.CLOSED: # 'closed': # closed
        await cancel_tp_sl_orders(tradeObjectModel, zmq_client)
        
        pft_take_exec = 0
        if tradeObjectModel.profit_take_order_object:
            ord_id_tp = tradeObjectModel.profit_take_order_object.order_id
            tradeObjectModel.profit_take_order_object.order_dict[ord_id_tp] = await get_order_details(tradeObjectModel, zmq_client=zmq_client, order_id=ord_id_tp)    # zmq_client.send_request(req_type="get_order_detail", order_id=ord_id_tp)

            # executed_qty
            tp_sl_exec_qty += get_float(tradeObjectModel.profit_take_order_object.order_dict[ord_id_tp].executed_qty)
            pft_take_exec += get_float(tradeObjectModel.profit_take_order_object.order_dict[ord_id_tp].executed_qty)
            
            ##
            await tradeObjectModel.profit_take_order_object.exec_stats()
            

        sl_exec = 0
        if tradeObjectModel.stop_loss_order_object:
            ord_id_sl = tradeObjectModel.stop_loss_order_object.order_id
            tradeObjectModel.stop_loss_order_object.order_dict[ord_id_sl] = await get_order_details(tradeObjectModel, zmq_client=zmq_client, order_id=ord_id_sl) #  zmq_client.send_request(req_type="get_order_detail", order_id=ord_id_sl)
            
            ##
            tp_sl_exec_qty += get_float(tradeObjectModel.stop_loss_order_object.order_dict[ord_id_sl].executed_qty)
            sl_exec += get_float(tradeObjectModel.stop_loss_order_object.order_dict[ord_id_sl].executed_qty)

            await tradeObjectModel.stop_loss_order_object.exec_stats()
            
        ##
        msg_ = f"Total Profit Take Executed Qty: {pft_take_exec}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
        msg_ = f"Total Stop Loss Executed Qty: {sl_exec}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
    ##
    msg_ = f"Total TP/SL Executed Qty: {tp_sl_exec_qty}"
    configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        
    current_executed_qty = tradeObjectModel.total_qty_executed - tp_sl_exec_qty
    current_executed_qty = (current_executed_qty * -1) if tradeObjectModel.side == SideEnum.SELL else current_executed_qty
    prev_current_position = tradeObjectModel.qty_side_dict.get('current_position', 0)

    ## A hack to avoid floating point errors
    current_position = current_executed_qty + prev_current_position
    current_position = current_position if abs(current_position) > (configObject.qty_eps) else 0

    # outstanding_ords = get_outstanding_ords(tradeObjectModel, current_position)
    
    msg_ = f"Order Status: {tradeObjectModel.status}"
    configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

    msg_ = f'prev_current_position: {prev_current_position}, current_executed_qty: {current_executed_qty}, current_position: {current_position}, total_qty_executed: {tradeObjectModel.total_qty_executed}'
    configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

    msg_ = f'Current Dollar Value Position: {tradeObjectModel.current_price * current_position}'
    configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

    return {'current_position': current_position} # , "outstanding_ords": outstanding_ords

