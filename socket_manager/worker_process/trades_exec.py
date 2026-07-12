
import zmq
import zmq.asyncio
from functools import partial
import pickle
import time
import asyncio
import pandas as pd
import numpy as np
import traceback
import copy
import datetime as dt
from typing import Dict
from abc import ABC, abstractmethod
from multiprocessing import Queue
import psutil
import os
import random
import redis.asyncio as redis

from config.config_read import configObject
from orders.order_utils import new_quantity_order, get_current_positionSA, get_current_positionMleg
from orders.order_object_utils import create_order_object
from server_client.client import ZMQ_TRADING_CLIENT
from socket_manager.base import Base, SocketPurpose, SocketType
from shared_codes.utils.dataclass_utils import MsgType, TradingParams, OHLCV, PushSignal, TaskType, DumpStrategyObject, SymbolInfo, TradingParamsMleg, StrategyType
from shared_codes.utils.zmq_utils import async_event_monitoring, set_dealer_socketopt
from shared_codes.utils.config_utils import dump_strategy_object
from shared_codes.utils.market_timings_utils import is_market_open, get_last_market_open_time
from utils.exec_utils import check_exit, get_str_exec_state
from utils.exec_utils_sa import  RunExecutionSA, get_position_dictSA
from utils.exec_utils_mleg import RunExecutionMleg, get_position_dictMleg
from utils.zmq_server_schema import TradeObjectStatus, SideEnum, SocketNotConnectedException, MaxRetryException, ExecutionLegs, InvalidOrderStateException
from shared_codes.utils.misc_utils import check_nan
from orders.order_object import order_object, order_objectMleg
from orders.order_parameter_factory import get_time_duration_order_kwargs


# import line_profiler
# import atexit

# # Use a shared global profiler instead of creating a new one
# try:
#     profile  # type: ignore  # noqa: F821
# except NameError:
#     file_name = os.path.basename(__file__)
#     profile = line_profiler.LineProfiler()
#     atexit.register(profile.print_stats)
#     atexit.register(profile.dump_stats, file_name.replace("py", "txt"))



EPS = np.finfo(float).eps
DELTA_SIGNAL_PRICE_BA = 90 # in seconds. 

class TradesExec(Base):
    def __init__(self, socket_config_key: str):
        super().__init__(socket_config_key)
        self.setup_trades_executor()
        self.redis_client = None

    @abstractmethod
    def init_vars(self):
        self.trades_exec_coroutine_dict = {}
        self.trading_param_dict: Dict[int: TradingParams]  = {}
        self.price_dict: Dict[str: OHLCV] = {}
        self.all_orders_dict: Dict[int: order_object] = {}
        self.child_socket_dict: Dict[int: ZMQ_TRADING_CLIENT] = {}
        self.tx_log = ""
        self.INSTRUMENT_STATUS_DICT : Dict[str: int] = {} # symbol: status
        self.symbol_info : Dict[str: SymbolInfo] = {}
        self.rollover_dict : Dict[str:str] = {} # {current_symbol: rollover_symbol} {YMU24: YMZ24}

    async def redis_push_data(self, data):
        try:
            if self.redis_client is None:
                await self.redis_connect()
                
            # Ping with timeout to check if Redis is available
            await asyncio.wait_for(self.redis_client.ping(), timeout=1.0)
        except (asyncio.TimeoutError, redis.ConnectionError, redis.TimeoutError, Exception) as e:
            # Try to reconnect with timeout
            try:
                await self.redis_connect()
                await asyncio.wait_for(self.redis_client.ping(), timeout=1.0)
            except Exception as reconnect_error:
                configObject.masterlog.get_logger(self.tx_log, "error")(f"Redis unavailable, dropping data: {reconnect_error}")
                return  # Exit gracefully without blocking
        
        try:
            # Push data with timeout
            await asyncio.wait_for(self.redis_client.rpush(self.redis_queue_name, data),timeout=1.0)

        except (asyncio.TimeoutError, redis.ConnectionError, redis.TimeoutError, Exception) as e:
            configObject.masterlog.get_logger(self.tx_log, "error")(f"Failed to push data to Redis: {e}")

    def setup_trades_executor(self):
        trades_exec_connect_address = configObject.socket_config[self.socket_config_key]["trades_forwarder"]
        msg_ = f"Setting up the Execution Router on {trades_exec_connect_address}"
        configObject.masterlog.get_logger(self.tx_log, "info")(msg_)
        
        identity_name = "trades_executor_" + str(time.time_ns())
        
        self.trades_executor = self.context.socket(zmq.DEALER)
        self.trades_executor = set_dealer_socketopt(self.trades_executor)
        self.trades_executor.setsockopt(zmq.IDENTITY, identity_name.encode("utf-8")) # this is the identity of the socket
        
        self.trades_executor.connect(trades_exec_connect_address)
        self.trades_executor_monitor = self.trades_executor.get_monitor_socket()
        
        ##
        self.update_socket_lists(self.trades_executor, type=SocketPurpose.TRADES_EXECUTOR, profile=SocketType.DEALER, poll=True)
        self.update_socket_lists(self.trades_executor_monitor, type=SocketPurpose.TRADES_EXECUTOR, profile=SocketType.MONITOR, poll=True)

        self.callback_dict[self.trades_executor] = self.handle_trades_executor
        self.callback_dict[self.trades_executor_monitor] = partial(async_event_monitoring, 
                                                                   callback=partial(self.dealer_router_event_monitor, type=SocketPurpose.TRADES_EXECUTOR))
    
    
    async def send_push_data(self, msg_type, child_model, status):
        snd_signal = PushSignal(msg_type, child_model, status)
        redis_data = pickle.dumps((msg_type, snd_signal))
        await self.redis_push_data(redis_data)
        await self.push_data(msg_type, snd_signal)
    
    async def exec_done_callback(self, task):
        """
        1. Delete the task from the `trades_exec_coroutine_dict`
        2. Print the result of the task
        3. Push socket results
        4. ququeu
        5. disconnect the zmq exec socket `self.child_socket_dict`
        6. delete the `self.child_socket_dict`
        """
        try:
            task_name : str = task.get_name()

            msg_ = "Task is done: {}".format(task_name)
            configObject.masterlog.get_logger("exec_done_callback", "info")(msg_)
            configObject.masterlog.get_logger(self.tx_log, "info")(msg_)
            if task.done() and task.cancelled():
                child_model = int(task_name.split("_")[0])
                await self.send_push_data(MsgType.PUSH_SIGNAL_EXIT, int(child_model), "cancelled")

                msg_ = "Task is cancelled: {}".format(task_name)
                configObject.masterlog.get_logger(child_model, "error")(msg_)
                       
            elif task.done():
                child_model, status = task.result()
                await self.send_push_data(MsgType.PUSH_SIGNAL_EXIT, int(child_model), status)
                
                ## Dumping the order_object and setting load_obj_db=False
                strat_obj = DumpStrategyObject(child_trading_model=child_model, load_obj_db=False, execution_state="completed", strategy_object=b'', qty=0)
                await dump_strategy_object(config_object=configObject, strat_obj=strat_obj)
            
            else:
                msg_ = "Task is not done: {}".format(task_name)
                configObject.masterlog.get_logger("exec_done_callback", "warning")(msg_)
        
        except asyncio.CancelledError:
            child_model = int(task_name.split("_")[0])
            await self.send_push_data(MsgType.PUSH_SIGNAL_EXIT, int(child_model), "cancelled")
        
        except Exception as e:
            try:
                tb = traceback.format_exc()
                msg_ = 'TRACEBACK: \n' + str(tb)
                configObject.masterlog.get_logger(child_model, "error")(msg_)
                
                child_model = int(task_name.split("_")[0])
                await self.send_push_data(MsgType.PUSH_SIGNAL_EXIT, int(child_model), "error")
                
            
            except Exception as e:
                msg_ = 'Error in exec_done_callback: {}'.format(e)
                configObject.masterlog.get_logger(self.tx_log, "error")(msg_)
        
        finally:
            ## Closing the child socket
            try:
                child_model = int(task_name.split("_")[0])
                                
                if child_model in self.child_socket_dict:
                    self.child_socket_dict[child_model].close()
                    del self.child_socket_dict[child_model]
                
                else:
                    msg_ = f"Child model: {child_model} not found in the child_socket_dict"
                    configObject.masterlog.get_logger(self.tx_log, "warning")(msg_)
                
                if child_model in self.all_orders_dict:
                    del self.all_orders_dict[child_model]
                
                else:
                    msg_ = f"Child model: {child_model} not found in the all_orders_dict"
                    configObject.masterlog.get_logger(self.tx_log, "warning")(msg_)
            
            except Exception as e:
                tb_ = traceback.format_exc()
                msg_ = f"Error in closing the child socket: {e} \n {tb_}"
                configObject.masterlog.get_logger(self.tx_log, "error")(msg_)
    
    
    def sync_done_callback(self, task):
        loop = asyncio.get_event_loop()
        loop.create_task(self.exec_done_callback(task))
    
    # @profile
    async def handle_trades_executor(self):
        try:
            
            msg = await self.trades_executor.recv_multipart()
            
            msg_type: MsgType = pickle.loads(msg[0])
            trading_params: TradingParams | TradingParamsMleg = pickle.loads(msg[1])

            assert msg_type == MsgType.SIGNAL, "Invalid message type: %s" % msg_type
            
            ##
            child_trading_model = None
            exec_legs = None
            if isinstance(trading_params, TradingParams):
                child_trading_model = trading_params.child_trading_model
                exec_legs = ExecutionLegs.SINGLE_LEG
            
            elif isinstance(trading_params, TradingParamsMleg):
                child_trading_model = trading_params.child_trading_model1
                exec_legs = ExecutionLegs.MULTI_LEG

            ##
            self.trading_param_dict[child_trading_model] = trading_params

            ##
            ident_ = f"zmq_client_{child_trading_model}_{time.time_ns()}"
            self.child_socket_dict[int(child_trading_model)] = ZMQ_TRADING_CLIENT(identity=ident_, child_model=child_trading_model)
            
            msg_ = "Connected to the child socket"
            configObject.masterlog.get_logger(self.tx_log, "info")(msg_)
            
            ##
            task_name = "{}_{}".format(child_trading_model, dt.datetime.utcnow().strftime("%Y%m%d%H%M%S"))
            key_ = (TaskType.TRADE_EXEC, child_trading_model)
            self.trades_exec_coroutine_dict[key_] = {}
            self.trades_exec_coroutine_dict[key_]['task'] = asyncio.create_task(self.job(child_trading_model, exec_legs))
            self.trades_exec_coroutine_dict[key_]['task'].add_done_callback(self.sync_done_callback)
            self.trades_exec_coroutine_dict[key_]['task'].set_name(task_name)
            self.trades_exec_coroutine_dict[key_]['st_time'] = dt.datetime.utcnow()
            
            ## SEND ACK
            send_signal = PushSignal(MsgType.PUSH_SIGNAL_RECV, int(child_trading_model), "ack")
            redis_data = pickle.dumps((MsgType.PUSH_SIGNAL_RECV, send_signal))
            await self.redis_push_data(redis_data)
            await self.push_data(MsgType.PUSH_SIGNAL_RECV, send_signal)
            
            msg_ = "Created task for model: {}. Task: {}".format(child_trading_model, task_name)
            configObject.masterlog.get_logger(self.tx_log, "info")(msg_)
            
            msg_ = f"Total number of open trades: {len(self.trades_exec_coroutine_dict)} \n. Open Coroutines: {str(self.trades_exec_coroutine_dict.keys())}"
            configObject.masterlog.get_logger(self.tx_log, "info")(msg_)

        except Exception as e:
            msg_ = f"Error in handling new trade: {e} \n {traceback.format_exc()}"
            configObject.masterlog.get_logger(self.tx_log, "error")(msg_)

    #
    def get_open_file_descriptors(self):
        process = psutil.Process(os.getpid())
        return process.num_fds()
    
    async def load_order_object(self, child_model_num):
        conn = await configObject.db_manager.get_conn()
        child_id_data = await conn.fetch(f"SELECT * FROM order_object_backup where child_trading_model = {child_model_num};")
        obj_ : order_object | order_objectMleg = pickle.loads(child_id_data[0]['order_object'])
        configObject.db_manager.put_conn(conn)
        return obj_
    
    ##
    # @profile
    async def job(self, child_model_num, exec_legs: ExecutionLegs):
        ## intialize execution class
        IS_INIT_TRADE_SENT = False

        trading_params_temp : TradingParams | TradingParamsMleg = self.trading_param_dict[child_model_num]
        execution : RunExecutionSA | RunExecutionMleg
        if exec_legs == ExecutionLegs.SINGLE_LEG:
            execution = RunExecutionSA()
            underlying_symbol1 = self.symbol_info[trading_params_temp.symbol].underlying
            underlying_symbol2 = None
        
        elif exec_legs == ExecutionLegs.MULTI_LEG:
            execution = RunExecutionMleg()
            underlying_symbol1 = self.symbol_info[trading_params_temp.symbol1].underlying
            underlying_symbol2 = self.symbol_info[trading_params_temp.symbol2].underlying
        
        if trading_params_temp.load_order_object:
            self.all_orders_dict[child_model_num] = await self.load_order_object(child_model_num)
            self.trading_param_dict[child_model_num] = self.all_orders_dict[child_model_num].trading_params

        ###
        symbol = self.trading_param_dict[child_model_num].symbol if exec_legs == ExecutionLegs.SINGLE_LEG else self.trading_param_dict[child_model_num].symbol1
        underlying_symbol = self.symbol_info[symbol].underlying

        ##
        mkt_open_time = dt.datetime(2000, 1, 1, 0)
        while True:
            try:
                dt_now = dt.datetime.now()
                dt_now_tz = dt_now.astimezone()
                ## We have to reinitialize the symbol as during rollover, it may cause problems.
                symbol = self.trading_param_dict[child_model_num].symbol if exec_legs == ExecutionLegs.SINGLE_LEG else self.trading_param_dict[child_model_num].symbol1

                status = self.dbn_inst_status_shm_reader.get_instrument_status(symbol)
                status_ts = dt.datetime.fromtimestamp(status[1]/1e9)
                status = status[0]

                ## Status `static`
                status2 = is_market_open(underlying_symbol, dt_now_tz)

                msg_ = f"Databento: Status - {status} \t Timestamp - {status_ts} \t Status2: {status2}"
                configObject.masterlog.get_logger(child_model_num, "info")(msg_)

                if not IS_INIT_TRADE_SENT:
                    mkt_open_time = get_last_market_open_time(underlying_symbol, dt_now_tz)
                    if mkt_open_time is None:
                        mkt_open_time = dt.datetime(2000, 1, 1, 0)
                    else:
                        mkt_open_time = mkt_open_time.replace(tzinfo=None)
                    
                    ##
                    mkt_open_time = max(mkt_open_time, status_ts)

                if (not status) or (not status2): # if status == 0 or status2 == 0:
                    msg_ = "Instrument is not active. Sleeping"
                    configObject.masterlog.get_logger(child_model_num, "debug")(msg_)

                    ## Take min of configObject.sleep_slow and time remaining for the minute to complete
                    time_remaining = abs(60 - dt.datetime.now().second)
                    time_sleep = min(configObject.sleep_slow, time_remaining)
                    
                    ##
                    await asyncio.sleep(time_sleep)
                    continue 
                
                ##
                msg_ = "Running job for model. C-1: {}".format(child_model_num)
                configObject.masterlog.get_logger(child_model_num, "info")(msg_)                

                ## Check for open file descriptors
                total_fds = self.get_open_file_descriptors()
                msg_ = f"Total open file descriptors: {str(total_fds)}: {child_model_num}"
                configObject.masterlog.get_logger("file_descriptor", "info")(msg_)
                
                ###
                trading_params : TradingParams | TradingParamsMleg = self.trading_param_dict[child_model_num]
                if child_model_num not in self.all_orders_dict.keys(): # and int(model_num_row['signal'].diff().iloc[-1]) != 0
                    msg_ = f"Creating new order_object for model: {child_model_num}"
                    configObject.masterlog.get_logger(child_model_num, "info")(msg_)
                    self.all_orders_dict[child_model_num] = create_order_object(trading_params, underlying1_symbol=underlying_symbol1, underlying2_symbol=underlying_symbol2)
                    
                    # msg_ = f"New order_object created for model: {child_model_num} \n\n" + self.all_orders_dict[child_model_num].__str__()
                    # configObject.masterlog.get_logger(child_model_num, "info")(msg_)

                ## TO DO.. NOW ONLY CHECK FOR QTY.
                if exec_legs == ExecutionLegs.SINGLE_LEG:
                    new_order_expected_qty = float(trading_params.expected_qty)
                    current_expexted_qty = float(self.all_orders_dict[child_model_num].expected_qty)
                
                elif exec_legs == ExecutionLegs.MULTI_LEG:
                    ## MLEG CHECK
                    new_order_expected_qty = float(trading_params.expected_qty1)
                    current_expexted_qty = float(self.all_orders_dict[child_model_num].expected_qty1)
                
                ## Dont change the sequence of the below if-elif-else block
                """                
                | Signal   | sig_is_pb_sl | object_is_pb_sl | Action   |
                |----------|--------------|-----------------|----------|
                |  0       | 0            | 0               |  1       |
                |  0       | 1            | 0               |  0       |
                |  0       | 1            | 1               |  0       |
                | -1       | 0            | 1/0             |  1       |
                |  1       | 0            | 1/0             |  1       |

                """
                signal_is_pb_sl = int(trading_params.signal_df.is_pb_sl)
                object_is_pb_sl = int(self.all_orders_dict[child_model_num].is_pb_sl)
                new_signal_check = False
                if int(trading_params.signal_df.signal) == 0:
                    if signal_is_pb_sl == 0 and current_expexted_qty != new_order_expected_qty:
                        msg_ = "Case 0: New Signal Check is True"
                        configObject.masterlog.get_logger(child_model_num, "info")(msg_)
                        new_signal_check = True
                    
                    elif trading_params.signal_df.strategy_type == StrategyType.QUOTE_REVERSAL and current_expexted_qty != new_order_expected_qty:
                        msg_ = "Case 0: New Signal Check is True. Quote reversal strategy"
                        configObject.masterlog.get_logger(child_model_num, "info")(msg_)
                        new_signal_check = True
                    
                    else:
                        msg_ = "Case 0: New Signal Check is False \n signal_is_pb_sl: {} object_is_pb_sl: {}".format(signal_is_pb_sl, object_is_pb_sl)
                        configObject.masterlog.get_logger(child_model_num, "info")(msg_)
                else:
                    if current_expexted_qty != new_order_expected_qty:
                        msg_ = "Case 1: New Signal Check is True. Previous Qty: {} New Qty: {}".format(current_expexted_qty, new_order_expected_qty)
                        configObject.masterlog.get_logger(child_model_num, "info")(msg_)
                        new_signal_check = True
                
                # TO DO
                if new_signal_check:
                    self.child_socket_dict[int(child_model_num)].reconnect()
                    ## previous position
                    if exec_legs == ExecutionLegs.SINGLE_LEG:
                        position_dict = await asyncio.create_task(get_position_dictSA(self.all_orders_dict[child_model_num], trading_params, zmq_client=self.child_socket_dict[child_model_num]))
                    
                    elif exec_legs == ExecutionLegs.MULTI_LEG:
                        position_dict = await asyncio.create_task(get_position_dictMleg(self.all_orders_dict[child_model_num], trading_params, zmq_client=self.child_socket_dict[child_model_num]))


                    self.all_orders_dict[child_model_num] = create_order_object(trading_params, underlying1_symbol=underlying_symbol1, underlying2_symbol=underlying_symbol2)
                    self.all_orders_dict[child_model_num].qty_side_dict = copy.deepcopy(position_dict)

                ###
                tradeObjectModel: order_object | order_objectMleg = self.all_orders_dict[child_model_num]

                ## Updating current price of the model
                if exec_legs == ExecutionLegs.SINGLE_LEG:
                    symbol = self.trading_param_dict[child_model_num].symbol
                    self.update_current_price_SA(tradeObjectModel=tradeObjectModel, symbol=symbol)
                    self.update_signal_price_SA(tradeObjectModel=tradeObjectModel, symbol=symbol, child_model_num=child_model_num, dt_now=dt_now, mkt_open_time=mkt_open_time)
                
                elif exec_legs == ExecutionLegs.MULTI_LEG:
                    symbol1, symbol2 = self.trading_param_dict[child_model_num].symbol1, self.trading_param_dict[child_model_num].symbol2
                    self.update_current_price_Mleg(tradeObjectModel=tradeObjectModel, symbol1=symbol1, symbol2=symbol2)
                    self.update_signal_price_Mleg(tradeObjectModel=tradeObjectModel, symbol1=symbol1, symbol2=symbol2, child_model_num=child_model_num, dt_now=dt_now, mkt_open_time=mkt_open_time)

                # # update avg_price if `is_pb_sl` and signal != 0
                if tradeObjectModel.is_pb_sl and int(trading_params.signal_df.signal) != 0:
                    tradeObjectModel.is_pb_sl = 0
                    tradeObjectModel.avg_price = tradeObjectModel.current_price
                    msg_ = "Updating avg_price to current_price. New Signal Received"
                    configObject.masterlog.get_logger(child_model_num, "error")(msg_)
                                
                # New Signal
                if tradeObjectModel.status == TradeObjectStatus.INIT:
                    ## Check for reversal strategy. If current price > take pft, then dont send order.
                    if exec_legs == ExecutionLegs.SINGLE_LEG:
                        is_valid_signal = self.signal_init_checks_SA(tradeObjectModel=tradeObjectModel, signal_row=trading_params.signal_df)
                        
                        if not is_valid_signal:
                            msg_ = "Invalid signal. Not sending order"
                            configObject.masterlog.get_logger(child_model_num, "error")(msg_)
                            return child_model_num, TradeObjectStatus.INIT
                    
                    elif exec_legs == ExecutionLegs.MULTI_LEG:
                        is_valid_signal = self.signal_init_checks_Mleg(tradeObjectModel=tradeObjectModel, signal_row=trading_params.signal_df)
                        
                        if not is_valid_signal:
                            msg_ = "Invalid signal. Not sending order"
                            configObject.masterlog.get_logger(child_model_num, "error")(msg_)
                            return child_model_num, TradeObjectStatus.INIT
                                
                    ###
                    await new_quantity_order(tradeObjectModel, self.child_socket_dict[child_model_num])
                    await asyncio.sleep(configObject.sleep_slow) # Sleeping since in custom orders, it can take a 100-200 millis to get order status. 
                    IS_INIT_TRADE_SENT = True
                
                ##
                if tradeObjectModel.status in [TradeObjectStatus.TP_SL_EXECUTED, TradeObjectStatus.COMPLETED]:
                    return child_model_num, tradeObjectModel.status
                
                elif tradeObjectModel.status in [TradeObjectStatus.OPEN]:
                    first_entry_pre_update_checks = await execution.first_entry_pre_update_checks(tradeObjectModel, zmq_client=self.child_socket_dict[child_model_num], signal_row=trading_params.signal_df)

                    if not first_entry_pre_update_checks:
                        # continue will go to finally block
                        continue
                    
                    ##
                    await execution.update_order_id_dict(tradeObjectModel, zmq_client=self.child_socket_dict[child_model_num], put_sl_tp=True)

                    ##
                    await execution.first_entry_post_update_checks(tradeObjectModel, zmq_client=self.child_socket_dict[child_model_num], signal_row=trading_params.signal_df)
                    
                    # if tradeObjectModel.status != TradeObjectStatus.CLOSED: #'closed':  
                    #     if tradeObjectModel.strategy_type == StrategyType.QUOTE_REVERSAL and exec_legs == ExecutionLegs.SINGLE_LEG:
                    #         await execution.quoting_reversal_checks(tradeObjectModel, zmq_client=self.child_socket_dict[child_model_num], signal_row=trading_params.signal_df)

                        # await execution.check_init_mkt_order(tradeObjectModel, zmq_client=self.child_socket_dict[child_model_num])
                
                elif tradeObjectModel.status == TradeObjectStatus.CLOSED and not tradeObjectModel.go_flat:
                    check_status = await execution.post_first_entry_completed_checks(tradeObjectModel, zmq_client=self.child_socket_dict[child_model_num], signal_row=trading_params.signal_df)
                    if not check_status:
                        continue

                    msg_ = "Checking Profit Take and Stop Loss Orders... \n Updating Profit Take and Stop Loss Dict"
                    configObject.masterlog.get_logger(child_model_num, "info")(msg_)
                    await execution.update_profit_take_stop_loss_dict(tradeObjectModel, zmq_client=self.child_socket_dict[child_model_num])
                    
                    if (tradeObjectModel.strategy_type in [StrategyType.REVERSAL, StrategyType.QUOTE_REVERSAL]) and (not tradeObjectModel.second_trade_executed) and (tradeObjectModel.status != TradeObjectStatus.TP_SL_EXECUTED):
                        second_entry_sl = self.trading_param_dict[child_model_num].signal_df['second_entry_sl'] if tradeObjectModel.strategy_type == StrategyType.REVERSAL else tradeObjectModel.second_entry_sl
                        second_entry_order_tag = self.trading_param_dict[child_model_num].signal_df["se_order_tag"] if exec_legs == ExecutionLegs.MULTI_LEG else None
                        await execution.check_second_entry(tradeObjectModel, zmq_client=self.child_socket_dict[child_model_num], second_entry_sl=second_entry_sl, second_entry_signal=trading_params.signal_df["second_entry_signal"], second_entry_order_tag=second_entry_order_tag)

                    if (tradeObjectModel.status != TradeObjectStatus.TP_SL_EXECUTED):
                        msg_ = "Check pft take orders"
                        configObject.masterlog.get_logger(child_model_num, "info")(msg_)
                        await execution.check_pft_take_orders(tradeObjectModel, zmq_client=self.child_socket_dict[child_model_num])
                    
                    if (tradeObjectModel.status != TradeObjectStatus.TP_SL_EXECUTED):
                        msg_ = "Check stop loss orders"
                        configObject.masterlog.get_logger(child_model_num, "info")(msg_)
                        await execution.check_stop_loss_orders(tradeObjectModel, zmq_client=self.child_socket_dict[child_model_num])
                    
                    ## UPDATE STOP LOSS ORDER IF REQUIRED
                    ## Check Order update second entry
                    if tradeObjectModel.strategy_type in [StrategyType.REVERSAL, StrategyType.QUOTE_REVERSAL]:
                        _second_entry_limit_price = None
                        if (not tradeObjectModel.second_trade_executed):
                            _second_entry_limit_price = tradeObjectModel.second_entry_limit_price

                        ##
                        second_entry_perc_away = self.trading_param_dict[child_model_num].signal_df['second_entry_perc_away']
                        side_ = tradeObjectModel.side if exec_legs == ExecutionLegs.SINGLE_LEG else tradeObjectModel.side1
                        tick_size = tradeObjectModel.tick_size if exec_legs == ExecutionLegs.SINGLE_LEG else 10 ** (-configObject.ratio_round_decimal)
                        if not check_nan(second_entry_perc_away):
                            if side_ == SideEnum.BUY:
                                expected_second_entry_limit_price = tradeObjectModel.signal_price * (1 - second_entry_perc_away)
                            
                            elif side_ == SideEnum.SELL:
                                expected_second_entry_limit_price = tradeObjectModel.signal_price * (1 + second_entry_perc_away)
                            
                            if (_second_entry_limit_price is not None) and abs(_second_entry_limit_price - expected_second_entry_limit_price) > tick_size:
                                msg_ = f"Updating second entry order from {_second_entry_limit_price} to {expected_second_entry_limit_price}"
                                configObject.masterlog.get_logger(child_model_num, "info")(msg_)
                                
                                await execution.update_second_entry_order(tradeObjectModel, zmq_client=self.child_socket_dict[child_model_num], second_entry_new_price=expected_second_entry_limit_price)

                    
                    signal_gen_sl = self.trading_param_dict[child_model_num].signal_df['stop_loss']
                    update_sl = 0
                    if (check_nan(signal_gen_sl)):
                        pass

                    elif (tradeObjectModel.strategy_type in [StrategyType.REVERSAL, StrategyType.QUOTE_REVERSAL]) and (not tradeObjectModel.second_trade_executed):
                        if tradeObjectModel.stop_loss_params.stop_loss != signal_gen_sl:
                            update_sl = 1

                    elif (tradeObjectModel.strategy_type == StrategyType.BREAKOUT) and (not tradeObjectModel.is_pb_sl):
                        if tradeObjectModel.stop_loss_params.stop_loss != signal_gen_sl:
                            update_sl = 1
                    
                    if update_sl:
                        old_sl = tradeObjectModel.stop_loss_params.stop_loss
                        msg_ = f"Updating stop loss order from {old_sl} to {signal_gen_sl}"
                        configObject.masterlog.get_logger(child_model_num, "info")(msg_)

                        tradeObjectModel.stop_loss_params.stop_loss = signal_gen_sl
                        await execution.update_stop_loss_order(tradeObjectModel, zmq_client=self.child_socket_dict[child_model_num])
                    
                    ## UPDATE PROFIT TAKE ORDER IF REQUIRED
                    signal_gen_pft_take = self.trading_param_dict[child_model_num].signal_df['pft_take']
                    update_tp = 0
                    if (check_nan(signal_gen_pft_take)):
                        pass

                    elif tradeObjectModel.strategy_type in [StrategyType.REVERSAL, StrategyType.QUOTE_REVERSAL]:
                        sent_tp_price = tradeObjectModel.profit_take_order_object.price
                        tick_size = tradeObjectModel.tick_size if exec_legs == ExecutionLegs.SINGLE_LEG else 10 ** (-configObject.ratio_round_decimal)
                        if abs(sent_tp_price - signal_gen_pft_take) > tick_size:
                            update_tp = 1
                    
                    elif tradeObjectModel.strategy_type == StrategyType.BREAKOUT:
                        if  (not tradeObjectModel.is_pb_sl):
                            if tradeObjectModel.pft_take_params.pft_take != signal_gen_pft_take:
                                update_tp = 1
                    
                    ##
                    if update_tp:
                        old_pft = tradeObjectModel.pft_take_params.pft_take
                        msg_ = f"Updating profit take order from {old_pft} to {signal_gen_pft_take}"
                        configObject.masterlog.get_logger(child_model_num, "info")(msg_)

                        ##
                        tradeObjectModel.pft_take_params.pft_take = signal_gen_pft_take
                        await execution.update_pft_take_order(tradeObjectModel, zmq_client=self.child_socket_dict[child_model_num])
                    

                    ## Rollover Contract
                    if exec_legs == ExecutionLegs.SINGLE_LEG:
                        if tradeObjectModel.symbol in self.rollover_dict:
                            await self.rollover_contract_SA(tradeObjectModel, child_model_num, execution)
                        
                    elif exec_legs == ExecutionLegs.MULTI_LEG:
                        if tradeObjectModel.symbol1 in self.rollover_dict and tradeObjectModel.symbol2 in self.rollover_dict:
                            await self.rollover_contract_Mleg(tradeObjectModel, child_model_num, execution)

                    ##
                    msg_ = "ROLLOVER DICT: {}".format(self.rollover_dict)
                    configObject.masterlog.get_logger(child_model_num, "info")(msg_)

                
                elif tradeObjectModel.status in [TradeObjectStatus.CANCELLED, TradeObjectStatus.ERROR]:  # ["cancelled", "error"]
                    msg_ = "STATUS: {} RECEIVED IN `DEF JOB`".format(tradeObjectModel.status)
                    configObject.masterlog.get_logger(child_model_num, "warning")(msg_)
                    
                    ##
                    await execution.update_order_id_dict(tradeObjectModel, zmq_client=self.child_socket_dict[child_model_num], put_sl_tp=True)

                    ##
                    ord_id = tradeObjectModel.order_id
                    raise InvalidOrderStateException(msg_, str(ord_id))

                else:
                    msg_ = "INVALID STATUS: {} RECEIVED IN `DEF JOB`".format(tradeObjectModel.status)
                    configObject.masterlog.get_logger(child_model_num, "warning")(msg_)

                    ##
                    ord_id = tradeObjectModel.order_id
                    raise InvalidOrderStateException(msg_, str(ord_id))


            except SocketNotConnectedException as e:
                msg_ = "SocketNotConnectedException: {}".format(e)
                configObject.masterlog.get_logger(child_model_num, "error")(msg_)
                await asyncio.sleep(configObject.sleep_slow)
            
            except MaxRetryException as e:
                msg_ = "MaxRetryException: {}".format(e)
                configObject.masterlog.get_logger(child_model_num, "error")(msg_)
                
                key_ = (TaskType.TRADE_EXEC, child_model_num)
                self.trades_exec_coroutine_dict[key_]['task'].cancel()


            except InvalidOrderStateException as e:
                msg_ = f"{child_model_num} InvalidOrderStateException"
                configObject.masterlog.get_logger(child_model_num, "error")(msg_)

                self.check_exception_timer(tradeObjectModel, child_model_num)
                if tradeObjectModel.error_state_timer is None:
                    tradeObjectModel.error_state_timer = time.time()
                
                if (time.time() - tradeObjectModel.error_state_timer) > configObject.error_state_timeout:
                    msg_ = f"{child_model_num} InvalidOrderStateException Max Timer Hit"
                    configObject.masterlog.get_logger(child_model_num, "error")(msg_)
                    try:
                        msg_ = tradeObjectModel._get_executed_info_str()
                        configObject.masterlog.get_logger(child_model_num, "error")(msg_)
                    except Exception as e:
                        pass

                    finally:
                        key_ = (TaskType.TRADE_EXEC, child_model_num)
                        self.trades_exec_coroutine_dict[key_]['task'].cancel()

            
            except Exception as e:
                tb = traceback.format_exc()
                msg_ = 'TRACEBACK: \n' + str(tb)
                configObject.masterlog.get_logger(child_model_num, "error")(msg_)
            
            else:
                try:
                    ## "else" block only runs when there is no exception is triggered in the "try" block 
                    ## Setting error_state_timer to None
                    tradeObjectModel.error_state_timer = None

                    # Take backup of the `order_object`
                    msg_ = "Taking backup of order_object_backup"
                    configObject.masterlog.get_logger(child_model_num, "debug")(msg_)
                    
                    ## dump strategy_state_db
                    if tradeObjectModel.status is None:
                        msg_ = "Status is None"
                        configObject.masterlog.get_logger(child_model_num, "warning")(msg_)
                        return child_model_num, None        
                    
                    ##
                    curr_status = tradeObjectModel.status
                    is_exit = check_exit(child_model_num, status=curr_status)
                    if is_exit:
                        msg_ = "Exiting the loop"
                        configObject.masterlog.get_logger(child_model_num, "info")(msg_)
                        return child_model_num, curr_status

                    ## adding logging
                    msg_ = "Current Status: {}...".format(tradeObjectModel.status)
                    configObject.masterlog.get_logger(child_model_num, "debug")(msg_)

                    ## UPDATING THE `is_pb_sl` in the `order_object`
                    self.update_is_pb_sl(tradeObjectModel, trading_params.signal_df['is_pb_sl'])
                    
                    ## Dumping the order_object
                    if exec_legs == ExecutionLegs.SINGLE_LEG:
                        curr_pos1 = get_current_positionSA(tradeObjectModel=tradeObjectModel)
                        curr_pos1 = curr_pos1*-1 if tradeObjectModel.side == SideEnum.SELL else curr_pos1
                        curr_pos2 = 0.0

                    elif exec_legs == ExecutionLegs.MULTI_LEG:
                        curr_pos1, curr_pos2 = get_current_positionMleg(tradeObjectModel=tradeObjectModel)

                    ##
                    pkl_tradeObjectModel = pickle.dumps(tradeObjectModel)
                    exec_state = get_str_exec_state(tradeObjectModel.status) # str(tradeObjectModel.status).split(".")[1]
                    strat_obj = DumpStrategyObject(child_trading_model=child_model_num, load_obj_db=True, execution_state=exec_state, strategy_object=pkl_tradeObjectModel, qty=curr_pos1)
                    
                    ## Not being used currently. 
                    # await dump_strategy_object(config_object=configObject, strat_obj=strat_obj)
                
                except Exception as e:
                    tb = traceback.format_exc()
                    msg_ = 'TRACEBACK: \n' + str(tb)
                    configObject.masterlog.get_logger(child_model_num, "error")(msg_)
                    await asyncio.sleep(configObject.sleep_slow)
            
            finally:
                await self.child_socket_dict[child_model_num].run_monitor()
                
                await asyncio.sleep(min(configObject.sleep_slow, self._seconds_until_next_offsets((4, 6, 8))))

    def _seconds_until_next_offsets(self, offsets=(3, 5)) -> float:
        """
        Objective:
            - Signal generation takes around 1.5-2.5 seconds + 1 second additional delay for data. 
            - Assuming the signal generation complestes at 3.5 second, we will get the signal around 4th second.
            - So to optimize on order grouping if exit signal is received, we will have to wake up at 4th second.

            - For 8th second, the logic is that we might have to wait additional time for bar to complete in `binance data`, so keeping a buffer here.
        """
        now_second = dt.datetime.now().second
        for offset in offsets:
            if now_second < offset:
                return offset - now_second
        
        min_offset = min(offsets)
        return (60 - now_second) + min_offset
                
    def update_is_pb_sl(self, tradeObjectModel: order_object, is_pb_sl: int):

        if tradeObjectModel.is_pb_sl != 1 and is_pb_sl == 1:
            tradeObjectModel.is_pb_sl = 1

            msg_ = "Setting is_pb_sl to 1"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        if (is_pb_sl is None) or (is_pb_sl == 0) or (is_pb_sl == 1):
            pass

        else:
            raise ValueError("Invalid value for is_pb_sl: {}".format(is_pb_sl))

    def check_exception_timer(self, tradeObjectModel: order_object, child_model_num: int):
        """
        Check if the error state timer has been set and if it has exceeded the timeout.
        """
        if tradeObjectModel.error_state_timer is None:
            tradeObjectModel.error_state_timer = time.time()
        
        if (time.time() - tradeObjectModel.error_state_timer) > configObject.error_state_timeout:
            msg_ = f"{child_model_num} InvalidOrderStateException Max Timer Hit"
            configObject.masterlog.get_logger(child_model_num, "error")(msg_)
            try:
                msg_ = tradeObjectModel._get_executed_info_str()
                configObject.masterlog.get_logger(child_model_num, "error")(msg_)
            except Exception as e:
                pass

            finally:
                key_ = (TaskType.TRADE_EXEC, child_model_num)
                self.trades_exec_coroutine_dict[key_]['task'].cancel()
    

    def signal_init_checks_SA(self, tradeObjectModel: order_object, signal_row: pd.Series):
        """
        Returns True if the signal is valid and can be used to place an order.
        """
    
        if tradeObjectModel.strategy_type in [StrategyType.REVERSAL, StrategyType.QUOTE_REVERSAL]:
            signal_gen_pft_take = signal_row['pft_take']
            current_price = tradeObjectModel.current_price

            ## In case, pft_take exit_signal is handled from signal_gen rather than exeucution_system. 
            if check_nan(signal_gen_pft_take):
                msg_ = f"Signal gen pft take is nan. {signal_gen_pft_take}"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                return 1

            if signal_row["signal"] == 1:
                if current_price > signal_gen_pft_take:
                    return False
            
            elif signal_row["signal"] == -1:
                if current_price < signal_gen_pft_take:
                    return False
            
            elif signal_row["signal"] == 0:
                return True

        ##htp
        return True
    
    def signal_init_checks_Mleg(self, tradeObjectModel: order_objectMleg, signal_row: pd.Series):
        """
        Returns True if the signal is valid and can be used to place an order.
        """
        if tradeObjectModel.strategy_type in [StrategyType.QUOTE_REVERSAL, StrategyType.REVERSAL]:
            signal_gen_pft_take = signal_row['pft_take']
            current_price = tradeObjectModel.current_price

            ## In case, pft_take exit_signal is handled from signal_gen rather than exeucution_system. 
            if check_nan(signal_gen_pft_take):
                msg_ = f"Signal gen pft take is nan. {signal_gen_pft_take}"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                return True

            if signal_row["signal"] == 1:
                if current_price > signal_gen_pft_take:
                    msg_ = f"Current price {current_price} is greater than signal gen pft take {signal_gen_pft_take}"
                    configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                    return False
            
            elif signal_row["signal"] == -1:
                if current_price < signal_gen_pft_take:
                    msg_ = f"Current price {current_price} is less than signal gen pft take {signal_gen_pft_take}"
                    configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
                    return False
            
            elif signal_row["signal"] == 0:
                return True
        
        ##
        return True
    
    def update_signal_price_SA(self, tradeObjectModel: order_object, symbol: str, child_model_num, dt_now: dt.datetime, mkt_open_time: dt.datetime):
        """
        Update the signal price based on the current market conditions.
        """
        if tradeObjectModel.strategy_type == StrategyType.QUOTE_REVERSAL:
            return
        
        ####
        time_diff = abs((dt_now - mkt_open_time).total_seconds())
        if time_diff < DELTA_SIGNAL_PRICE_BA:
            bid = self.get_price_symbol(symbol, "bid")
            ask = self.get_price_symbol(symbol, "ask")
            signal_price = (bid + ask) / 2

            ##
            msg_ = f"Updting signal price. BA/2. Mkt open time: {mkt_open_time} dt_now: {dt_now} time_diff: {time_diff} signal_price: {signal_price}"
            configObject.masterlog.get_logger(child_model_num, "info")(msg_)
        
        else:
            signal_price = self.trading_param_dict[child_model_num].signal_df['price']

        ###
        if signal_price:
            self.all_orders_dict[child_model_num].signal_price = signal_price


    def update_signal_price_Mleg(self, tradeObjectModel: order_objectMleg, symbol1: str, symbol2: str, child_model_num, dt_now: dt.datetime, mkt_open_time: dt.datetime):
        
        if tradeObjectModel.strategy_type == StrategyType.QUOTE_REVERSAL:
            return
        
        time_diff = abs((dt_now - mkt_open_time).total_seconds())
        price_l1, price_l2 = None, None
        if time_diff < DELTA_SIGNAL_PRICE_BA:
            bid1 = self.get_price_symbol(symbol1, "bid")
            ask1 = self.get_price_symbol(symbol1, "ask")
            signal_price1 = (bid1 + ask1) / 2

            bid2 = self.get_price_symbol(symbol2, "bid")
            ask2 = self.get_price_symbol(symbol2, "ask")
            signal_price2 = (bid2 + ask2) / 2

            price = signal_price1/signal_price2

            ####
            msg_ = f"Updting signal price. BA/2. Mkt open time: {mkt_open_time} dt_now: {dt_now} time_diff: {time_diff} signal_price1: {signal_price1} signal_price2: {signal_price2} price: {price}"
            configObject.masterlog.get_logger(child_model_num, "info")(msg_)

        else:
            price = self.trading_param_dict[child_model_num].signal_df['price']
            price_l1 = self.trading_param_dict[child_model_num].signal_df['price_l1']
            price_l2 = self.trading_param_dict[child_model_num].signal_df['price_l2']
        
        if price:
            self.all_orders_dict[child_model_num].signal_price = price
        
        if price_l1 and price_l2:
            self.all_orders_dict[child_model_num].signal_price1 = price_l1
            self.all_orders_dict[child_model_num].signal_price2 = price_l2
            

    def update_current_price_SA(self, symbol: str, tradeObjectModel: order_object):
        price_ = self.get_price_symbol(symbol, "ltp")
        if price_ > 0:
            tradeObjectModel.current_price = price_

    def update_current_price_Mleg(self, symbol1: str, symbol2: str, tradeObjectModel: order_objectMleg):
        price1 = self.get_price_symbol(symbol1, "ltp")
        price2 = self.get_price_symbol(symbol2, "ltp")

        if price1 and price2:
            ratio = price1 / price2
            tradeObjectModel.current_price = ratio

    def get_price_symbol(self, symbol: str, type_: str):
        assert type_ in ["bid", "ask", "ltp"], "Invalid type_ for get_price_symbol: {}".format(type_)

        ####
        choice_ls = []
        bid, ask, ltp = self.get_bid_ask_ltp(symbol)
        if type_ == "bid":
            if bid > 0:
                return bid
            else:
                ## Recalling bid ask snapshot to get latest data. Retrying
                bid, ask, ltp = self.get_bid_ask_ltp(symbol)
                if bid > 0:
                    return bid
                else:
                    if ask > 0:
                        choice_ls.append(ask)
                    if ltp > 0:
                        choice_ls.append(ltp)
            
        elif type_ == "ask":
            if ask > 0:
                return ask
            else:
                ## Recalling bid ask snapshot to get latest data. Retrying
                bid, ask, ltp = self.get_bid_ask_ltp(symbol)
                if ask > 0:
                    return ask
                else:
                    if bid > 0:
                        choice_ls.append(bid)
                    if ltp > 0:
                        choice_ls.append(ltp)
        
        elif type_ == "ltp":
            if ltp > 0:
                return ltp
            else:
                ## Recalling bid ask snapshot to get latest data. Retrying
                bid, ask, ltp = self.get_bid_ask_ltp(symbol)
                if ltp > 0:
                    return ltp
                else:
                    if bid > 0:
                        choice_ls.append(bid)
                    if ask > 0:
                        choice_ls.append(ask)

        return random.choice(choice_ls)


    def get_bid_ask_ltp(self, symbol: str):
        ba_snapshot = self.dbn_ba_shm_reader.get_bid_ask_snapshot(symbol)
        bid = ba_snapshot.bids[0][0] * (10**configObject.shm_l2_trade_price_exponent)
        ask = ba_snapshot.asks[0][0] * (10**configObject.shm_l2_trade_price_exponent)
        ltp = ba_snapshot.ltp_price * (10**configObject.shm_l2_trade_price_exponent)

        ##
        return bid, ask, ltp


    async def rollover_contract_Mleg(self, tradeObjectModel: order_objectMleg, child_model_num: int, execution: RunExecutionMleg):
        
        ##
        roll_symbol1 = self.rollover_dict[tradeObjectModel.symbol1]
        roll_symbol2 = self.rollover_dict[tradeObjectModel.symbol2]

        msg_ = f"Rollover contract from {tradeObjectModel.symbol1} to {roll_symbol1} and {tradeObjectModel.symbol2} to {roll_symbol2}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        ##
        trading_params : TradingParamsMleg = self.trading_param_dict[child_model_num]
        trading_params.symbol1 = roll_symbol1
        trading_params.symbol2 = roll_symbol2
        tradeObjectModel.symbol1 = roll_symbol1
        tradeObjectModel.symbol2 = roll_symbol2
        trading_params.contract_info1 = self.symbol_info[roll_symbol1]
        trading_params.contract_info2 = self.symbol_info[roll_symbol2]


    async def rollover_contract_SA(self, tradeObjectModel: order_object, child_model_num: int, execution: RunExecutionSA):
        """
        We can't use TWAP orders as it can lead to rate limit error. 
        So we will have to use Time Duration Order
        """

        trading_params : TradingParams = self.trading_param_dict[child_model_num]
        ## Base Random checks. Not possible in practical scenario, but just to be safe
        if trading_params.expected_qty == 0 or abs(trading_params.expected_qty) < abs(tradeObjectModel.min_order_size):
            msg_ = f"No Rollover: Expected qty is 0 or less than min_order_size: {trading_params.expected_qty}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "error")(msg_)
            return 
        
        ##
        curr_status = tradeObjectModel.status
        msg_ = f"Rollover contract for model: {child_model_num}. Current Status: {curr_status}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        ##
        is_exit = check_exit(child_model_num, status=curr_status)
        if is_exit:
            return
        
        ## Price at which the initial position was built
        old_avg_price = execution.get_avg_price(tradeObjectModel)

        msg_ = f"Old Avg Price: {old_avg_price}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        ###
        current_symbol = tradeObjectModel.symbol
        roll_symbol = self.rollover_dict[current_symbol]

        ##
        current_price = None # Get this from SHM
        roll_price = None # Get this from SHM

        ##
        msg_ = f"Rollover contract from {current_symbol} to {roll_symbol}. Current Price: {current_price}. Roll Price: {roll_price}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        send_second_trade = False
        if tradeObjectModel.strategy_type == StrategyType.REVERSAL and (not tradeObjectModel.second_trade_executed):
            send_second_trade = True
            msg_ = f"Send second trade: {send_second_trade}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)

        ## SQUARING OFF THE CURRENT POSITION/ CANCELLIGN ANY OPEN ORDERS
        """
        Checks: (Before calling `get_position_dict`)
            1. Check if its a reversal strategy
                - If yes, then check if the second entry is executed
                    - If no, then you would also have to place an order for second entry as well
                    - If yes, then .............. (not clear on this)
        """

        ##
        trading_params : TradingParams = self.trading_param_dict[child_model_num]
        base_expected_qty = trading_params.expected_qty
        trading_params.expected_qty = 0

        position_dict = await asyncio.create_task(get_position_dictSA(self.all_orders_dict[child_model_num], trading_params, zmq_client=self.child_socket_dict[child_model_num]))

        self.all_orders_dict[child_model_num] = create_order_object(trading_params)
        self.all_orders_dict[child_model_num].qty_side_dict = copy.deepcopy(position_dict)
        ## Setting current price
        self.all_orders_dict[child_model_num].current_price = current_price

        """
        Place sequentially the order for square off and the new order. Add retry logic for both. 
        """
        ## Placing the order for square off
        time_duration_plc_order_leg1 = get_time_duration_order_kwargs(tradeObjectModel=tradeObjectModel, order_params=None, 
                                                                   side=1, interval_sec=1, 
                                                                   duration=1, limit_price_type=1,
                                                                   limit_ticks_away=1)

        ####
        trading_params.expected_qty = base_expected_qty
        trading_params.symbol = roll_symbol
        trading_params.contract_info = self.symbol_info[roll_symbol]
        self.all_orders_dict[child_model_num].current_price = roll_price

        time_duration_plc_order_leg2 = get_time_duration_order_kwargs(tradeObjectModel=tradeObjectModel, order_params=None, 
                                                                   side=1, interval_sec=1, 
                                                                   duration=1, limit_price_type=1,
                                                                   limit_ticks_away=1)

        ## Send order request
        msg_ = f"Placing order for current month: {time_duration_plc_order_leg1}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        order_id_curr_month = await self.child_socket_dict[child_model_num].send_request(time_duration_plc_order_leg1)

        msg_ = f"Placing order for next month: {time_duration_plc_order_leg2}"
        configObject.masterlog.get_logger(tradeObjectModel.trading_model, "info")(msg_)
        order_id_roll_month = await self.child_socket_dict[child_model_num].send_request(time_duration_plc_order_leg2)
        
        # Checking if the order is executed
        init_time = time.time()
        while 1:
            order_status_curr_month = await execution.update_order_id_dict(self.all_orders_dict[child_model_num], zmq_client=self.child_socket_dict[child_model_num], order_id=order_id_curr_month, put_sl_tp=False)
            order_status_roll_month = await execution.update_order_id_dict(self.all_orders_dict[child_model_num], zmq_client=self.child_socket_dict[child_model_num], order_id=order_id_roll_month, put_sl_tp=False)

            if (order_status_curr_month.status == TradeObjectStatus.CLOSED) and (order_status_roll_month.status == TradeObjectStatus.CLOSED):
                break

            await asyncio.sleep(configObject.sleep_slow)
            if (time.time() - init_time) > configObject.sleep_slow*5:
                msg_ = "Rollover: Still waiting for SQ Off order to be executed"
                configObject.masterlog.get_logger(tradeObjectModel.trading_model, "error")(msg_)
                init_time = time.time()

        ## Placing the order for square off        
        msg_ = f"Rollover Order Completed. Order ID: {order_id_curr_month}"
        configObject.masterlog.get_logger(self.all_orders_dict[child_model_num].trading_model, "info")(msg_)

        ###
        rollover_premium = (roll_price - current_price)/current_price
        self.all_orders_dict[child_model_num].avg_price = old_avg_price * (1 + rollover_premium)
        self.all_orders_dict[child_model_num].signal_price = self.all_orders_dict[child_model_num].signal_price * (1 + rollover_premium)

        msg_ = f"Rolled Over Total Qty {order_status_roll_month.total_qty_executed}"
        configObject.masterlog.get_logger(self.all_orders_dict[child_model_num].trading_model, "info")(msg_)

        msg_ = "sending pft_take_stop_loss_order"
        configObject.masterlog.get_logger(self.all_orders_dict[child_model_num].trading_model, "info")(msg_)
        
        await RunExecutionSA.profitTake_stopLoss_order(self.all_orders_dict[child_model_num], self.child_socket_dict[child_model_num])