
import zmq
import zmq.asyncio
import asyncio
from typing import Dict
import traceback
import datetime as dt
import argparse
import pandas as pd
import time
import multiprocessing
import os

from config.config_read import configObject
from utils.async_utils import get_childID_info, get_trade_params, get_all_exec_params, get_symbol_info, get_childID_weights, get_submodel_parameters
from utils.sync_utils import get_init_exec_params
from shared_codes.utils.dataclass_utils import TaskType, TradingParams, SendOrderInfo, MsgType
from base_checks import BASE_CHECKS
from socket_manager.main_process.publisher import Publisher
from socket_manager.main_process.pull_socket import PullSink
from socket_manager.main_process.data_receiver import DataReceiver
from socket_manager.main_process.trades_receiver import TradesReceiver
from socket_manager.main_process.instruction_receiver import InstructionReceiver
from socket_manager.base import SocketType, SocketPurpose, SocketStatus, SocketInfo
from socket_manager.main_process.main_socket_timers import MainTradingTimers
from shared_codes.utils.trading_timers_async import OnceTimerAsync
from worker_socket import workerSocket

filename = os.path.basename(__file__)
filename = filename.replace(".py", "").lower()

# class execution_socket(Publisher, PullSink, DataReceiver, TradesReceiver, MainTradingTimers, InstructionReceiver):
# In `MainTradingTimers`, uncomment the line `timer_request_data = PeriodicTimerAsync(sec_timedelta=5, callback=self.request_data, start_time=start_time)`
class execution_socket(Publisher, PullSink, TradesReceiver, MainTradingTimers, InstructionReceiver):
    def __init__(self, mode:str, reload_trades:int, socket_config_key: int):
        super().__init__(socket_config_key)

        ##
        self.main_socket_logger = f"main_socket_{socket_config_key}"
        self.setup_poller()
        self.sent_trades_dict : Dict[int: TradingParams] = {} 
        self.reload_trades : int = reload_trades

        if mode == "live":
            msg_ = "Starting the execution socket in live mode"
            configObject.masterlog.get_logger(self.main_socket_logger, "info")(msg_)
            self.run_multiprocessing()
    
    def setup_poller(self):
        self.poller = zmq.asyncio.Poller()
        for socket in self.all_polling_sockets:
            socket_name = self.socket_name_dict[socket.underlying]
            msg_ = f"Registering {socket_name}"
            configObject.masterlog.get_logger(self.main_socket_logger, "info")(msg_)
            
            self.poller.register(socket, zmq.POLLIN)    
        
    async def get_db_data(self):
        msg_ = "Getting the database data"
        configObject.masterlog.get_logger(self.main_socket_logger, "info")(msg_)

        self.child_id_info = await get_childID_info(configObject.db_manager)
        
        all_child_ids = [x for x in self.child_id_info.keys()]

        self.trading_params_df, self.trading_params_dict = await get_trade_params(configObject.db_manager, all_child_ids)
        self.execution_params = await get_all_exec_params(configObject.db_manager)
        self.symbol_info = await get_symbol_info(configObject.db_manager)
        
        self.child_id_weights = await get_childID_weights(configObject.db_manager, all_child_ids)

        self.submodel_parameters = await get_submodel_parameters(configObject.db_manager)
        self.init_exec_params, self.init_exec_keys = get_init_exec_params(configObject.client_id_info["name"], configObject.asset_class)
    
    async def recv_msg(self):
        
        try:
            socks = dict(await self.poller.poll(1*1000)) # this is increasing 6 milliseconds for timer iterations
        
        except asyncio.CancelledError:
            msg_ = "Poller cancelled."
            configObject.masterlog.get_logger("shutdown", "info")(msg_)
            return None
        
        ##
        try:
            for socket, status in socks.items():
                if status == zmq.POLLIN:
                    socket_profile = self.socket_profile_dict[socket.underlying]
                    callback = self.callback_dict[socket]

                    if socket_profile == SocketType.MONITOR:
                        await callback(socket, configObject)

                    else:
                        socket_name = self.socket_name_dict[socket.underlying]

                        msg_ = f"Received a message from {socket_name}"
                        configObject.masterlog.get_logger(socket_name, "info")(msg_)    

                        # await callback()
                        key_ = (TaskType.SOCKET_RECV, time.time_ns())
                        self.coroutine_dict[key_] = {"function_name": callback.__name__}
                        self.coroutine_dict[key_]['task'] = asyncio.create_task(callback())
                        self.coroutine_dict[key_]['st_time'] = dt.datetime.utcnow()

        
        except Exception as e:
            msg_ = f"Error in recv_msg: {e}: {traceback.format_exc()}"
            configObject.masterlog.get_logger(self.main_socket_logger, "critical")(msg_)
    
    
    async def send_reload_trades(self):
        child_id_query = f"SELECT * FROM child_id_info where load_obj_db = true and client_id = {configObject.client_id}"
        conn = await configObject.db_manager.get_conn()
        child_id_result = await conn.fetch(child_id_query)
        reload_child_ids = [x['child_trading_model'] for x in child_id_result]
        
        for child_id in reload_child_ids:
            msg_ = f"Reloading trades for child_id: {child_id}"
            configObject.masterlog.get_logger(self.main_socket_logger, "info")(msg_)
            
            symbol = self.trading_params_df[self.trading_params_df['child_trading_model'] == child_id]['security_symbol'].values[0]
            trading_params_obj = TradingParams(symbol=symbol, expected_qty=0, child_trading_model=child_id, signal_df=None, init_exec_params=None, pft_exec_params=None, sl_exec_params=None, contract_info=None, sent_time=dt.datetime.utcnow(), load_order_object=True)
            send_order_info = SendOrderInfo(child_trading_model=child_id, symbol=symbol, expected_qty=0, sent_time=dt.datetime.utcnow(), trading_params=trading_params_obj)
            self.sent_trades_dict[child_id] = send_order_info
            
            await self.forward_trades(MsgType.SIGNAL, trading_params_obj, source="reload_trades")
        
        ##
        self.reload_trades = False
        await configObject.db_manager.put_conn(conn)
        
    
    async def run(self):
        ## Initialize the data
        await self.get_db_data()
        
        #
        if self.reload_trades:
            await self.send_reload_trades()

        try:            
            print("Starting Main Socket")
            while self.KEEP_RUNNING:
                await self.recv_msg()
                await self.check_timers()
                ## read the execution queue
        
        except Exception as e:
            msg_ = f"Error in run: {e}: {traceback.format_exc()}"
            configObject.masterlog.get_logger(self.main_socket_logger, "critical")(msg_)

    def run_multiprocessing(self):
        return 
        # multiprocessing.set_start_method('spawn', force=True)

        # # Use the context to create the queue
        # self.mp_ctx = multiprocessing.get_context('spawn')
        # self.worker_queue = self.mp_ctx.Queue()

        # for i in range(configObject.num_workers):
        #     msg_ = f"Starting worker {i}"
        #     configObject.masterlog.get_logger(self.main_socket_logger, "info")(msg_)
            
        #     process = multiprocessing.Process(target=workerSocket, args=(self.worker_queue, i, self.socket_config_key))
        #     process.start()
        #     self.process_list.append(process)

        # ## SLEEP for 30 seconds to allow the workers to start and connect to the main process
        # msg_ = "Sleeping for 60 seconds to allow the workers to start and connect to the main process"
        # configObject.masterlog.get_logger(self.main_socket_logger, "info")(msg_)
        # time.sleep(60)
    

if __name__ == "__main__":
    
    # python main_socket.py --reload_trades 0 --mode debug
    # python main_socket.py --reload_trades 0 --mode live
    parser = argparse.ArgumentParser()
    parser.add_argument("--reload_trades", type=int, required=True, choices=[0, 1], help="Reload trades that are in the database")
    # parser.add_argument("--take_existing_trades", type=int, required=True, choices=[0, 1], help="Take existing trades")
    parser.add_argument("--mode", type=str, required=True, choices=["live", "debug"], help="in debug mode, `run_multiprocessing` is not called")
    parser.add_argument("--socket_config_key", type=str, required=True, help="IPC config key")

    args = parser.parse_args()

    ##
    BASE_CHECKS(filename, socket_config_key=args.socket_config_key)
    
    execution_socket_obj = execution_socket(mode=args.mode, reload_trades=args.reload_trades, socket_config_key=args.socket_config_key) 
    asyncio.run(execution_socket_obj.run())
    