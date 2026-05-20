
## FOR ASYNC DEBUGGING
# import os
# os.environ['PYTHONASYNCIODEBUG'] = '1'

# import logging
# logging.basicConfig(level=logging.DEBUG, filename='asyncio_debug.log', format='%(asctime)s - %(levelname)s - %(message)s')

import zmq
import zmq.asyncio
import asyncio
from queue import Queue
from typing import Dict
import traceback
import datetime as dt
import time
import os

from config.config_read import configObject
from base_checks import BASE_CHECKS
from socket_manager.worker_process.trades_exec import TradesExec
from socket_manager.worker_process.push_socket import PushSocket
from socket_manager.worker_process.subscriber import Subscriber
from socket_manager.worker_process.worker_timers import WorkerTradingTimers
from socket_manager.base import SocketType
from shared_codes.utils.dataclass_utils import TradingParams, OHLCV, TaskType
from orders.order_object import order_object
from server_client.client import ZMQ_TRADING_CLIENT
from utils.async_utils import get_db_ohlcv, get_symbol_info
from data.binance_data.ws_utils import DbnShmDataHandler, DbnInstStatusHandler

filename = os.path.basename(__file__)
filename = filename.replace(".py", "").lower()

class workerSocket(TradesExec, Subscriber, PushSocket, WorkerTradingTimers):
    def __init__(self, process_num: int, socket_config_key: str):
        self.process_num = process_num
        self.socket_config_key = socket_config_key
        
        self.worker_socket_logger = f"worker_socket_{self.process_num}_{self.socket_config_key}"
        self.init_vars()
        self.init_logger_names()

        super().__init__(socket_config_key)
        self.setup_poller()
        self.connect_shm()
        self.run()
    
    def init_logger_names(self):
        self.tx_log = f"trade_executor_{self.process_num}_{self.socket_config_key}"
        self.sub_log = f"subscriber_{self.process_num}_{self.socket_config_key}"
        self.push_log = f"push_socket_{self.process_num}_{self.socket_config_key}"
    
    def setup_poller(self):
        self.poller = zmq.asyncio.Poller()
        for socket in self.all_polling_sockets:
            socket_name = self.socket_name_dict[socket.underlying]
            msg_ = f"Registering {socket_name}"
            configObject.masterlog.get_logger(self.worker_socket_logger, "info")(msg_)
            
            self.poller.register(socket, zmq.POLLIN)    
    
    async def init_db_data(self):
        msg_ = "Getting the data from the database"
        configObject.masterlog.get_logger(self.worker_socket_logger, "info")(msg_)

        self.price_dict = await get_db_ohlcv(configObject.db_manager)
        self.symbol_info = await get_symbol_info(configObject.db_manager)
        
        ## USER1 signal
        for callback in self.usr1_callbacks:
            callback()

    def init_vars(self):
        self.trades_exec_coroutine_dict = {}
        self.trading_param_dict: Dict[int: TradingParams]  = {}
        self.price_dict: Dict[str: OHLCV] = {}
        self.all_orders_dict: Dict[int: order_object] = {}
        self.child_socket_dict: Dict[int: ZMQ_TRADING_CLIENT] = {}
        self.rollover_dict: Dict[str: str] = {} # key: old symbol, value: new symbol {YMU24: YMZ24}

    def connect_shm(self):
        ## Connect to the shared memory
        self.dbn_ba_shm_reader = DbnShmDataHandler(name=configObject.shm_l2_trade_parameters["name"], num_instruments=configObject.shm_l2_trade_parameters["num_instruments"], 
                        num_levels=configObject.shm_l2_trade_parameters["num_levels"], create=False, force_create=False,
                        config_object=configObject, logger_name=f"shm_ba_data_reader_{self.process_num}", track=0,
                        price_exponent=configObject.shm_l2_trade_price_exponent)

        ##
        self.dbn_inst_status_shm_reader = DbnInstStatusHandler(name=configObject.shm_inst_status_parameters["name"], num_instruments=configObject.shm_inst_status_parameters["num_instruments"],
                                                                create=False, force_create=False, config_object=configObject, logger_name=f"shm_inst_status_reader_{self.process_num}", track=0)
        
        ##
        callback1 = self.dbn_ba_shm_reader.initialize_sym_indx_local_cache
        if callback1 not in self.usr1_callbacks:
            self.usr1_callbacks.append(callback1)

        callback2 = self.dbn_inst_status_shm_reader.initialize_sym_indx_local_cache
        if callback2 not in self.usr1_callbacks:
            self.usr1_callbacks.append(callback2)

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
            configObject.masterlog.get_logger(self.worker_socket_logger, "critical")(msg_)

    def run(self):
        asyncio.run(self.run_process())

    async def run_process(self):
        await self.init_db_data()
        try:            
            print("Starting the Worker")
            while self.KEEP_RUNNING:
                await self.recv_msg()
                await self.check_timers()
        
        except Exception as e:
            msg_ = f"Error in run: {e}: {traceback.format_exc()}"
            configObject.masterlog.get_logger(self.worker_socket_logger, "critical")(msg_)

            
BASE_CHECKS(filename)
if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--process_num", type=int, required=True)
    parser.add_argument("--socket_config_key", type=str, required=True)
    args = parser.parse_args()
    
    ts = workerSocket(args.process_num, args.socket_config_key)
    ts.run()
    