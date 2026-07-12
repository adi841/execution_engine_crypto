
import zmq
import zmq.asyncio
import pickle
from typing import Dict
from abc import abstractmethod
from multiprocessing import Queue
import asyncio
import traceback

from shared_codes.utils.zmq_utils import async_event_monitoring
from config.config_read import configObject
from socket_manager.base import Base, SocketPurpose, SocketType
from shared_codes.utils.dataclass_utils import OHLCV, MsgType, TradingParams, PushSignal

class PushSocket(Base):
    def __init__(self, socket_config_key: str):
        super().__init__(socket_config_key)
        self.setup_push_socket()

    @abstractmethod
    def init_vars(self):
        self.price_dict : Dict[str: OHLCV] = {}
        self.trading_param_dict: Dict[int: TradingParams] = {}
        self.push_log = ""

    def setup_push_socket(self): 
        push_pull_connect_address = configObject.socket_config[self.socket_config_key]["push_pull"]
        msg_ = f"Setting up push socket on {push_pull_connect_address}"
        configObject.masterlog.get_logger(self.push_log, "info")(msg_)
        
        self.push_socket = self.context.socket(zmq.PUSH)
        self.push_socket.connect(push_pull_connect_address)
        
        self.push_socket_socket_monitor = self.push_socket.get_monitor_socket()
        
        self.update_socket_lists(self.push_socket, type=SocketPurpose.PUSH,  profile=SocketType.PUSH, poll=True)
        self.update_socket_lists(self.push_socket_socket_monitor, type=SocketPurpose.PUSH, profile=SocketType.MONITOR, poll=True)
        
        self.callback_dict[self.push_socket_socket_monitor] = async_event_monitoring
        
    
    async def push_data(self, msg_type: MsgType, data: PushSignal):
        try:
            msg_type_pkl = pickle.dumps(msg_type)
            data_pkl = pickle.dumps(data)
            await self.push_socket.send_multipart([msg_type_pkl, data_pkl])
            
            msg_ = f"Pushed data: {data}"
            configObject.masterlog.get_logger(self.push_log, "info")(msg_)
        
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Exception in push_data: {e} \n {tb_}"
            configObject.masterlog.get_logger(self.push_log, "error")(msg_)