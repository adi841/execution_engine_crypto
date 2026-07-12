
import zmq
import zmq.asyncio
import time
from functools import partial
import traceback
import pickle
from abc import ABC, abstractmethod
import datetime as dt

from shared_codes.utils.zmq_utils import async_event_monitoring, set_dealer_socketopt
from config.config_read import configObject
from socket_manager.base import Base, SocketPurpose, SocketType
from shared_codes.utils.dataclass_utils import SocketStatus
from utils.async_utils import get_db_ohlcv
from shared_codes.utils.dataclass_utils import OHLCV, MsgType, SocketInfo

class DataReceiver(Base):
    
    def __init__(self):
        super().__init__()
        
        suffix = str(time.time_ns())[1:]
        self.data_receiver_identity = f"{self.run_destination}.data_receiver_{suffix}".encode("utf-8")
        self.setup_data_receiver()

    def setup_data_receiver(self):
        msg_ = f"Setting up the Execution Router"
        configObject.masterlog.get_logger("data_receiver", "info")(msg_)
        
        self.data_receiver = self.context.socket(zmq.DEALER)
        self.data_receiver = set_dealer_socketopt(self.data_receiver)
        self.data_receiver.setsockopt(zmq.IDENTITY, self.data_receiver_identity) 

        self.data_receiver.connect(configObject.data_server)
        self.data_receiver_monitor = self.data_receiver.get_monitor_socket()
        
        self.update_socket_lists(self.data_receiver, type=SocketPurpose.DATA_RECEIVER, profile=SocketType.DEALER, poll=True)
        self.update_socket_lists(self.data_receiver_monitor, type=SocketPurpose.DATA_RECEIVER, profile=SocketType.MONITOR, poll=True)

        self.callback_dict[self.data_receiver] = self.handle_data_receiver
        self.callback_dict[self.data_receiver_monitor] = partial(async_event_monitoring, callback=partial(self.dealer_router_event_monitor, type=SocketPurpose.DATA_RECEIVER))
    
    
    @abstractmethod
    async def pub_data(self, msg_type, data):
        pass
    
    ##
    async def handle_data_receiver(self):
        
        try:
            msg = await self.data_receiver.recv_multipart()
            
            if len(msg) and msg[0] == f"PONG_{configObject.asset_class.upper()}".encode("utf-8"):
                msg_ = f"Received PONG from Data Broker Router"
                configObject.masterlog.get_logger("data_receiver", "info")(msg_)
                
                ##
                if SocketPurpose.DATA_RECEIVER not in self.router_status_dict:
                    self.router_status_dict[SocketPurpose.DATA_RECEIVER] = SocketInfo(ROUTER_STATUS=SocketStatus.ACTIVE, LAST_PING=dt.datetime.utcnow())

                self.router_status_dict[SocketPurpose.DATA_RECEIVER].ROUTER_STATUS = SocketStatus.ACTIVE
                self.router_status_dict[SocketPurpose.DATA_RECEIVER].LAST_PING = dt.datetime.utcnow()
            
            ##            
            msg_ = f"Data Received message in handle data_receiver"
            configObject.masterlog.get_logger("data_receiver", "info")(msg_)
            
            data = pickle.loads(msg[0])
            pub_dict = {}
            if configObject.asset_class.upper() == 'SOM':
                for coin, tup in data.items():
                    pub_dict[coin] = OHLCV(*tup)
            
            elif configObject.asset_class.upper() == 'MANGAL':
                pass
                # for coin, cls_ in data.items():
                #     if not isinstance(cls_, OHLCVData):
                #         continue
                #     ##
                #     pub_dict[coin] = OHLCV(start_time=cls_.start_ts, end_time=cls_.end_ts, symbol=cls_.symbol, open=cls_.open, high=cls_.high, low=cls_.low, close=cls_.close, volume=cls_.volume)

            else:
                raise ValueError(f"Invalid asset class: {configObject.asset_class}")
            
            ##
            msg_ = f"Publishing OHLCV data"
            configObject.masterlog.get_logger("data_receiver", "info")(msg_)
            
            await self.pub_data(MsgType.OHLCV, pub_dict)
            
        except zmq.Again:
            msg_ = f"Data Receiver Timeout"
            configObject.masterlog.get_logger("data_receiver", "error")(msg_)
        
        except Exception as e:            
            tb_ = traceback.format_exc()
            msg_ = f"Exception in handle_data_receiver: {e} \n {tb_}"
            configObject.masterlog.get_logger("data_receiver", "error")(msg_)


    async def pub_db_data(self):
        
        try:
            db_data = await get_db_ohlcv(configObject.db_manager)
            if len(db_data):
                await self.pub_data(MsgType.OHLCV, db_data)
            
            else:
                msg_ = f"No data received from DB"
                configObject.masterlog.get_logger("data_receiver", "error")(msg_)
        
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Exception in get_db_data: {e} \n {tb_}"
            configObject.masterlog.get_logger("data_receiver", "error")(msg_)
        
        
    