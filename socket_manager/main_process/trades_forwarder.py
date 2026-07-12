
import zmq
import zmq.asyncio
from typing import Dict
import datetime as dt
import time
import pickle
import traceback

from shared_codes.utils.zmq_utils import async_event_monitoring, set_dealer_socketopt
from config.config_read import configObject
from socket_manager.base import Base, SocketPurpose, SocketType
from shared_codes.utils.dataclass_utils import MsgType, TradingParams, StrategyType

class TradesForwarder(Base):
    
    def __init__(self, socket_config_key: int):
        super().__init__(socket_config_key)        

        ##
        self.trades_forwarder_logger = f"trades_forwarder_{socket_config_key}"
        self.setup_trades_forwarder()
    
    def setup_trades_forwarder(self):
        msg_ = f"Setting up the Execution Router"
        configObject.masterlog.get_logger(self.trades_forwarder_logger, "info")(msg_)
        
        self.trades_forwarder_socket = self.context.socket(zmq.DEALER)
        self.trades_forwarder_socket = set_dealer_socketopt(self.trades_forwarder_socket)
        self.trades_forwarder_socket.setsockopt(zmq.IDENTITY, configObject.signal_broker_identity)
        
        self.trades_forwarder_socket.bind(configObject.socket_config[self.socket_config_key]["trades_forwarder"])
        self.trades_forwarder_monitor = self.trades_forwarder_socket.get_monitor_socket()
        
        ##
        self.update_socket_lists(self.trades_forwarder_socket, type=SocketPurpose.TRADES_FORWARDER, profile=SocketType.DEALER, poll=False)
        self.update_socket_lists(self.trades_forwarder_monitor, type=SocketPurpose.TRADES_FORWARDER, profile=SocketType.MONITOR, poll=True)

        self.callback_dict[self.trades_forwarder_monitor] = async_event_monitoring
    
    
    async def forward_trades(self, msg_type, tp: TradingParams, source: str):
        try:
            assert isinstance(msg_type, MsgType), f"Invalid message type: {msg_type}"
            
            msg_ = f"Source: {source} Forwarding the trades to the execution engine: {msg_type} \n {tp}"
            configObject.masterlog.get_logger(self.trades_forwarder_logger, "info")(msg_)

            msg_type_pkl = pickle.dumps(msg_type)
            tp_pkl = pickle.dumps(tp)
            await self.trades_forwarder_socket.send_multipart([msg_type_pkl, tp_pkl])
        
        except Exception as e:
            tb_ = traceback.format_exc()
            
            msg_ = f"Source: {source} Exception in forward_trades: {e} \n {tb_}"
            configObject.masterlog.get_logger(self.trades_forwarder_logger, "error")(msg_)
        
        
    
