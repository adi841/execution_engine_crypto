
import zmq
import zmq.asyncio
import time
import pickle
from typing import Dict
import traceback
import datetime as dt

from shared_codes.utils.zmq_utils import async_event_monitoring, set_pull_socketopt
from config.config_read import configObject
from socket_manager.base import Base, SocketType, SocketPurpose
from shared_codes.utils.dataclass_utils import  MsgType, PushSignal, SendOrderInfo, Source, ChildModelTradingInfo

"""
Things to do:
    1. Pop send_dict if execution is completed
    2. Track number of open capacity, (if required, start new processes)
    3. 
"""
class PullSink(Base):
    
    def __init__(self, socket_config_key: int):
        super().__init__(socket_config_key)

        ##
        self.pull_sink_logger = f"pull_sink_socket_{socket_config_key}"
        self.setup_pull_sink_socket()
        self.sent_trades_dict: Dict[int: SendOrderInfo] = {}
        self.child_model_last_trading_info_dict : Dict[int: ChildModelTradingInfo] = {}
    
    def setup_pull_sink_socket(self):
        pull_socket_bind_address = configObject.socket_config[self.socket_config_key]["push_pull"]
        msg_ = f"Setting up the Execution Router on {pull_socket_bind_address}"
        configObject.masterlog.get_logger(self.pull_sink_logger, "info")(msg_)
        
        self.pull_sink_socket = self.context.socket(zmq.PULL)
        self.pull_sink_socket = set_pull_socketopt(self.pull_sink_socket)
        
        self.pull_sink_socket.bind(pull_socket_bind_address)
        self.pull_sink_socket_monitor = self.pull_sink_socket.get_monitor_socket()
        
        ##        
        self.update_socket_lists(self.pull_sink_socket, type=SocketPurpose.PULL_SINK, profile=SocketType.PULL, poll=True)
        self.update_socket_lists(self.pull_sink_socket_monitor, type=SocketPurpose.PULL_SINK, profile=SocketType.MONITOR, poll=True)

        self.callback_dict[self.pull_sink_socket] = self.handle_pull_sink_socket
        self.callback_dict[self.pull_sink_socket_monitor] = async_event_monitoring
    
    
    def process_pull_sink_data(self, msg_type: MsgType, data: PushSignal, source : Source = Source.SOCKET):
        
        try:
            ##
            if msg_type == MsgType.PUSH_SIGNAL_RECV:
                ##
                msg_ = "Received PUSH_SIGNAL_RECV: {} Source: {}".format(data , source)
                configObject.masterlog.get_logger(self.pull_sink_logger, "info")(msg_)
                
                child_trading_model = data.child_trading_model
                if source == Source.SOCKET:
                    self.sent_trades_dict[child_trading_model].acked = True

                elif source in [Source.QUEUE, Source.REDIS]:
                    if child_trading_model not in self.sent_trades_dict:
                        msg_ = f"Child Trading Model {child_trading_model} not found in sent_trades_dict. Source: {source}"
                        configObject.masterlog.get_logger(self.pull_sink_logger, "warning")(msg_)
                    
                    elif child_trading_model in self.sent_trades_dict and not self.sent_trades_dict[child_trading_model].acked:
                        msg_ = f"Child Trading Model {child_trading_model} not acked. Source: {source}"
                        configObject.masterlog.get_logger(self.pull_sink_logger, "warning")(msg_)
                    
                else:
                    msg_ = f"Unknown source: {source}"
                    configObject.masterlog.get_logger(self.pull_sink_logger, "critical")(msg_)
            
            elif msg_type == MsgType.PUSH_SIGNAL_EXIT:
                ##
                msg_ = "Received PUSH_SIGNAL_EXIT: {} Source: {}".format(data , source)
                configObject.masterlog.get_logger(self.pull_sink_logger, "info")(msg_)
                
                child_trading_model = data.child_trading_model
                if source == Source.SOCKET:
                    if child_trading_model in self.sent_trades_dict:
                        msg_ = "Popping sent_trades_dict: {}".format(child_trading_model)
                        configObject.masterlog.get_logger(self.pull_sink_logger, "info")(msg_)
                        self.sent_trades_dict.pop(child_trading_model)

                        ##
                        self.child_model_last_trading_info_dict[child_trading_model].last_process_time = dt.datetime(1970, 1, 1)

                        msg_ = f"Updating key: {str(child_trading_model)} from child_model_last_trading_info_dict"
                        configObject.masterlog.get_logger(self.pull_sink_logger, "info")(msg_)

                elif source in [Source.QUEUE, Source.REDIS]:
                    if child_trading_model in self.sent_trades_dict:
                        msg_ = f"Child Trading Model {child_trading_model} not popped from sent_trades_dict. Source: {source}"
                        configObject.masterlog.get_logger(self.pull_sink_logger, "critical")(msg_)
                
                else:
                    msg_ = f"Unknown source: {source}"
                    configObject.masterlog.get_logger(self.pull_sink_logger, "critical")(msg_)

            else:
                msg_ = f"Unknown message type: {msg_type} Source: {source}"
                configObject.masterlog.get_logger(self.pull_sink_logger, "critical")(msg_)
        
        except Exception as e:
            msg_ = f"Source: {source} Error in handle_pull_sink_socket: {e}: \n {traceback.format_exc()}"
            configObject.masterlog.get_logger(self.pull_sink_logger, "critical")(msg_)



    async def handle_pull_sink_socket(self):
        try:
            msg = await self.pull_sink_socket.recv_multipart()
            msg_type : MsgType = pickle.loads(msg[0])
            data : PushSignal= pickle.loads(msg[1])
            
            self.process_pull_sink_data(msg_type, data, source=Source.SOCKET)
                    
        except Exception as e:
            msg_ = f"Error in handle_pull_sink_socket: {e}: \n {traceback.format_exc()}"
            configObject.masterlog.get_logger(self.pull_sink_logger, "critical")(msg_)
            return
            