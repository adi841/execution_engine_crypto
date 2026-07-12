
import zmq
import zmq.asyncio
import pickle
import traceback
from functools import partial
from abc import ABC, abstractmethod

from shared_codes.utils.zmq_utils import async_event_monitoring
from config.config_read import configObject
from socket_manager.base import Base, SocketPurpose, SocketType
from shared_codes.utils.dataclass_utils import MsgType

class InstStatusPublisher(Base):
    
    def __init__(self):
        super().__init__(None)   # No socket config key for this class since it is used by zmq server process.    
        self.setup_inst_pub_socket()
        self.INSTRUMENT_STATUS_DICT = {}
    
    def setup_inst_pub_socket(self):
        msg_ = f"Setting up the Execution Router"
        configObject.masterlog.get_logger("inst_pub_socket", "info")(msg_)
        
        self.inst_pub_socket = self.context.socket(zmq.PUB)

        self.inst_pub_socket.bind(configObject.zmq_exec_server['instrument_status_publisher'])
        self.inst_pub_socket_monitor = self.inst_pub_socket.get_monitor_socket()
        
        self.update_socket_lists(self.inst_pub_socket, type=SocketPurpose.INST_STATUS_PUBLISHER, profile=SocketType.PUB, poll=False)
        self.update_socket_lists(self.inst_pub_socket_monitor, type=SocketPurpose.INST_STATUS_PUBLISHER, profile=SocketType.MONITOR, poll=True)
 
        self.callback_dict[self.inst_pub_socket_monitor] = partial(async_event_monitoring, callback=self.pub_inst_status)
    
    @abstractmethod
    def instrument_status(self):
        raise NotImplementedError("instrument_status method is not implemented")
    
    async def pub_inst_status(self, event):
        try:
            return
            msg_type = MsgType.INSTRUMENT_STATUS_DICT
            
            ##
            self.instrument_status()
            
            msg_ = f"Publishing {msg_type} data for Event: {event}. Data: {self.INSTRUMENT_STATUS_DICT}"
            configObject.masterlog.get_logger("inst_pub_socket", "info")(msg_)
            
            msg_type_pkl = pickle.dumps(msg_type)
            data_pkl = pickle.dumps(self.INSTRUMENT_STATUS_DICT)
            
            await self.inst_pub_socket.send_multipart([msg_type_pkl, data_pkl], zmq.NOBLOCK)
        
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Exception in pub_data: {e} \n {tb_}"
            configObject.masterlog.get_logger("inst_pub_socket", "error")(msg_)
            