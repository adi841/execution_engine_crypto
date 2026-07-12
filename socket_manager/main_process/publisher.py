
import zmq
import zmq.asyncio
import pickle
import traceback

from shared_codes.utils.zmq_utils import async_event_monitoring
from config.config_read import configObject
from socket_manager.base import Base, SocketPurpose, SocketType
from shared_codes.utils.dataclass_utils import MsgType

class Publisher(Base):
    
    def __init__(self, socket_config_key: int):
        super().__init__(socket_config_key)

        self.publisher_logger = f"data_pub_socket_{socket_config_key}"        
        self.setup_data_pub_socket()
    
    def setup_data_pub_socket(self):
        data_pub_socket_bind_address = configObject.socket_config[self.socket_config_key]["data_pubsub"]
        msg_ = f"Setting up the Execution Router on {data_pub_socket_bind_address}"
        configObject.masterlog.get_logger(self.publisher_logger, "info")(msg_)
        
        self.data_pub_socket = self.context.socket(zmq.PUB)
        
        self.data_pub_socket.bind(data_pub_socket_bind_address)
        self.data_pub_socket_monitor = self.data_pub_socket.get_monitor_socket()
        
        self.update_socket_lists(self.data_pub_socket, type=SocketPurpose.PUBLISHER, profile=SocketType.PUB, poll=False)
        self.update_socket_lists(self.data_pub_socket_monitor, type=SocketPurpose.PUBLISHER, profile=SocketType.MONITOR, poll=True)
 
        self.callback_dict[self.data_pub_socket_monitor] = async_event_monitoring
    
    async def pub_data(self, msg_type, data):
        try:
            assert isinstance(msg_type, MsgType), f"Invalid message type: {msg_type}"
            
            msg_ = f"Publishing {msg_type} data"
            configObject.masterlog.get_logger(self.publisher_logger, "info")(msg_)
            
            msg_type_pkl = pickle.dumps(msg_type)
            data_pkl = pickle.dumps(data)
            
            await self.data_pub_socket.send_multipart([msg_type_pkl, data_pkl])
        
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Exception in pub_data: {e} \n {tb_}"
            configObject.masterlog.get_logger(self.publisher_logger, "error")(msg_)
    
    

