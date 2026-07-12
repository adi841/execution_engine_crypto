
import zmq
import zmq.asyncio
import pickle
import traceback
from abc import ABC, abstractmethod
from functools import partial

from config.config_read import configObject
from socket_manager.base import Base, SocketPurpose, SocketType
from shared_codes.utils.dataclass_utils import MsgType
from shared_codes.utils.zmq_utils import async_event_monitoring
from socket_manager.zmq_server_process.inst_status_publisher import InstStatusPublisher



def set_server_socket_opt(socket):
    socket.setsockopt(zmq.SNDTIMEO, 1000*10) # 10 seconds
    socket.setsockopt(zmq.HEARTBEAT_IVL, int(5*1000)) # 5 seconds
    socket.setsockopt(zmq.HEARTBEAT_TIMEOUT, int(15*1000))
    socket.setsockopt(zmq.RCVHWM, 4*100000)
    socket.setsockopt(zmq.RCVBUF, 212992*100)
    socket.setsockopt(zmq.SNDHWM, 10*100000)
    socket.setsockopt(zmq.SNDBUF, 212992*100)
    socket.setsockopt(zmq.ROUTER_MANDATORY, 1)
    socket.setsockopt(zmq.ROUTER_HANDOVER, 1)
    socket.setsockopt(zmq.IMMEDIATE, 1)
    return socket

class ServerSocket(InstStatusPublisher):
    def __init__(self, server_num: str):
        super().__init__()
        self.server_num = server_num
        
        self.setup_server_socket()
        
    def setup_server_socket(self):
        msg_ = f"Setting up the Execution Router"
        configObject.masterlog.get_logger("server_socket", "info")(msg_)
        
        self.server_socket = self.context.socket(zmq.ROUTER)
        self.server_socket = set_server_socket_opt(self.server_socket)

        self.server_socket.bind(configObject.zmq_exec_server[self.server_num])
        self.server_socket_monitor = self.server_socket.get_monitor_socket()
        
        self.update_socket_lists(self.server_socket, type=SocketPurpose.ZMQ_SERVER_ROUTER, profile=SocketType.ROUTER, poll=True)
        self.update_socket_lists(self.server_socket_monitor, type=SocketPurpose.ZMQ_SERVER_ROUTER, profile=SocketType.MONITOR, poll=True)

        self.callback_dict[self.server_socket] = self.handle_message
        self.callback_dict[self.server_socket_monitor] = partial(async_event_monitoring, callback=self.pub_inst_status)
        
    @abstractmethod
    async def handle_message(self):
        pass
