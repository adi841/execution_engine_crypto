
import zmq
import zmq.asyncio
from queue import Queue
from typing import Dict
import asyncio
import datetime as dt
import signal
from enum import Enum
from dataclasses import dataclass
from abc import ABC, abstractmethod
import traceback
import sys
import redis.asyncio as redis

from shared_codes.utils.dataclass_utils import SocketStatus, SocketPurpose, SocketType, SocketInfo, TaskType
from shared_codes.utils.zmq_utils import process_event_monitor
from config.config_read import configObject

class Base():
    
    _instance_base = None
    def __new__(cls, *args, **kwargs):
        if cls._instance_base is None:
            cls._instance_base = super(Base, cls).__new__(cls)
        return cls._instance_base
    
    def __init__(self, socket_config_key: int):
        if not hasattr(self, "context"):
            super().__init__()
            self.socket_config_key = socket_config_key
            self.context = zmq.asyncio.Context()
            self.all_sockets = []
            self.all_polling_sockets = []
            self.socket_type_dict : Dict[zmq.Socket, SocketPurpose] = {}
            self.socket_profile_dict : Dict[zmq.Socket, SocketType] = {}
            self.socket_name_dict : Dict[zmq.Socket, str] = {}
            self.callback_dict = {}
            self.timers_list = []
            self.coroutine_dict = {}
            self.router_status_dict : Dict[SocketPurpose, SocketInfo] = {}
            self.process_list = []
            self.usr1_callbacks = []

            ## Redis
            self.redis_client = None
            if self.socket_config_key is not None:
                self.redis_queue_name = configObject.socket_config[self.socket_config_key]["redis_queue"]
            
            self.KEEP_RUNNING = True
            self.run_destination = configObject.run_destination
            
            assert self.run_destination is not None, "run_destination is not set"
            
            ##
            signal.signal(signal.SIGINT, self.handle_shutdown)
            signal.signal(signal.SIGTERM, self.handle_shutdown)
            signal.signal(signal.SIGQUIT, self.handle_shutdown)
        
    
    async def shutdown(self, signum=None, frame=None):
        self.KEEP_RUNNING = False

        ## close all the sockets, set linger = 0
        for socket in self.all_sockets:
            sock_name  = self.socket_name_dict[socket.underlying]

            msg_ = f"Shutdown {sock_name}"
            configObject.masterlog.get_logger("shutdown", "info")(msg_)
            
            socket.setsockopt(zmq.LINGER, 0)
            socket.close()
        
        ## close the context
        self.context.destroy()
        
        if hasattr(self, "child_socket_dict"):
            for key in self.child_socket_dict:
                self.child_socket_dict[key].close()
        
        for p in self.process_list:
            p.terminate()
        
        ##
        sys.exit(0)
    
    def handle_shutdown(self, signum=None, frame=None):
        msg_ = f"SHUTDOWN CALLED!!!!!"
        configObject.masterlog.get_logger("shutdown", "critical")(msg_)
        
        asyncio.create_task(self.shutdown())

    
    def update_socket_lists(self, socket, type, profile, poll):
        assert isinstance(socket, zmq.Socket), "socket should be an instance of zmq.Socket"
        assert isinstance(type, SocketPurpose), "type should be an instance of SocketPurpose"
        assert isinstance(poll, bool), "poll should be a boolean"
        assert isinstance(profile, SocketType), "profile should be an instance of SocketType"        

        self.all_sockets.append(socket)
        self.socket_type_dict[socket.underlying] = type
        self.socket_profile_dict[socket.underlying] = profile
        self.socket_name_dict[socket.underlying] = str(SocketPurpose.__dict__[type.name])
        if poll:
            self.all_polling_sockets.append(socket)

    
    def dealer_router_event_monitor(self, zmq_event, type):
        try:
            assert isinstance(type, SocketPurpose), "type should be an instance of SocketPurpose"
            
            status : SocketStatus | None = process_event_monitor(zmq_event)
            
            if status is None:
                return
            
            ##
            self.router_status_dict[type] = SocketInfo(status, dt.datetime.utcnow())
            
            msg_ = f"Monitor Router {type} status: {status}"
            configObject.masterlog.get_logger("dealer_router_event_monitor", "info")(msg_)
        
        except Exception as e:
            msg_ = f"Error in dealer_router_event_monitor: {e}: {traceback.format_exc()}"
            configObject.masterlog.get_logger("dealer_router_event_monitor", "critical")(msg_)
    
    async def push_data(self, msg_type, data):
        pass

    async def redis_connect(self):
        self.redis_client = redis.Redis(host='localhost',  port=6379,  db=1, socket_connect_timeout=1, socket_timeout=1)

    def get_socket_status(self, socket_type : SocketPurpose):
        try:
            assert isinstance(socket_type, SocketPurpose), "socket_type should be an instance of SocketPurpose"
            
            return self.router_status_dict[socket_type].ROUTER_STATUS

        except Exception as e:
            msg_ = f"Error in get_socket_status: {e}: {traceback.format_exc()}"
            configObject.masterlog.get_logger("get_socket_status", "critical")(msg_)
            return None
    
    async def coroutine_cleanup(self):
        try:
            key_ls = list(self.coroutine_dict.keys())
            for key in key_ls:
                
                ## Check for errors
                # task = asyncio.create_task(self.coroutine_dict[key]['task'])
                if self.coroutine_dict[key]['task'].done() and self.coroutine_dict[key]['task'].exception() is not None:
                    msg_ = f"Error in Coroutine: {self.coroutine_dict[key]} \n EXCEPTION: {self.coroutine_dict[key]['task'].exception()}"
                    configObject.masterlog.get_logger("coroutine_cleanup", "critical")(msg_)
                
                if self.coroutine_dict[key]['task'].done():
                    # msg_ = f"Coroutine Done: {self.coroutine_dict[key]}"
                    # configObject.masterlog.get_logger("coroutine_cleanup", "info")(msg_)
                    del self.coroutine_dict[key]
                    continue
                
                if key[0] == TaskType.SOCKET_RECV:
                    if (dt.datetime.utcnow() - self.coroutine_dict[key]['st_time']).seconds > configObject.socket_recv_timeout:
                        msg_ = f"Socket Recv Exceed Timeout: {self.coroutine_dict[key]}"
                        configObject.masterlog.get_logger("coroutine_cleanup", "warning")(msg_)
                        self.coroutine_dict[key]["st_time"] = dt.datetime.utcnow()
                
                elif key[0] == TaskType.TIMER:
                    if (dt.datetime.utcnow() - self.coroutine_dict[key]['st_time']).seconds > configObject.periodic_task_timeout:
                        msg_ = f"Periodic Timer Exceed Timeout: {self.coroutine_dict[key]}"
                        configObject.masterlog.get_logger("coroutine_cleanup", "warning")(msg_)
                        self.coroutine_dict[key]["st_time"] = dt.datetime.utcnow()
                
                else:
                    msg_ = f"Unknown Task Type: {key}. {self.coroutine_dict[key]}"
                    configObject.masterlog.get_logger("coroutine_cleanup", "warning")(msg_)
    
        except Exception as e:
            msg_ = f"Error in coroutine_cleanup: {e}: {traceback.format_exc()}"
            configObject.masterlog.get_logger("coroutine_cleanup", "critical")(msg_)
                        
            