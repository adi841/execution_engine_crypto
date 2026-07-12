
import zmq
import zmq.asyncio
from typing import Dict
import datetime as dt
import time
import pickle
import traceback
from abc import ABC, abstractmethod

from shared_codes.utils.zmq_utils import async_event_monitoring, set_rep_socketopt
from config.config_read import configObject
from socket_manager.base import Base, SocketPurpose, SocketType
from shared_codes.utils.dataclass_utils import MsgType, InstructionType, InstructUpdateDB, InstructDeleteChildKeys, InstructRollOver

class InstructionReceiver(Base):
    
    def __init__(self, socket_config_key: int):
        Base.__init__(self, socket_config_key)

        ##
        self.instruction_receiver_logger = f"instruction_receiver_{socket_config_key}"
        self.setup_instruct_receiver()
    
    @abstractmethod
    async def get_db_data(self):
        pass
    
    @abstractmethod
    async def pub_data(self, msg_type, data):
        pass
    
    def setup_instruct_receiver(self):
        instuct_recv_bind_address = configObject.socket_config[self.socket_config_key]["execution_instruction_receiver"]

        msg_ = f"Setting up the Instruction Receiver on {instuct_recv_bind_address}"
        configObject.masterlog.get_logger(self.instruction_receiver_logger, "info")(msg_)

        self.trades_instruction_socket = self.context.socket(zmq.REP)
        self.trades_instruction_socket = set_rep_socketopt(self.trades_instruction_socket)
        
        self.trades_instruction_socket.bind(instuct_recv_bind_address)
        self.trades_instruction_monitor = self.trades_instruction_socket.get_monitor_socket()
        
        ##
        self.update_socket_lists(self.trades_instruction_socket, type=SocketPurpose.EXECUTION_INSTRUCTION_RECEIVER, profile=SocketType.REP, poll=True)
        self.update_socket_lists(self.trades_instruction_monitor, type=SocketPurpose.EXECUTION_INSTRUCTION_RECEIVER, profile=SocketType.MONITOR, poll=True)

        self.callback_dict[self.trades_instruction_socket] = self.instruction_processor
        self.callback_dict[self.trades_instruction_monitor] = async_event_monitoring


    async def instruction_processor(self):
        try:
            msg = await self.trades_instruction_socket.recv_multipart(zmq.NOBLOCK)
            msg = pickle.loads(msg[0])
            msg: InstructUpdateDB | InstructDeleteChildKeys

            if msg.type == InstructionType.UpdateDB:
                msg_ = f"Received instruction to update DB."
                configObject.masterlog.get_logger(self.instruction_receiver_logger, "info")(msg_)
                
                await self.trades_instruction_socket.send(b"ACK")
                await self.get_db_data()

                ##
                await self.pub_data(MsgType.DB_UPDATE, None)
            
            elif msg.type == InstructionType.DeleteChildKeys:
                msg_ = f"Received instruction to delete keys. " + str(msg.child_trading_models)
                configObject.masterlog.get_logger(self.instruction_receiver_logger, "info")(msg_)
                
                for child_trading_model in msg.child_trading_models:
                    if child_trading_model in self.sent_trades_dict:
                        msg_ = f"Deleting child trading model: {child_trading_model}"
                        configObject.masterlog.get_logger(self.instruction_receiver_logger, "info")(msg_)
                    
                    self.sent_trades_dict.pop(child_trading_model, None)
                
                await self.trades_instruction_socket.send(b"ACK")
                await self.pub_data(MsgType.CANCEL_CHILD_TRADE_KEYS, msg.child_trading_models)

            elif msg.type == InstructionType.RollOver:
                msg_ = f"Received instruction to rollover keys. " + str(msg.rollover_map)
                configObject.masterlog.get_logger(self.instruction_receiver_logger, "info")(msg_)
                
                msg: InstructRollOver
                await self.trades_instruction_socket.send(b"ACK")
                await self.pub_data(MsgType.ROLL_OVER, msg.rollover_map)
            
            else:
                msg_ = f"Unknown instruction received: {msg}"
                configObject.masterlog.get_logger(self.instruction_receiver_logger, "error")(msg_)
        
        except Exception as e:
            tb_ = traceback.format_exc()

            msg_ = f"Error in instruction processor: {tb_}"
            configObject.masterlog.get_logger(self.instruction_receiver_logger, "error")(msg_)


