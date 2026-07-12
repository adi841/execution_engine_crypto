
import zmq
import zmq.asyncio
import pickle
from typing import Dict
from abc import abstractmethod
import traceback

from shared_codes.utils.zmq_utils import async_event_monitoring
from config.config_read import configObject
from socket_manager.base import Base, SocketPurpose, SocketType
from shared_codes.utils.dataclass_utils import MsgType
from shared_codes.utils.dataclass_utils import OHLCV, MsgType, TradingParams, TradingParamsMleg

class Subscriber(Base):
    def __init__(self, socket_config_key: str):
        super().__init__(socket_config_key)
        self.setup_subscriber_socket()
        self.INSTRUMENT_STATUS_DICT = {}

    @abstractmethod
    def init_vars(self):
        self.price_dict : Dict[str: OHLCV] = {}
        self.trading_param_dict: Dict[int: TradingParams|TradingParamsMleg] = {}
        self.sub_log = ""
        self.rollover_dict: Dict[str, str] = {} # {old_key: new_key} {YMU24: YMZ24}
    
    @abstractmethod
    async def init_db_data(self):
        pass

    def setup_subscriber_socket(self): 
        data_pubsub_connect_address = configObject.socket_config[self.socket_config_key]["data_pubsub"]
        msg_ = f"Setting up subscriber socket on {data_pubsub_connect_address}"
        configObject.masterlog.get_logger(self.sub_log, "info")(msg_)
        
        self.data_subscriber = self.context.socket(zmq.SUB)
        self.data_subscriber.connect(data_pubsub_connect_address)
        ## Subscribe to instrument status
        # self.data_subscriber.connect(configObject.zmq_pubsub) ## DBN
        
        self.data_subscriber_socket_monitor = self.data_subscriber.get_monitor_socket()
        
        self.update_socket_lists(self.data_subscriber, type=SocketPurpose.SUBSCRIBER,  profile=SocketType.SUB, poll=True)
        self.update_socket_lists(self.data_subscriber_socket_monitor, type=SocketPurpose.SUBSCRIBER, profile=SocketType.MONITOR, poll=True)
        
        self.callback_dict[self.data_subscriber] = self.handle_sub_data
        self.callback_dict[self.data_subscriber_socket_monitor] = async_event_monitoring
        
        ## Subscribe to all topics
        msg_ = "Subscribing to all topics"
        configObject.masterlog.get_logger(self.sub_log, "info")(msg_)
        
        self.data_subscriber.setsockopt(zmq.SUBSCRIBE, b'')
    
    
    async def handle_sub_data(self):
        try:
            msg_sub = await self.data_subscriber.recv_multipart()
            
            msg_type = pickle.loads(msg_sub[0])
            
            if msg_type == MsgType.OHLCV:
                ohlcv_data: OHLCV = pickle.loads(msg_sub[1])

                msg_ = "Received OHLCV data for %s" % (",".join(ohlcv_data.keys()))
                configObject.masterlog.get_logger(self.sub_log, "info")(msg_)
                self.price_dict.update(ohlcv_data)
                
            elif msg_type == MsgType.SIGNAL:
                msg_ = "Received Signal data"
                configObject.masterlog.get_logger(self.sub_log, "info")(msg_)
                
                trading_params: TradingParams | TradingParamsMleg = pickle.loads(msg_sub[1])
                if isinstance(trading_params, TradingParams):
                    self.trading_param_dict[trading_params.child_trading_model] = trading_params
                
                elif isinstance(trading_params, TradingParamsMleg):
                    self.trading_param_dict[trading_params.child_trading_model1] = trading_params
            
            elif msg_type == MsgType.CANCEL_CHILD_TRADE_KEYS:
                msg_ = "Received instruction to cancel child trade keys"
                configObject.masterlog.get_logger(self.sub_log, "info")(msg_)
                
                child_trading_models : list = pickle.loads(msg_sub[1])
                for keys in self.trades_exec_coroutine_dict.keys():
                    if keys[1] in child_trading_models:
                        msg_ = f"Cancelling coroutine for child trading model {keys[1]}"
                        configObject.masterlog.get_logger(self.sub_log, "warning")(msg_)
                        self.trades_exec_coroutine_dict[keys]['task'].cancel()
            
            elif msg_type == MsgType.INSTRUMENT_STATUS_DICT:
                self.INSTRUMENT_STATUS_DICT = pickle.loads(msg_sub[1])
                
                msg_ = f"Received Instrument Status Dict: {self.INSTRUMENT_STATUS_DICT}"
                configObject.masterlog.get_logger(self.sub_log, "info")(msg_)

            elif msg_type == MsgType.DB_UPDATE:
                msg_ = "Received instruction to update the database"
                configObject.masterlog.get_logger(self.sub_log, "info")(msg_)

                await self.init_db_data()

            elif msg_type == MsgType.ROLL_OVER:
                rollover_map = pickle.loads(msg_sub[1])

                msg_ = f"Received instruction to rollover keys: {rollover_map}"
                configObject.masterlog.get_logger(self.sub_log, "info")(msg_)

                # self.rollover_dict.update(rollover_map) ## buggy
                self.rollover_dict = rollover_map

            else:
                msg_ = "Received unknown message type"
                configObject.masterlog.get_logger(self.sub_log, "critical")(msg_)
        
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Exception in handle_sub_data: {e} \n {tb_}"
            configObject.masterlog.get_logger(self.sub_log, "error")(msg_)