
import asyncio
from typing import Dict
import traceback
import datetime as dt
import pickle


from shared_codes.utils.trading_timers_async import PeriodicTimerAsync, TradingTimerAsync
from socket_manager.base import Base, SocketPurpose, SocketType
from config.config_read import configObject
from utils.async_utils import get_db_ohlcv
from shared_codes.utils.dataclass_utils import SocketStatus, TradingParams, SendOrderInfo, MsgType, Source


"""
This class will have all the trading timer functions and initializations
"""


class MainTradingTimers(Base, TradingTimerAsync):
    
    def __init__(self, socket_config_key: int):
        super().__init__(socket_config_key)
        TradingTimerAsync.__init__(self)
        
        start_time = dt.datetime.now().replace(second=0, microsecond=0) + dt.timedelta(seconds=60)
        
        ##
        # Not needed since we are not using signal broker router.
        # timer_heartbeat_signal = PeriodicTimerAsync(sec_timedelta=10, callback=self.trades_recv_pinger, start_time=start_time)
        # self.add_timer(timer_heartbeat_signal)

        # timer_heartbeat_data = PeriodicTimerAsync(sec_timedelta=10, callback=self.data_recv_pinger, start_time=start_time)
        # self.add_timer(timer_heartbeat_data)

        # timer_request_data = PeriodicTimerAsync(sec_timedelta=5, callback=self.request_data, start_time=start_time)
        # self.add_timer(timer_request_data)

        timer_socket_check = PeriodicTimerAsync(sec_timedelta=15, callback=self.update_socket_status, start_time=start_time)
        self.add_timer(timer_socket_check)
        
        timer_coroutine_cleanup = PeriodicTimerAsync(sec_timedelta=300, callback=self.coroutine_cleanup, start_time=start_time)
        self.add_timer(timer_coroutine_cleanup)
    
        ## Signal Acknowledgement Timer
        timer_signal_ack = PeriodicTimerAsync(sec_timedelta=30, callback=self.signal_ack_timer, start_time=start_time)
        self.add_timer(timer_signal_ack)

        #
        timer_process_worker_queue = PeriodicTimerAsync(sec_timedelta=30, callback=self.process_worker_redis, start_time=start_time)
        self.add_timer(timer_process_worker_queue)
    
    
    async def process_worker_redis(self):
        """
        Process the worker queue
        """
        try:
            if self.redis_client is None:
                await self.redis_connect()
            
            while True:
                redis_data = await self.redis_client.lpop(self.redis_queue_name)
                if redis_data is None:
                    break

                ##
                msg_type, data = pickle.loads(redis_data)
                self.process_pull_sink_data(msg_type, data, source=Source.REDIS)
        
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Exception in process_redis_queue: {e} \n {tb_}"
            configObject.masterlog.get_logger(f"process_redis_queue_{self.socket_config_key}", "error")(msg_)
    
    
    async def update_socket_status(self):
            """
            1. Updates the router status
            2. If the router is not responding, then it will query the database for the latest data
            """
            try:
                msg_ = "Calling Timer: Updating the socket data"
                configObject.masterlog.get_logger(f"update_socket_data_{self.socket_config_key}", "info")(msg_)
                
                dt_now = dt.datetime.utcnow()
                task_list = []
                socket_type : SocketPurpose
                for socket_type in self.router_status_dict:
                    status = self.router_status_dict[socket_type].ROUTER_STATUS
                    # socket_type = self.socket_type_dict[router_socket]
                    
                    if status == SocketStatus.DEAD:
                        ## query the database for the latest data
                        if socket_type == SocketPurpose.DATA_RECEIVER:
                            task_list.append(asyncio.create_task(self.pub_db_data()))
                            continue
                        
                        elif socket_type == SocketPurpose.TRADES_RECEIVER:
                            task_list.append(asyncio.create_task(self.pub_db_signals()))
                            continue
                        
                        else:
                            msg_ = f"Router {socket_type} is not found. TAKE ACTION!!!"
                            configObject.masterlog.get_logger(f"update_socket_data_{self.socket_config_key}", "error")(msg_)
                            pass
                    
                    ##
                    router_last_ping = self.router_status_dict[socket_type].LAST_PING
                    time_diff = (dt_now - router_last_ping).total_seconds()
                    
                    ##
                    if socket_type == SocketPurpose.DATA_RECEIVER:
                        if time_diff > configObject.data_socket_timeout:
                            self.router_status_dict[socket_type].ROUTER_STATUS = SocketStatus.DEAD
                            
                            msg_ = f"Data Receiver Router is not responding. Last ping: {router_last_ping}. Changing status to DEAD"
                            configObject.masterlog.get_logger(f"update_socket_data_{self.socket_config_key}", "error")(msg_)
                    
                    elif socket_type == SocketPurpose.TRADES_RECEIVER:
                        if time_diff > configObject.signal_socket_timeout:
                            self.router_status_dict[socket_type].ROUTER_STATUS = SocketStatus.DEAD
                            
                            msg_ = f"Signal Receiver Router is not responding. Last ping: {router_last_ping}. Changing status to DEAD"
                            configObject.masterlog.get_logger(f"update_socket_data_{self.socket_config_key}", "error")(msg_)
                            
                    else:
                        raise ValueError(f"SocketPurpose {socket_type} is not found")
            
            except Exception as e:
                msg_ = f"Error in update_socket_data: {e}: {traceback.format_exc()}"
                configObject.masterlog.get_logger(f"update_socket_data_{self.socket_config_key}", "critical")(msg_)
        

    ##
    async def trades_recv_pinger(self):
        try:
            if self.get_socket_status(SocketPurpose.TRADES_RECEIVER) != SocketStatus.ACTIVE:
                msg_ = "Signal Broker Router not active"
                configObject.masterlog.get_logger(f"trades_receiver_{self.socket_config_key}", "error")(msg_)
            
            await self.trades_receiver_socket.send_multipart([b'PING'])
        
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Exception in trades_receiver_ping: {e} \n {tb_}"
            configObject.masterlog.get_logger(f"trades_receiver_{self.socket_config_key}", "error")(msg_)
    
    async def data_recv_pinger(self):
        """
        Send a PING to the Data Broker Router
        """
        
        try:
            if self.get_socket_status(SocketPurpose.DATA_RECEIVER) != SocketStatus.ACTIVE:
                msg_ = "Signal Broker Router not active"
                configObject.masterlog.get_logger(f"data_receiver_{self.socket_config_key}", "error")(msg_)
            
            await self.data_receiver.send_multipart([b'PING'])
        
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Exception in data_receiver_ping: {e} \n {tb_}"
            configObject.masterlog.get_logger(f"data_receiver_{self.socket_config_key}", "error")(msg_)

    
    async def request_data(self):
        try:
            msg_ = f"Requesting Data from Data Broker Router"
            configObject.masterlog.get_logger(f"data_receiver_{self.socket_config_key}", "info")(msg_)
            
            if self.get_socket_status(SocketPurpose.DATA_RECEIVER) != SocketStatus.ACTIVE:
                msg_ = "Data Receiver not active"
                configObject.masterlog.get_logger(f"data_receiver_{self.socket_config_key}", "error")(msg_)
                data_dict = await get_db_ohlcv(configObject.db_manager)
                await self.pub_data(MsgType.OHLCV, data_dict)
                return 
                
            ####
            msg_ = f"Requesting Data from Data Broker Router"
            configObject.masterlog.get_logger(f"data_receiver_{self.socket_config_key}", "info")(msg_)
            
            await self.data_receiver.send_multipart([b'ALL_OHLCV'])
        
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Exception in request_data: {e} \n {tb_}"
            configObject.masterlog.get_logger(f"data_receiver_{self.socket_config_key}", "error")(msg_)

    ##
    async def signal_ack_timer(self):
        try:
            send_order_info : SendOrderInfo
            key_ls = list(self.sent_trades_dict.keys())
            for key in key_ls:
                send_order_info = self.sent_trades_dict[key]
                if send_order_info.acked:
                    continue
                
                ##
                time_diff = (dt.datetime.utcnow() - send_order_info.sent_time).total_seconds()
                if time_diff > configObject.signal_ack_timeout:
                    msg_ = f"Signal not acknowledged. Resending signal. {send_order_info}"
                    configObject.masterlog.get_logger(f"signal_ack_timer_{self.socket_config_key}", "critical")(msg_)
                    if send_order_info.resend_count < configObject.signal_resend_limit:
                        await self.forward_trades(MsgType.SIGNAL, send_order_info.trading_params, source="signal_ack_timer")
                    
                    else:
                        msg_ = f"Signal not acknowledged. Resend limit reached. {send_order_info}"
                        configObject.masterlog.get_logger(f"signal_ack_timer_{self.socket_config_key}", "error")(msg_)
                        self.sent_trades_dict.pop(key)
        
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Exception in signal_ack_timer: {e} \n {tb_}"
            configObject.masterlog.get_logger(f"signal_ack_timer_{self.socket_config_key}", "error")(msg_)


