
import zmq
import zmq.asyncio
import datetime as dt
import traceback

from shared_codes.utils.trading_timers_async import PeriodicTimerAsync, TradingTimerAsync
from socket_manager.base import Base
from config.config_read import configObject

"""
This class will have all the trading timer functions and initializations
"""


class WorkerTradingTimers(Base, TradingTimerAsync):
    
    def __init__(self, socket_config_key: str):
        super().__init__(socket_config_key)
        TradingTimerAsync.__init__(self)
        
        start_time = dt.datetime.now().replace(second=0, microsecond=0) + dt.timedelta(seconds=60)
        
        ##
        timer_coroutine_cleanup = PeriodicTimerAsync(sec_timedelta=302, callback=self.coroutine_cleanup, start_time=start_time)
        self.add_timer(timer_coroutine_cleanup)
        
        # 
        timer_heartbeat_data = PeriodicTimerAsync(sec_timedelta=60, callback=self.trades_coroutine_cleanup, start_time=start_time)
        self.add_timer(timer_heartbeat_data)


    async def trades_coroutine_cleanup(self):
        try:
            key_ls = [x for x in self.trades_exec_coroutine_dict.keys()]
            for key in key_ls:
                if self.trades_exec_coroutine_dict[key]['task'].done():
                    # msg_ = f"Coroutine Done: {self.trades_exec_coroutine_dict[key]}"
                    # configObject.masterlog.get_logger("coroutine_cleanup_worker", "info")(msg_)
                    del self.trades_exec_coroutine_dict[key]
                    continue
        
        except Exception as e:
            msg_ = f"Exception in trades_coroutine_cleanup: {e} \n {traceback.format_exc()}"
            configObject.masterlog.get_logger("coroutine_cleanup_worker", "error")(msg_)