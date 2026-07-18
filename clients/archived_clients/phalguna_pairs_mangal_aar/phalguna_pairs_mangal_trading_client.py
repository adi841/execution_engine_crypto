import time
import asyncio
import datetime as dt
import traceback
import random
from sortedcontainers import SortedDict

from config import configObject
from .phalguna_pairs_mangal_trading_app import phalgunaPairs_mangalApp
from .phalguna_pairs_mangal_utils import download_config


class TradingClass(phalgunaPairs_mangalApp):
    
    def __init__(self):
        
        config_path = "/home/ubuntu/execution_engine/clients/phalguna_pairs_mangal/phalguna_pairs_mangal_exec_tradefi_config.json"
        download_config(dump_path=config_path, config_type="execution")
        
        super().__init__(config_path = config_path)
        self.phalguna_start()

        # self.client = phalguna_mangalApp(config_path = config_path)
        # self.client.start()
        
        self.ORDER_TRACKING_DICT = SortedDict()
        self.TS_LS = []
        

    def add_ns_second(self, ts_ns, seconds):
        return ts_ns + (seconds * 1e9)
    
    def place_order_checks(self, **kwargs):
        pass
    
    
    def reset_order_tracking(self, tup):
        ## delete all the tuples except `tup` from self.TS_LS and self.ORDER_TRACKING_DICT
        all_ls = list(self.TS_LS)
        all_keys = list(self.ORDER_TRACKING_DICT.keys())
        
        ##
        msg_ = "Resetting Order Tracking: {}. ALL LIST: {} ALL DICT KEYS: {}".format(tup, all_ls, all_keys)
        configObject.masterlog.get_logger("get_sleep_time", "info")(msg_)
        
        try:            
            for k in all_ls:
                if k != tup:
                    self.TS_LS.remove(k)
                    self.ORDER_TRACKING_DICT.pop(k)

        except Exception as e:
            tb_log = traceback.format_exc()
            msg_ = "Error in reset_order_tracking: {} \n{}".format(e, tb_log)
            configObject.masterlog.get_logger("get_sleep_time", "error")(msg_)
            
            return 

    
    def get_sleep_time(self):
        
        ##
        curr_ns = time.time_ns()
        
        if not len(self.TS_LS) or curr_ns >= self.TS_LS[-1][-1]:
            end_ns = self.add_ns_second(curr_ns, configObject.order_timedelta)
            tup_ = (curr_ns, end_ns)
            
            self.TS_LS.append(tup_)
            self.ORDER_TRACKING_DICT[tup_] = self.ORDER_TRACKING_DICT.get(tup_, 0) + 1

            ##
            msg_ = "Adding new tuple: {}".format(tup_)
            configObject.masterlog.get_logger("get_sleep_time", "info")(msg_)
            
            self.reset_order_tracking(tup_)
            
            return 0        
        
        ##
        if curr_ns < self.TS_LS[-1][-1]:
            ## Check if the last tuple has reached the limit
            curr_limit = self.ORDER_TRACKING_DICT[self.TS_LS[-1]]
                        
            if curr_limit < configObject.max_timedelta_order:
                msg_ = "Limit NOT Reached: {} Current Limit: {}".format(self.TS_LS[-1], curr_limit)
                configObject.masterlog.get_logger("get_sleep_time", "info")(msg_)
                
                self.ORDER_TRACKING_DICT[self.TS_LS[-1]] = curr_limit + 1
                if curr_ns > self.TS_LS[-1][0]:
                    msg_ = "SLEEP: 0 current ns: {} TS_LS[-1][0]: {}".format(curr_ns, self.TS_LS[-1][0])
                    configObject.masterlog.get_logger("get_sleep_time", "info")(msg_)
                    
                    return 0
                
                elif curr_ns <= self.TS_LS[-1][0]:
                    sleep_time = (self.TS_LS[-1][0] - curr_ns) / 1e9
                    
                    msg_ = "SLEEP: {} current ns: {} TS_LS[-1][0]: {}".format(sleep_time, curr_ns, self.TS_LS[-1][0])
                    configObject.masterlog.get_logger("get_sleep_time", "info")(msg_)
                    
                    return (self.TS_LS[-1][0] - curr_ns) / 1e9
                
                
                else:
                    ALL_LS = list(self.TS_LS)
                    ALL_DICT = dict(self.ORDER_TRACKING_DICT)
                    
                    msg_ = "Error in get_sleep_time: {}: ALL LS: {} ALL DICT: {}".format(curr_ns, str(ALL_LS), str(ALL_DICT))
                    configObject.masterlog.get_logger("get_sleep_time", "error")(msg_)
                    return 3

            else:
                msg_ = "Limit Reached: {} Current Limit: {}".format(self.TS_LS[-1], curr_limit)
                configObject.masterlog.get_logger("get_sleep_time", "info")(msg_)
                
                end_ns = self.add_ns_second(self.TS_LS[-1][-1], configObject.order_timedelta)
                
                tup_ = (self.TS_LS[-1][-1], end_ns)
                
                self.TS_LS.append(tup_)
                self.ORDER_TRACKING_DICT[tup_] = self.ORDER_TRACKING_DICT.get(tup_, 0) + 1
                
                ##
                msg_ = "Adding new tuple: {}".format(tup_)
                configObject.masterlog.get_logger("get_sleep_time", "info")(msg_)
                
                return (self.TS_LS[-1][0] - curr_ns) / 1e9
        
        else:
            ALL_LS = list(self.TS_LS)
            ALL_DICT = dict(self.ORDER_TRACKING_DICT)
            
            msg_ = "Error in get_sleep_time: {}: ALL LS: {} ALL DICT: {}".format(curr_ns, str(ALL_LS), str(ALL_DICT))
            configObject.masterlog.get_logger("get_sleep_time", "error")(msg_)
            return 3


    async def server_place_order(self, **kwargs):
        """
        Asynchronously place an order.

        Args:
            **kwargs: Keyword arguments containing order details.

        Returns:
            str: Order ID of the placed order.
        """
        
        # self.place_order_checks(kwargs['current_price'], kwargs['size'], kwargs['model'])
        kwargs.pop('current_price')
        
        ##
        sleep_time = self.get_sleep_time()
        if sleep_time != 0:
            msg_ = "Sleeping for: {} seconds".format(sleep_time)
            configObject.masterlog.get_logger("place_order", "info")(msg_)
            
            await asyncio.sleep(sleep_time)
        
        ##    
        results = await asyncio.gather(self.phalguna_send_order(**kwargs))
        ord_id = results[0]

        ##
        msg_ = "Order PLACED: {}".format(ord_id)
        configObject.masterlog.get_logger("place_order", "info")(msg_)

        return ord_id    


    async def server_get_order_detail(self, order_id):
        return await self.phalguna_get_order_detail(order_id)


    async def mass_cancel_orders(self, **kwargs):
        
        ## TO be implemented
        try:
            msg_ = "Sending Mass Cancel Order Request for exchange: {}".format(kwargs['exchange'])
            configObject.masterlog.get_logger("mass_cancel_orders", "info")(msg_)
            
            req_id = self.REQ_ID + 1
            return await self.cancel_all_orders(req_id=req_id, exchange=kwargs['exchange'])
    
        except Exception as e:
            tb_log = traceback.format_exc()
            msg_ = "Error in mass cancelling orders: {} \n{}".format(e, tb_log)
            configObject.masterlog.get_logger("mass_cancel_orders", "error")(msg_)
            
            return {"error": str(e)}
    
    async def server_cancel_order(self, order_id, model):
        try:

            ##
            msg_ = "Sending Cancel Order Request: {}".format(order_id)
            configObject.masterlog.get_logger(model, "info")(msg_)

            return await self.phalguna_send_cancel_order(order_id, model)

        except Exception as e:
            tb_log = traceback.format_exc()
            msg_ = "Error in cancelling order: {} \n{}".format(e, tb_log)
            configObject.masterlog.get_logger(model, "error")(msg_)
            
            return {"error": str(e)}    


    ##
    def instrument_status(self):
        self.INSTRUMENT_STATUS_DICT = self.get_all_instrument_status()