

import sys
import time
import quickfix as fix
import signal
import asyncio
import traceback
import redis
from collections import OrderedDict
import datetime as dt
import os

from config import configObject
from shared_codes.utils.config_utils import connect_postgre

import warnings
warnings.filterwarnings("ignore")

"""
The code used to pass conformance testing in TT.
"""

class TradingApplication(fix.Application):
    def __init__(self):
        super().__init__()        

        self.ORDERS_DICT = {}  
        self.SYMBOL_INFO_DICT = {}
        self.redis_tx_log = "redis_or"

    
    def parse_fix_message(self, fix_message):
        
        try:
            ##
            print(fix_message.toString())
            

        except Exception as e:
            msg_ = "Error parsing fix message: {}".format(fix_message)
            msg_ += "\n {}".format(traceback.format_exc())
            
            configObject.masterlog.get_logger("fix", "critical")(msg_)
    
    def onLogon(self, sessionID):        
        print("\n\n\n", "-"*50, "\nLogged on to FIX\n\n")
        
        ##
        msg_ = "Logged on to FIX"
        configObject.masterlog.get_logger("fix", "info")(msg_)
        self.is_connected = True
    
    def toAdmin(self, message, sessionID):
        msg_type   = message.getHeader().getField(fix.MsgType().getField())
        if msg_type == fix.MsgType_Logon:
            password = str(os.environ.get("FIX_ORDER_ROUTING"))
            message.setField(fix.Password(password))
            message.setField(fix.ResetSeqNumFlag(True))  # Reset sequence numbers


    def onCreate(self, sessionID):
        self.sessionID = sessionID

    def onLogout(self, sessionID):
        msg_ = "Logged out of FIX"
        configObject.masterlog.get_logger("fix", "info")(msg_)
        self.is_connected = False
    
    def onLogon(self, sessionID):        
        print("\n\n\n", "-"*50, "\nLogged on to FIX\n\n")
        
        ##
        msg_ = "Logged on to FIX"
        configObject.masterlog.get_logger("fix", "info")(msg_)
    
    def toAdmin(self, message, sessionID):
        msg_type   = message.getHeader().getField(fix.MsgType().getField())
        if msg_type == fix.MsgType_Logon:
            password = str(os.environ.get("FIX_ORDER_ROUTING"))
            message.setField(fix.Password(password))
            message.setField(fix.ResetSeqNumFlag(True))  # Reset sequence numbers
    
    def fromAdmin(self, message, sessionID):
        pass
    
    def toApp(self, message, sessionID):
        self.parse_fix_message(message)
        pass
    
    def fromApp(self, message, sessionID):
        self.parse_fix_message(message)

    def get_new_trade_common_tags(self, client_order_id, side, symbol, qty, **kwargs):

        ##
        try:
            new_order = fix.Message()
            new_order.getHeader().setField(fix.MsgType(fix.MsgType_NewOrderSingle))

            new_order.setField(fix.Account(kwargs['account']))
            new_order.setField(fix.OnBehalfOfSubID(configObject.sub_account))
            new_order.setField(fix.ClOrdID(client_order_id))
            new_order.setField(fix.OrderQty(int(qty)))

            ##
            tt_instrument_id, underlying = self.SYMBOL_INFO_DICT[symbol]['tt_instrument_id'], self.SYMBOL_INFO_DICT[symbol]['underlying']

            msg_ = "TT Instrument ID: {}. Underlying: {}".format(tt_instrument_id, underlying)
            configObject.masterlog.get_logger(f"fix_{kwargs['model']}", "debug")(msg_)

            new_order.setField(fix.SecurityID(tt_instrument_id))
            new_order.setField(fix.StringField(22, '96'))
            new_order.setField(fix.Symbol(underlying))

            ##
            if side == "buy":            
                new_order.setField(fix.Side(fix.Side_BUY))

            elif side == "sell":
                new_order.setField(fix.Side(fix.Side_SELL))

            else:
                msg_ = "INVALID SIDE: {}".format(side)
                configObject.masterlog.get_logger(f"fix_{kwargs['model']}", "critical")(msg_)
                # import ipdb; ipdb.set_trace()
                # raise Exception("Invalid side")
            
            msg_ = "Side: {}".format(side)
            configObject.masterlog.get_logger(f"fix_{kwargs['model']}", "debug")(msg_)

            ##
            if "limit_price" in kwargs or "stop_price" in kwargs:
                if "limit_price" in kwargs:
                    msg_ = "Limit Price: {}".format(kwargs["limit_price"])
                    configObject.masterlog.get_logger(f"fix_{kwargs['model']}", "debug")(msg_)

                    new_order.setField(fix.OrdType(fix.OrdType_LIMIT))                    
                    new_order.setField(fix.Price(kwargs["limit_price"]))
                
                else:
                    msg_ = "Stop Price: {}".format(kwargs["stop_price"])
                    configObject.masterlog.get_logger(f"fix_{kwargs['model']}", "debug")(msg_)
                    
                    new_order.setField(fix.StopPx(kwargs["stop_price"]))
                    new_order.setField(fix.OrdType(fix.OrdType_STOP))

            ##
            return new_order

        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error creating new trade common tags: {}".format(kwargs)
            msg_ += "\n {}".format(tb)
            
            configObject.masterlog.get_logger(f"fix_{kwargs['model']}", "critical")(msg_)
            
            return "error"
    

    # def stop_order(self, side):
        
    #     str_ts = str(time.time_ns())[-10:] + "-LIMIT"

    #     new_order = fix.Message()
    #     new_order.getHeader().setField(fix.MsgType(fix.MsgType_NewOrderSingle))

    #     new_order.setField(fix.Account("AAggarwal UAT"))
    #     new_order.setField(fix.OnBehalfOfSubID("AAggarwal"))
    #     new_order.setField(fix.ClOrdID(str_ts))
    #     new_order.setField(fix.OrderQty(int(1)))

    #     ##
    #     new_order.setField(fix.SecurityID("2370200631916320024"))
    #     new_order.setField(fix.StringField(22, '96'))
    #     new_order.setField(fix.Symbol("NQ"))

    #     ##
    #     if side == "buy":            
    #         new_order.setField(fix.Side(fix.Side_BUY))

    #     elif side == "sell":
    #         new_order.setField(fix.Side(fix.Side_SELL))

    #     # if side == "buy":
    #     #     new_order.setField(fix.OrdType(fix.OrdType_LIMIT))                    
    #     #     new_order.setField(fix.Price(20078.0))
        
    #     # else:
    #     #     new_order.setField(fix.OrdType(fix.OrdType_LIMIT))                    
    #     #     new_order.setField(fix.Price(20090.0))
            
    #     if side == "buy":
    #         new_order.setField(fix.StopPx(20090.0))
    #         new_order.setField(fix.OrdType(fix.OrdType_STOP))
        
    #     else:
    #         new_order.setField(fix.StopPx(20080.0))
    #         new_order.setField(fix.OrdType(fix.OrdType_STOP))

    #     ##
    #     new_order.setField(fix.TimeInForce(fix.TimeInForce_GOOD_TILL_CANCEL))
    #     fix.Session.sendToTarget(new_order, self.sessionID)
    

    def stop_limit(self, side):
        
        str_ts = str(time.time_ns())[-10:] + "-LIMIT"

        new_order = fix.Message()
        new_order.getHeader().setField(fix.MsgType(fix.MsgType_NewOrderSingle))

        new_order.setField(fix.Account("AAggarwal UAT"))
        new_order.setField(fix.OnBehalfOfSubID("AAggarwal"))
        new_order.setField(fix.ClOrdID(str_ts))
        new_order.setField(fix.OrderQty(int(1)))

        ##
        new_order.setField(fix.SecurityID("2370200631916320024"))
        new_order.setField(fix.StringField(22, '96'))
        new_order.setField(fix.Symbol("NQ"))

        ##
        if side == "buy":            
            new_order.setField(fix.Side(fix.Side_BUY))

        elif side == "sell":
            new_order.setField(fix.Side(fix.Side_SELL))

        # if side == "buy":
        #     new_order.setField(fix.OrdType(fix.OrdType_LIMIT))                    
        #     new_order.setField(fix.Price(20078.0))
        
        # else:
        #     new_order.setField(fix.OrdType(fix.OrdType_LIMIT))                    
        #     new_order.setField(fix.Price(20090.0))
            
        if side == "buy":
            new_order.setField(fix.StopPx(20090.0))
            new_order.setField(fix.Price(20100.0))
            new_order.setField(fix.OrdType(fix.OrdType_STOP_LIMIT))
        
        else:
            new_order.setField(fix.StopPx(20080.0))
            new_order.setField(fix.Price(20070.0))  
            new_order.setField(fix.OrdType(fix.OrdType_STOP_LIMIT))

        ##
        new_order.setField(fix.TimeInForce(fix.TimeInForce_GOOD_TILL_CANCEL))
        fix.Session.sendToTarget(new_order, self.sessionID)
    

    def cancel_order(self, order_id):
        new_order = fix.Message()
        new_order.getHeader().setField(fix.MsgType(fix.MsgType_OrderCancelRequest))
        
        cancel_ord_id = f'{time.time_ns()}'[-12:]
        new_order.setField(fix.ClOrdID(cancel_ord_id))
        new_order.setField(fix.OrigClOrdID(order_id))        

        fix.Session.sendToTarget(new_order, self.sessionID)
        
    # def stop_order(self, **kwargs):
        
    #     ##
    #     new_order : fix.Message = self.get_new_trade_common_tags(**kwargs)
    #     new_order.setField(fix.TimeInForce(fix.TimeInForce_GOOD_TILL_CANCEL))

    #     msg_ = "Sending stop order"
    #     configObject.masterlog.get_logger(f"fix_{kwargs['model']}", "info")(msg_)

    #     fix.Session.sendToTarget(new_order, self.sessionID)

    ####
    def market_order(self, side="buy"):
                
        ##
        import time

        str_ts = str(time.time_ns())[-10:] + "-MARKET"

        new_order = fix.Message()
        new_order.getHeader().setField(fix.MsgType(fix.MsgType_NewOrderSingle))

        new_order.setField(fix.Account("AAggarwal UAT"))
        new_order.setField(fix.OnBehalfOfSubID("AAggarwal"))
        new_order.setField(fix.ClOrdID(str_ts))
        new_order.setField(fix.OrderQty(int(1)))

        ##
        new_order.setField(fix.SecurityID("2370200631916320024"))
        new_order.setField(fix.StringField(22, '96'))
        new_order.setField(fix.Symbol("NQ"))

        ##
        if side == "buy":            
            new_order.setField(fix.Side(fix.Side_BUY))

        elif side == "sell":
            new_order.setField(fix.Side(fix.Side_SELL))

        else:
             import ipdb; ipdb.set_trace()
            # import ipdb; ipdb.set_trace()
            # raise Exception("Invalid side")
        
        ##
        new_order.setField(fix.TimeInForce(fix.TimeInForce_IMMEDIATE_OR_CANCEL))
        new_order.setField(fix.StringField(40, fix.OrdType_MARKET))

        fix.Session.sendToTarget(new_order, self.sessionID)



    def reject(self, side="buy"):
                
        ##
        import time

        str_ts = str(time.time_ns())[-10:] + "-MARKET"

        new_order = fix.Message()
        new_order.getHeader().setField(fix.MsgType(fix.MsgType_NewOrderSingle))

        new_order.setField(fix.Account("AAggarwal UAT"))
        new_order.setField(fix.OnBehalfOfSubID("AAggarwal"))
        new_order.setField(fix.ClOrdID(str_ts))
        new_order.setField(fix.OrderQty(int(1)))

        ##
        new_order.setField(fix.SecurityID("2370320024"))
        new_order.setField(fix.StringField(22, '96'))
        new_order.setField(fix.Symbol("NQ"))

        ##
        if side == "buy":            
            new_order.setField(fix.Side(fix.Side_BUY))

        elif side == "sell":
            new_order.setField(fix.Side(fix.Side_SELL))

        else:
             import ipdb; ipdb.set_trace()
            # import ipdb; ipdb.set_trace()
            # raise Exception("Invalid side")
        
        ##
        new_order.setField(fix.TimeInForce(fix.TimeInForce_IMMEDIATE_OR_CANCEL))
        new_order.setField(fix.StringField(40, fix.OrdType_MARKET))

        fix.Session.sendToTarget(new_order, self.sessionID)


    def send_init_limit(self, price, qty):
        
        str_ts = str(time.time_ns())[-10:] + "-LIMIT"

        new_order = fix.Message()
        new_order.getHeader().setField(fix.MsgType(fix.MsgType_NewOrderSingle))

        new_order.setField(fix.Account("AAggarwal UAT"))
        new_order.setField(fix.OnBehalfOfSubID("AAggarwal"))
        new_order.setField(fix.ClOrdID(str_ts))
        new_order.setField(fix.OrderQty(int(qty)))

        ##
        new_order.setField(fix.SecurityID("2370200631916320024"))
        new_order.setField(fix.StringField(22, '96'))
        new_order.setField(fix.Symbol("NQ"))

        ##       
        new_order.setField(fix.Side(fix.Side_BUY))

        new_order.setField(fix.OrdType(fix.OrdType_LIMIT))                    
        new_order.setField(fix.Price(price))

        ##
        new_order.setField(fix.TimeInForce(fix.TimeInForce_GOOD_TILL_CANCEL))
        fix.Session.sendToTarget(new_order, self.sessionID)

    
    def modify_order(self, order_id, price, qty):
        new_order = fix.Message()
        new_order.getHeader().setField(fix.MsgType(fix.MsgType_OrderCancelReplaceRequest))
        
        cancel_ord_id = f'{time.time_ns()}'[-12:]
        new_order.setField(fix.ClOrdID(cancel_ord_id))
        new_order.setField(fix.OrigClOrdID(order_id))        

        new_order.setField(fix.OrderQty(int(qty)))
        new_order.setField(fix.Side(fix.Side_BUY))
        new_order.setField(fix.Account("AAggarwal UAT"))

        new_order.setField(fix.OrdType(fix.OrdType_LIMIT))                    
        new_order.setField(fix.Price(price))

        fix.Session.sendToTarget(new_order, self.sessionID)

    def twap_order(self):
        new_order = fix.Message()
        new_order.getHeader().setField(fix.MsgType(fix.MsgType_NewOrderSingle))

        str_ts = str(time.time_ns())[-10:] + "-TWAP"

        new_order.setField(fix.Account("AAggarwal UAT"))
        new_order.setField(fix.OnBehalfOfSubID("AAggarwal"))
        new_order.setField(fix.ClOrdID(str_ts))
        new_order.setField(fix.OrderQty(int(2)))

        ##
        new_order.setField(fix.SecurityID("2370200631916320024"))
        new_order.setField(fix.StringField(22, '96'))
        new_order.setField(fix.Symbol("NQ"))
        new_order.setField(fix.OrdType(fix.OrdType_LIMIT))
        new_order.setField(fix.Price(20088.0))
        
        ##       
        new_order.setField(fix.Side(fix.Side_BUY))
        new_order.setField(fix.StringField(16847, "TT_TWAP"))
        new_order.setField(fix.StringField(16848, "1"))
        new_order.setField(fix.StringField(16903, "1")) # Child TIF

        new_order.setField(fix.IntField(16944, int(10))) # Duration
        new_order.setField(fix.IntField(16945, 3)) # unit of duration. 3: seconds
        new_order.setField(fix.IntField(17008, 2)) # TWAPStyle: 2 Passive
        new_order.setField(fix.IntField(17007, 1)) # Max display qty


        fix.Session.sendToTarget(new_order, self.sessionID)        

    def handle_shutdown(self):
        ## send logout message
        msg_ = "Shutting down FIX"
        configObject.masterlog.get_logger("fix_logout", "info")(msg_)

        fix_msg = fix.Message()
        fix_msg.getHeader().setField(fix.MsgType(fix.MsgType_Logout))
        fix.Session.sendToTarget(fix_msg, self.sessionID)

        import sys; sys.exit(0)

if __name__ == "__main__":
    ##
    client = TradingApplication()
    settings = fix.SessionSettings("/home/ibispadmin/execution_engine/clients/phalguna_mangal/fixapp/fix_cfgs/fix_conf_or.cfg")
    storeFactory = fix.FileStoreFactory(settings)
    logFactory = fix.FileLogFactory(settings)    

    ##
    initiator = fix.SocketInitiator(client, storeFactory, settings, logFactory)
    initiator.start()
    
    import time; time.sleep(20)
    # client.market_order("buy")

    import ipdb; ipdb.set_trace()
    # client.twap_order()

    client.send_init_limit(20080.00, 1)
    
    client.handle_shutdown()

    client.modify_order("6422738485-LIMIT", 20075.0, 2)

    ##
    # client.limit_order("buy")
    # client.stop_order("buy")
    # client.stop_order("sell")

    # client.stop_limit("buy")
    # client.stop_limit("sell")

    ##

    
    # client.limit_order("sell")
    a = 1
    # client.market_order("sell")

    client.cancel_order("8345584904-LIMIT")

