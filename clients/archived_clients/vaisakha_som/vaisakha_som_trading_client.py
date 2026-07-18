
import time
import asyncio
import copy
import traceback
import random
import signal
import threading

from config import configObject
from utils.sync_utils import connect_postgre
from utils.zmq_server_schema import GetOrderDetailsRequestMsg, PlaceOrderRequestMsg, CancelOrderRequestMsg, MofifyOrderRequestMsg, CancelStallOrderRequestMsg
from shared_codes.utils.config_utils import get_current_branch
from .trading_app.trading_utils import generate_secret_key
from .trading_app.trading_client import TradingApplication

###
# class TradingClass(DataBentoInstStatus): ## DBN
class TradingClass:
    def __init__(self, load_staged_orders):
        self.load_staged_orders = load_staged_orders

        self.db_conn, self.db_cursor = connect_postgre(db_user='execution_engine')
        self.INSTRUMENT_STATUS_DICT = {}

        self.client = TradingApplication()

        ## Sleeping for Receiving Logon and Reconcialiation
        print("Sleeping for 5 seconds")
        time.sleep(5)

        ## USR1 Signal Handler
        self.usr1_sig_ls = []
        self.usr1_sig_ls.append(self.client.get_order_params)

        signal.signal(signal.SIGUSR1, self.usr1_signal_handler)


    def usr1_signal_handler(self, signum, frame):
        for func in self.usr1_sig_ls:
            func()

    def handle_shutdown_client(self):
        msg_ = "Shutting down WS client"
        configObject.masterlog.get_logger("treadfi_ws", "info")(msg_)

        try:
            ## Stop Grouping Thread
            msg_ = "Stopping Grouping Thread..."
            configObject.masterlog.get_logger("treadfi_ws", "info")(msg_)
            self.client.KEEP_GROUPING_THREAD_RUNNING = False
            self.client.grouping_thread.join()

            ## Handle shutdown of WS client
            msg_ = "Closing WebSocket connection..."
            configObject.masterlog.get_logger("treadfi_ws", "info")(msg_)
            self.client.ws_close()
            
            # Give websocket time to close gracefully
            import time
            time.sleep(1)
            
            msg_ = "Closing Redis connection..."
            configObject.masterlog.get_logger("treadfi_ws", "info")(msg_)
            self.client.close_redis_connection()
            
            msg_ = "Closing reconcile thread..."
            configObject.masterlog.get_logger("treadfi_ws", "info")(msg_)
            self.client.close_reconcile_thread()

            ## Closing aiohttp session with timeout
            msg_ = "Closing HTTP session..."
            configObject.masterlog.get_logger("treadfi_ws", "info")(msg_)
            self.client.close_session_sync(timeout=10.0)
            
            msg_ = "Client shutdown completed successfully"
            configObject.masterlog.get_logger("treadfi_ws", "info")(msg_)

            ##
            msg_ = "Closing DB writer thread..."
            configObject.masterlog.get_logger("treadfi_ws", "info")(msg_)
            self.client.db_writer_event.set()
            self.client.db_writer_thread.join()
            
        except Exception as e:
            msg_ = f"Error during client shutdown: {e}"
            configObject.masterlog.get_logger("treadfi_ws", "error")(msg_)
            import traceback
            tb = traceback.format_exc()
            msg_ = f"Shutdown error traceback:\n{tb}"
            configObject.masterlog.get_logger("treadfi_ws", "error")(msg_)
        
    def generate_client_order_id(self, signal_id, model):
        secret_key = generate_secret_key(4)
        str_signal_id = str(signal_id)[-7:]
        return f'{secret_key}_{str_signal_id}_{model}'          
    
    async def server_place_order(self, place_order_obj: PlaceOrderRequestMsg):
        """
        Asynchronously place an order.

        Args:
            **kwargs: Keyword arguments containing order details.

        Returns:
            str: Order ID of the placed order.
        """
        
        # self.place_order_checks(kwargs['current_price'], kwargs['qty'], kwargs['model'])
        child_trading_model = place_order_obj.order_params.child_trading_model
        signal_id = place_order_obj.order_params.signal_id
        client_order_id = self.generate_client_order_id(signal_id=signal_id, model=child_trading_model)
        
        msg_ = "Sending Place Order Request: {}".format(client_order_id)
        configObject.masterlog.get_logger("place_order", "info")(msg_)
        
        order_params_obj = place_order_obj.order_params
        results = await asyncio.gather(self.client.place_order(client_order_id=client_order_id , order_params_obj=order_params_obj))
        ord_id = results[0]

        ##
        msg_ = "Order PLACED: {}".format(client_order_id)
        configObject.masterlog.get_logger("place_order", "info")(msg_)

        return ord_id
    
    async def server_get_order_detail(self, get_order_status_obj: GetOrderDetailsRequestMsg):
        order_id = get_order_status_obj.order_id
        return await self.client.get_order_detail(order_id)
    
    def instrument_status(self):
        self.INSTRUMENT_STATUS_DICT = {}

    async def cancel_stall_order(self, cancel_stall_order_obj: CancelStallOrderRequestMsg):
        ##
        msg_ = "Invalid Function Call"
        configObject.masterlog.get_logger("mass_cancel_orders", "error")(msg_)
        pass

    async def modify_order(self, modify_order_obj: MofifyOrderRequestMsg):
        return await self.client.send_client_modify_order(modify_order_obj)
            
    async def server_cancel_order(self, cancel_order_obj: CancelOrderRequestMsg):
        model = cancel_order_obj.child_trading_model
        msg_ = "Sending Cancel Order Request: {}".format(cancel_order_obj.order_id)
        configObject.masterlog.get_logger(model, "info")(msg_)
        
        return await self.client.cancel_order(cancel_order_obj)



