
import time
import asyncio
import copy
import traceback
import random
import signal

from config import configObject
from utils.sync_utils import connect_postgre
import quickfix as fix
from .fixapp.fix_client import TradingApplication
from .fixapp.fix_utils import generate_secret_key, is_script_running
from utils.zmq_server_schema import GetOrderDetailsRequestMsg, PlaceOrderRequestMsg, CancelOrderRequestMsg, MofifyOrderRequestMsg, CancelStallOrderRequestMsg
from shared_codes.utils.config_utils import get_current_branch


###
# class TradingClass(DataBentoInstStatus): ## DBN
class TradingClass:
    
    def __init__(self, load_staged_orders):
        
        """
        The `TradingClass` class represents a trading application that interacts with a PostgreSQL database,
        manages stall orders, and executes trading operations using either REST API or FIX Protocol.

        Attributes:
            db_conn (psycopg2.extensions.connection): Connection to the PostgreSQL database.
            db_cursor (psycopg2.extensions.cursor): Cursor for interacting with the database.
            stall_order_path (str): Path to the pickle file for storing and loading stall orders.
            t1 (threading.Thread): Background thread for managing stall orders.
            client: Trading client instance for executing orders.

        Methods:
            __init__(): Initializes the TradingClass instance.
            get_order_params(dict_): Determines order parameters based on the order type.
            get_data(): Fetches the latest data from the PostgreSQL database.
            dump_dict_to_pickle(dict_, file_name): Writes a dictionary to a pickle file.
            manage_orders(): Manages stall orders, places new orders, and cancels orders.
            cancel_stall_order_model(model): Cancels all stall orders associated with a specific model.
            run_stall_place_order(key, data_dict): Places a new stall order.
            place_order_checks(price, qty, model): Placeholder method for order placement checks.
            server_place_order(**kwargs): Places a new order either as a stall order or through the trading client.
            server_get_order_detail(order_id): Retrieves order details for a given order ID.
            mass_cancel_orders(**kwargs): Cancels all stall orders for a given symbol and side.
            server_cancel_order(order_id, model): Cancels a specific order, either stall order or through the trading client.
        """
        ##
        if get_current_branch() != "uat":
            is_script_running("fix_drop_copy.py")

        # super().__init__() # DBN
        self.load_staged_orders = load_staged_orders

        self.db_conn, self.db_cursor = connect_postgre(db_user='execution_engine')
        self.INSTRUMENT_STATUS_DICT = {}

        ##
        # msg_ = "DATABENTO INST STATUS CLIENT INITIALIZED"
        # configObject.masterlog.get_logger("trading_client", "info")(msg_)
        # self.dbn_start() ## DBN
        
        ##
        msg_ = "Using FIX PROTOCOL for trading"
        configObject.masterlog.get_logger("trading_client", "info")(msg_)

        self.client = TradingApplication(load_staged_orders=self.load_staged_orders)
        self.settings = fix.SessionSettings(configObject.fix_cfg_or)
        storeFactory = fix.FileStoreFactory(self.settings)
        logFactory = fix.FileLogFactory(self.settings)

        # Start the initiator with the provided settings
        self.initiator = fix.SocketInitiator(self.client, storeFactory, self.settings, logFactory)
        self.initiator.start()

        ## Sleeping for Receiving Logon and Reconcialiation
        print("Sleeping for 10 seconds")
        time.sleep(10)

        ## USR1 Signal Handler
        self.usr1_sig_ls = []
        # self.usr1_sig_ls.append(self.dbn_reconnect) ## DBN
        self.usr1_sig_ls.append(self.client.get_child_id_params)
        self.usr1_sig_ls.append(self.client.get_symbol_info)

        signal.signal(signal.SIGUSR1, self.usr1_signal_handler)


    def usr1_signal_handler(self, signum, frame):
        for func in self.usr1_sig_ls:
            func()

        ##
        self.client.UPDATE_SHM_QUEUE.put("USR1 Signal Received")

    def handle_shutdown_client(self):
        msg_ = "Shutting down FIX client"
        configObject.masterlog.get_logger("fix", "info")(msg_)
        
        ##
        self.client.KEEP_THREAD_RUNNING = False
        self.client.t1_exec.join()

        self.initiator.stop()

        ##
        msg_ = "Closing Databento client"
        configObject.masterlog.get_logger("trading_client", "info")(msg_)

        ## DBN
        # self.shutdown_dbn()

    def generate_client_order_id(self, signal_id, model):
        secret_key = generate_secret_key(4)
        str_signal_id = str(signal_id)[-7:]
        return f'{secret_key}_{str_signal_id}_{model}'
        
        
    def place_order_checks(self, price, qty, model):
        pass                
    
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

        # Generate a random sleep duration between 1 and 5 milliseconds
        sleep_duration = random.uniform(0.001, 0.005)
        time.sleep(sleep_duration)
        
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
        self.INSTRUMENT_STATUS_DICT = copy.deepcopy(self.DNB_INST_STATUS_DICT)

    async def cancel_stall_order(self, cancel_stall_order_obj: CancelStallOrderRequestMsg):
        ##
        msg_ = "Sending Stall Order Request"
        configObject.masterlog.get_logger("mass_cancel_orders", "info")(msg_)
        self.client.cancel_stall_orders(cancel_stall_order_obj)
        return 1

    async def modify_order(self, modify_order_obj: MofifyOrderRequestMsg):
        return await self.client.send_client_modify_order(modify_order_obj)
            
    async def server_cancel_order(self, cancel_order_obj: CancelOrderRequestMsg):
        model = cancel_order_obj.child_trading_model
        msg_ = "Sending Cancel Order Request: {}".format(cancel_order_obj.order_id)
        configObject.masterlog.get_logger(cancel_order_obj.child_trading_model, "info")(msg_)
        
        return await self.client.cancel_order(cancel_order_obj)


