
import asyncio
import aiohttp
import threading
import datetime as dt
from .trading_utils import round_decimal
import traceback
import time
import hjson
import os
import time
import requests
import copy

from config import configObject
from shared_codes.utils.config_utils import connect_postgre, get_s3_config
from shared_codes.utils.misc_utils import FixedSizeDict
from utils.zmq_server_schema import ResponseStatus, OrderStatusState, SideEnum, GetOrderDetailsResponseMsg, PlaceOrderResponseMsg, CancelOrderRequestMsg, TradeObjectStatus
from utils.zmq_server_schema import VaisakhaSomOrderMleg
from utils.zmq_server_schema import OrderType, OrderInfo, OrderExecType, CancelOrderResponseMsg, OrderInfoMleg

from .ws_client import TreadeFiWebsocket
from .trade_reconciler import TradeReconciler
from .grouping_orders import GroupingOrders
from .db_writer import DBWriter
from .pair_netting.runner import PairNettingRunner

RETRY_SECONDS = 60 # 1 minute
START_COOLOFF_TIME = 60 # 1 minutes
RETRY_LIMIT_BUFFER = 3 # Additional buffer for retry limit calculations

##
class TradingApplication(TreadeFiWebsocket, TradeReconciler, GroupingOrders, DBWriter):
    def __init__(self):
        super().__init__()

        
        self.static_dict_update_lock = threading.Lock()
        self.order_info_lock = threading.Lock()

        self.SYMBOL_INFO_DICT = {}
        self.ORDERS_DICT = {}  
        self.CLIENT_PARAMS = {}
        self.CHILD_PARENT_EXITS = FixedSizeDict(maxlen=100_000) # Checks if a child_order_id has a parent_order_id {child_order_id: bool}
        self.START_TIME = dt.datetime.now()

        self.get_symbol_info()
        self.get_child_id_params()
        self.get_order_params()
        
        max_timeout = max(configObject.request_timeout_config.values())
        self.DEFAULT_TIMEOUT = aiohttp.ClientTimeout(total=max_timeout)
        self._session = None  # Initialize session as None

        ##
        self.t1 = threading.Thread(target=self.start_ws)
        self.t1.daemon = True
        self.t1.start()

        ##
        self.reconcile_all_orders()
        self.start_reconcile_thread()

        ##
        # Pair-netting engine REPLACES the legacy place_grouping_orders netting (Step 9d). The
        # grouping thread now drives the runner's resolve loop; the legacy grouping_orders/
        # place_grouping_orders methods are left in the file but inactive.
        self.pn_runner = PairNettingRunner(self)
        self.grouping_thread = threading.Thread(target=self.pn_runner.run_loop)
        self.grouping_thread.daemon = True
        self.grouping_thread.start()

        ##
        self.db_writer_thread = threading.Thread(target=self.run_db_writer)
        self.db_writer_thread.daemon = True
        self.db_writer_thread.start()

    @property
    async def SESSION(self):
        """Lazy initialization of aiohttp.ClientSession

        Ensures that the cached ``_session`` is bound to **the currently running event
        loop** and is still open. If the cached session was created in a different
        (now–closed) loop or has already been closed, we safely dispose of it and
        create a fresh one bound to the active loop. This avoids ``RuntimeError:
        Event loop is closed`` when the session is reused from a new event-loop (for
        example when ``asyncio.run`` is invoked from a worker thread).
        """
        current_loop = asyncio.get_running_loop()

        # --------------------------------------------------------------------------------------------------
        # Re-initialise the session if:
        #   1. It does not exist
        #   2. It has been explicitly closed (``_session.closed``)
        #   3. The loop it was created with is closed **or** differs from ``current_loop``
        # --------------------------------------------------------------------------------------------------
        if self._session is None or self._session.closed or (getattr(self._session, "_loop", None) is not None and (getattr(self._session._loop, "is_closed", lambda: False)() or self._session._loop is not current_loop)):
            # Clean up existing session if needed
            if self._session is not None and not self._session.closed:
                try:
                    await self._session.close()
                except Exception:
                    pass  # Suppress any exception during cleanup – we'll create a new session anyway
            # Create a **new** ClientSession bound to the current loop
            self._session = aiohttp.ClientSession(headers=self.get_headers(), timeout=self.DEFAULT_TIMEOUT)
        return self._session

    async def close_session(self):
        """Close the aiohttp session if it exists"""
        if self._session is not None:
            try:
                # Add timeout for session close operation
                await asyncio.wait_for(self._session.close(), timeout=3.0)
                self._session = None
                msg_ = "Async session closed successfully"
                configObject.masterlog.get_logger("ws", "debug")(msg_)
            except asyncio.TimeoutError:
                msg_ = "Session close timed out, forcing cleanup"
                configObject.masterlog.get_logger("ws", "warning")(msg_)
                self._session = None
            except Exception as e:
                msg_ = f"Error during async session close: {e}"
                configObject.masterlog.get_logger("ws", "error")(msg_)
                self._session = None

    def close_session_sync(self, timeout: float = 5.0):
        """Synchronously close the aiohttp session, regardless of event-loop state.

        The method tries the following strategies in order:
        1. Use ``asyncio.get_running_loop`` if we are already inside an event-loop
           and schedule ``self.close_session`` in that loop.
        2. Re-use the default event-loop retrieved by ``asyncio.get_event_loop`` if
           it exists and is *not* running.
        3. As a last resort, spin up a **temporary** event-loop, run the coroutine
           to completion, and then close the loop.  This guarantees that the
           coroutine is always awaited so we never leak un-awaited coroutines or
           trigger ``RuntimeWarning: coroutine was never awaited``.
        """

        # ----------------------------------------------------------------------------------
        # Helper that actually runs the coroutine in *this* thread (blocking) and enforces
        # a timeout.
        # ----------------------------------------------------------------------------------
        def _run_with_loop(loop: asyncio.AbstractEventLoop):
            """Run ``self.close_session`` in the provided loop with timeout."""
            # If the loop is already running we must schedule the coroutine and wait via
            # ``run_coroutine_threadsafe``.  Otherwise we can run it directly.
            if loop.is_running():
                # Schedule coroutine in the running loop and wait for completion.
                future = asyncio.run_coroutine_threadsafe(self.close_session(), loop)
                future.result(timeout=timeout)
            else:
                # The loop is *not* running – we can run it directly.
                loop.run_until_complete(asyncio.wait_for(self.close_session(), timeout))

        try:
            try:
                # Strategy 1: Already inside a running loop? (works only from Python 3.7+)
                running_loop = asyncio.get_running_loop()
            except RuntimeError:
                running_loop = None

            if running_loop is not None:
                _run_with_loop(running_loop)
                return

            # Strategy 2: Re-use default loop if it exists and is *not* running.
            default_loop = asyncio.get_event_loop()
            if default_loop is not None and not default_loop.is_running():
                _run_with_loop(default_loop)
                return

            # Strategy 3: Fallback – create a temporary loop just for shutdown.
            temp_loop = asyncio.new_event_loop()
            try:
                _run_with_loop(temp_loop)
            finally:
                temp_loop.run_until_complete(temp_loop.shutdown_asyncgens())
                temp_loop.close()

            msg_ = "Session closed successfully via temporary loop"
            configObject.masterlog.get_logger("ws", "info")(msg_)

        except Exception as e:
            # Log and force cleanup.
            msg_ = f"Error closing session synchronously: {e}"
            configObject.masterlog.get_logger("ws", "error")(msg_)
            self._session = None

    def get_symbol_info(self):
        try:
            msg_ = "Getting symbol info"
            configObject.masterlog.get_logger("ws", "info")(msg_)
            
            conn, cursor = connect_postgre("execution_engine", direct_conn=True)

            ##
            query_ = "SELECT * FROM symbol_info;"
            cursor.execute(query_)

            ## Map Underlying to 
            symbol_info = cursor.fetchall()
            with self.static_dict_update_lock:
                for data in symbol_info:
                    tick_round = round_decimal(format(data['tick_size'], '.10f'))
                    oems_symbol = data["additional_info"]["oems_symbol"]
                    self.SYMBOL_INFO_DICT[data['underlying']] = {"oems_symbol": oems_symbol, "tick_size": data['tick_size'], "tick_round": tick_round, "exchange_symbol": data['exchange_symbol'], 
                                                                "min_order_size": data['min_order_size']}

            ##
            conn.close(); cursor.close()

        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error getting symbol info"
            msg_ += "\n {}".format(tb)
            
            configObject.masterlog.get_logger("ws", "critical")(msg_)

    def get_child_id_params(self):
        try:
            msg_ = "Getting child id params"
            configObject.masterlog.get_logger("ws", "info")(msg_)

            conn, cursor = connect_postgre("execution_engine", direct_conn=True)

            query_ = "SELECT parent_trading_model, child_trading_model FROM child_id_params;"
            cursor.execute(query_)

            self.child_parent_map = {}
            for data in cursor.fetchall():
                self.child_parent_map[data['child_trading_model']] = data['parent_trading_model']
            
            ## parent trading model parameters
            query_ = "SELECT parent_trading_model, model_parameters FROM submodel_parameters;"
            cursor.execute(query_)
            data = cursor.fetchall()
            self.parent_id_params = {}
            for d in data:
                self.parent_id_params[d['parent_trading_model']] = d['model_parameters']
            
            ##
            conn.close(); cursor.close()
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error getting child id params"
            msg_ += "\n {}".format(tb)
            
            configObject.masterlog.get_logger("ws", "critical")(msg_)
    
    def get_order_params(self):
        try:
            # get_s3_config is lru_cached; without this the SIGUSR1 reload re-parses the
            # stale boot-time payload instead of fetching the current S3 object.
            get_s3_config.cache_clear()
            hjson_data, _ = get_s3_config("magha_som_execution_params")
            with self.static_dict_update_lock:
                self.CLIENT_PARAMS = hjson.loads(hjson_data)
                self.mleg_params = self.CLIENT_PARAMS["mleg"]
                self.sleg_params = self.CLIENT_PARAMS["sleg"]
                grouping_order_params = self.CLIENT_PARAMS["grouping_order_params"]
            
            ##
            msg_ = "Order params: {}".format(self.CLIENT_PARAMS)
            configObject.masterlog.get_logger("ws", "info")(msg_)

            ##
            grouping_order_interval = grouping_order_params["grouping_order_interval"]
            grouping_order_offset = grouping_order_params["grouping_order_offset"]
            grouping_order_update_interval = grouping_order_params["order_update_interval"]

            self.update_grouping_params(grouping_order_interval=grouping_order_interval, grouping_order_offset=grouping_order_offset, grouping_order_update_interval=grouping_order_update_interval)
            

        except:
            tb = traceback.format_exc()
            msg_ = "Error getting order params"
            msg_ += "\n {}".format(tb)
            
            configObject.masterlog.get_logger("ws", "critical")(msg_)
        
    def get_exec_order_params(self, order_param_key: str):
        # mleg keys are pair names (always contain "_"); sleg keys are bare assets,
        # so the two keyspaces cannot collide.
        with self.static_dict_update_lock:
            if order_param_key in self.mleg_params:
                order_params = self.mleg_params[order_param_key]
            else:
                order_params = self.sleg_params[order_param_key]
        return order_params

    @staticmethod
    def sleg_param_key(symbol: str) -> str:
        # "BTC-USDT.PERP" -> "BTC" (sleg blocks are keyed by bare asset)
        return symbol.split("-")[0]

    def get_mleg_place_order_payload(self, symbol1, side1, qty1, symbol2, side2, qty2, order_param_key, account, order_id: str): # order_params_obj: VaisakhaSomOrderMleg
        order_params = self.get_exec_order_params(order_param_key)

        ##
        payload = {
            "duration": order_params["duration"],
            "engine_passiveness": order_params["engine_passiveness"],
            "schedule_discretion": order_params["schedule_discretion"],
            "strategy": "TWAP",
            "accounts": [account],
            "custom_order_id": order_id,
            "exposure_tolerance": order_params["exposure_tolerance"],
            "alpha_tilt": order_params["alpha_tilt"],
            "strategy_params": order_params["strategy_params"],
            "child_orders": [
                {
                    "pair": self.SYMBOL_INFO_DICT[symbol1]["oems_symbol"],
                    "side": "buy" if side1 == SideEnum.BUY else "sell",
                    "base_asset_qty": qty1,
                    # "pos_side": "long" if order_params_obj.side1 == SideEnum.BUY else "short",
                },
                {
                    "pair": self.SYMBOL_INFO_DICT[symbol2]["oems_symbol"],
                    "side": "buy" if side2 == SideEnum.BUY else "sell",
                    "base_asset_qty": qty2,
                    # "pos_side": "long" if order_params_obj.side2 == SideEnum.BUY else "short",
                }
            ]
        }

        ##
        self.dump_lv_order(order_id=order_id, status=0)
        return payload

    def place_all_mleg_batch_order(self, order_params_ls: list):
        msg_ = "Sending all mleg orders: {}".format(order_params_ls)
        configObject.masterlog.get_logger("all_place_orders", "info")(msg_)

        max_retry_limit = configObject.max_retry_config["place_order"]["max_retry"]
        batch_payload = {"multi_orders": order_params_ls}
        headers = self.get_headers()
        for retry_cnt in range(max_retry_limit):
            msg_ = f"Sending all mleg orders: {retry_cnt}"
            configObject.masterlog.get_logger("all_place_orders", "info")(msg_)
            
            try:
                response = requests.post(f"{configObject.base_rest_url}/api/batch_multi_order/", json=batch_payload, headers=headers, timeout=120)
                if response.status_code in [200, 201, 202]:
                    msg_ = "All mleg orders sent"
                    configObject.masterlog.get_logger("all_place_orders", "info")(msg_)

                    ##
                    json_response = response.json()
                    errors = json_response.get("errors", [])
                    accepted = json_response.get("accepted", [])

                    msg_ = f"Raw Response: {json_response} \n Accepted mleg orders: {accepted}"
                    configObject.masterlog.get_logger("all_place_orders", "info")(msg_)

                    msg_ = f"Failed to send some mleg orders: {len(errors)}"
                    configObject.masterlog.get_logger("all_place_orders", "info")(msg_)
                    if errors:
                        msg_ = f"Failed to send some mleg orders: {errors}. Retrying..."
                        configObject.masterlog.get_logger("all_place_orders", "critical")(msg_)
                        continue
                    
                    ##
                    return True
                
                else:
                    msg_ = f"Error sending all mleg orders: {response.status_code}. Retrying..."
                    configObject.masterlog.get_logger("all_place_orders", "critical")(msg_)
                    time.sleep(30)
                    continue
            except:
                tb = traceback.format_exc()
                msg_ = "Error sending all mleg orders"
                msg_ += "\n {}".format(tb)
                configObject.masterlog.get_logger("all_place_orders", "critical")(msg_)


    async def send_mleg_order(self, symbol1, side1, qty1, symbol2, side2, qty2, order_param_key, account, order_id: str, logger_name: str):
        msg_ = "Sending mleg order: {}".format(order_id)
        configObject.masterlog.get_logger(f"ws_{logger_name}", "info")(msg_)
        configObject.masterlog.get_logger(f"all_place_orders", "info")(msg_)
        
        timeout = aiohttp.ClientTimeout(total=configObject.request_timeout_config["place_order"])
        payload = self.get_mleg_place_order_payload(symbol1=symbol1, side1=side1, qty1=qty1, symbol2=symbol2, side2=side2, qty2=qty2, order_param_key=order_param_key, account=account, order_id=order_id)
        session = await self.SESSION
        async with session.post(f"{configObject.base_rest_url}/api/multi_orders/", json=payload, timeout=timeout) as response:
            ##
            status = response.status
            json_response = await response.json()

            if status in [200, 201]:
                msg_ = "Mleg order sent"
                msg_ += "\n {}".format(json_response)
                configObject.masterlog.get_logger(f"ws_{logger_name}", "info")(msg_)
            
            else:
                msg_ = f"Error sending mleg order: symbol1:{symbol1}, side1:{side1}, qty1:{qty1}, symbol2:{symbol2}, side2:{side2}, qty2:{qty2}, order_param_key:{order_param_key}, account:{account}, order_id:{order_id}"
                msg_ += "\n {}".format(json_response)
                configObject.masterlog.get_logger(f"ws_{logger_name}", "error")(msg_)
    

    def get_init_mleg_order_info(self, order_id: str, order_params_obj: VaisakhaSomOrderMleg):
        order_info = OrderInfoMleg(
            order_id=order_id,
            trd_obj_status=TradeObjectStatus.OPEN,
            raw_order_status=OrderStatusState.OPEN,
            exec_type=OrderExecType.OPEN,
            updated_time=dt.datetime.now(),
            sent_qty1=order_params_obj.qty1,
            sent_qty2=order_params_obj.qty2,
            executed_qty1=0,
            executed_qty2=0,
            avg_price1=0,
            avg_price2=0,
            remaining_qty1=order_params_obj.qty1,
            remaining_qty2=order_params_obj.qty2,
            fees1=0,
            fees2=0,
            side1=order_params_obj.side1,
            raw_data={}
        )

        ##
        self.dump_order_info_mleg(order_info)

        return order_info

    def get_init_sleg_order_info(self, order_id: str, order_params_obj):
        qty = float(order_params_obj.qty)
        order_info = OrderInfo(
            order_id=order_id,
            trd_obj_status=TradeObjectStatus.OPEN,
            raw_order_status=OrderStatusState.OPEN,
            exec_type=OrderExecType.OPEN,
            updated_time=dt.datetime.now(),
            sent_qty=qty,
            executed_qty=0,
            avg_price=0,
            remaining_qty=qty,
            side=order_params_obj.side,
            raw_data={},
            fees=0,
        )

        ##
        self.dump_order_info_sleg(order_info)

        return order_info

    def get_sleg_place_order_payload(self, symbol, side, qty, order_param_key, account, order_id: str):
        with self.static_dict_update_lock:
            order_params = self.sleg_params[order_param_key]

        ##
        payload = {
            "duration": order_params["duration"],
            "engine_passiveness": order_params["engine_passiveness"],
            # venue rejects schedule_discretion below 0.02 with HTTP 422
            "schedule_discretion": max(0.02, order_params["schedule_discretion"]),
            "strategy": "TWAP",
            "accounts": [account],
            "custom_order_id": order_id,
            "exposure_tolerance": order_params["exposure_tolerance"],
            "alpha_tilt": order_params["alpha_tilt"],
            "strategy_params": order_params["strategy_params"],
            "child_orders": [
                {
                    "pair": self.SYMBOL_INFO_DICT[symbol]["oems_symbol"],
                    "side": "buy" if side == SideEnum.BUY else "sell",
                    "base_asset_qty": qty,
                }
            ]
        }

        ##
        self.dump_lv_order(order_id=order_id, status=0)
        return payload

    async def place_order(self, client_order_id: str, order_params_obj: VaisakhaSomOrderMleg, retry_cnt: int=0):
        sent_time = time.time()
        order_id = client_order_id
        try:
            model = order_params_obj.child_trading_model
        
        except:
            model = 9999

        try:
            ##
            order_type = order_params_obj.order_type
            if order_type in [OrderType.PAIRS_INIT_EXEC_1, OrderType.PAIRS_PFT_TAKE_1, OrderType.PAIRS_STOP_LOSS_1]:
                msg_ = "Placing Pairs order: {}".format(order_params_obj)
                configObject.masterlog.get_logger(f"ws_{model}", "info")(msg_)
                
                self.dump_place_order_info(order_id=order_id, place_order_info=order_params_obj)

                self.place_order_queue.put((order_params_obj, client_order_id))
                reply_msg = PlaceOrderResponseMsg(status=ResponseStatus.SUCCESS, order_id=order_id, child_trading_model=model)
                mleg_order_info = self.get_init_mleg_order_info(order_id, order_params_obj)
                self.update_get_order_info(order_id, order_info=mleg_order_info, type_="update")
                return reply_msg

                # await self.send_mleg_order(order_params_obj, client_order_id, model)

            elif order_type == OrderType.SA_INIT_EXEC_1:
                msg_ = "Placing single-asset order: {}".format(order_params_obj)
                configObject.masterlog.get_logger(f"ws_{model}", "info")(msg_)

                symbol = order_params_obj.symbol
                if symbol not in self.SYMBOL_INFO_DICT or float(order_params_obj.qty) <= 0:
                    msg_ = f"INVALID SINGLE-ASSET ORDER: symbol={symbol}, qty={order_params_obj.qty}"
                    configObject.masterlog.get_logger(f"ws_{model}", "critical")(msg_)
                    return PlaceOrderResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, child_trading_model=model)

                # detect_order_timeout resolves duration through get_exec_order_params(order_key)
                if getattr(order_params_obj, "order_key", None) is None:
                    order_params_obj.order_key = self.sleg_param_key(symbol)
                self.dump_place_order_info(order_id=order_id, place_order_info=order_params_obj)

                self.place_order_queue.put((order_params_obj, client_order_id))
                reply_msg = PlaceOrderResponseMsg(status=ResponseStatus.SUCCESS, order_id=order_id, child_trading_model=model)
                sleg_order_info = self.get_init_sleg_order_info(order_id, order_params_obj)
                self.update_get_order_info(order_id, order_info=sleg_order_info, type_="update")
                return reply_msg

            else:
                msg_ = "INVALID ORDER TYPE: {}".format(order_type)
                configObject.masterlog.get_logger(f"ws_{order_params_obj.child_trading_model}", "critical")(msg_)
                
                reply_msg = PlaceOrderResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, child_trading_model=model)
                return reply_msg
        
        # Handle timeout error from aiohttp
        except aiohttp.ClientTimeout as e:
            msg_ = "Connection timeout error: {}".format(e)
            configObject.masterlog.get_logger(f"ws_{model}", "critical")(msg_)

            reply_msg = PlaceOrderResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, child_trading_model=model)
            return reply_msg
        
        except aiohttp.ConnectionTimeoutError as e:
            msg_ = "Connection timeout error: {}".format(e)
            configObject.masterlog.get_logger(f"ws_{model}", "critical")(msg_)

            reply_msg = PlaceOrderResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, child_trading_model=model)
            return reply_msg
                
        except:
            tb = traceback.format_exc()
            msg_ = "Error placing order: {}".format(order_params_obj)
            msg_ += "\n {}".format(tb)
            
            configObject.masterlog.get_logger(f"ws_{model}", "critical")(msg_)

            reply_msg = PlaceOrderResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, child_trading_model=model)

            return reply_msg
        
        ##
        await asyncio.sleep(configObject.sleep_fast)
        try:
            while True:
                order_info = self.get_ws_order_info(order_id)
                if (order_info is not None) and (order_info.raw_order_status in [OrderStatusState.OPEN, OrderStatusState.CLOSED]):
                    reply_msg = PlaceOrderResponseMsg(status=ResponseStatus.SUCCESS, order_id=order_id, child_trading_model=model)
                    return reply_msg

                ##
                if time.time() - sent_time > configObject.request_timeout_config["place_order"]:
                    msg_ = "Order timeout: {}".format(order_id)
                    configObject.masterlog.get_logger(f"ws_{model}", "critical")(msg_)

                    reply_msg = PlaceOrderResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, child_trading_model=model)
                    return reply_msg
                
                ##
                if time.time() - sent_time > configObject.sleep_slow:
                    await self.get_async_order_status_rest([order_id])
                
                ##
                await asyncio.sleep(configObject.sleep_medium)
                msg_ = "Waiting for order to be Placed"
                configObject.masterlog.get_logger(f"ws_{model}", "debug")(msg_)
        
        except:
            tb = traceback.format_exc()
            msg_ = "Error placing order: "
            msg_ += "\n {}".format(tb)
            configObject.masterlog.get_logger(f"ws_{model}", "critical")(msg_)
            return PlaceOrderResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, child_trading_model=model)

    def get_sync_order_detail(self, order_id):
        """Get order detail synchronously, handling both running and non-running event loops."""
        try:
            loop = asyncio.get_running_loop()
            # If there's a running loop, schedule the coroutine and wait for completion
            future = asyncio.run_coroutine_threadsafe(self.get_order_detail(order_id), loop)
            return future.result(timeout=30)  # 30 second timeout
        except RuntimeError:
            # No running loop, safe to use asyncio.run()
            return asyncio.run(self.get_order_detail(order_id))

    ##
    async def send_client_modify_order(self, *args, **kwargs):
        pass

    def get_order_sent_time(self, order_id):
        order_sent_time_dict = self.load_place_order_info(order_id, "order_sent_time")
        if order_sent_time_dict is not None:
            return dt.datetime.fromisoformat(order_sent_time_dict["order_sent_time"])
        return None

    def update_order_info_to_error_state(self, order_info):
        order_info_error = copy.deepcopy(order_info)
        order_info_error.trd_obj_status = TradeObjectStatus.ERROR
        order_info_error.raw_order_status = OrderStatusState.ERROR
        order_info_error.exec_type = OrderExecType.ERROR
        return order_info_error


    def detect_order_timeout(self, order_info, order_id):
        if (order_info.trd_obj_status == TradeObjectStatus.OPEN):
            order_sent_time = self.get_order_sent_time(order_id)
            order_key = self.load_place_order_info(order_id, "order_key")
            if not order_key or not order_key.get("order_key"):
                return False   # place-order info expired/absent (24h TTL) -- cannot judge timeout
            try:
                order_params = self.get_exec_order_params(order_key["order_key"])
            except Exception:
                return False   # unknown/typo order_key (E4) -- no exec params to judge against
            if order_params and order_sent_time:
                order_duration = order_params["duration"]
                time_diff = (dt.datetime.now() - order_sent_time).total_seconds()
                retry_interval = configObject.max_retry_config["place_order"]["retry_interval"]
                retry_limit = configObject.max_retry_config["place_order"]["max_retry"]
                time_thresh = order_duration + (retry_interval*(retry_limit+RETRY_LIMIT_BUFFER))
                if time_diff > time_thresh:
                    msg_ = f"[ORDER GROUPING TIMEOUT] Child order '{order_id}' is still in open state. Manually verify order status"
                    configObject.masterlog.get_logger("order_grouping_timeout", "critical")(msg_)
                    return True

        return False


    async def get_order_detail(self, order_id):
        msg_ = "Getting order detail for {}".format(order_id)
        configObject.masterlog.get_logger("get_order_detail", "debug")(msg_)
        
        try:
            cool_off_period_check = (dt.datetime.now() - self.START_TIME).total_seconds() > START_COOLOFF_TIME
            order_info = self.update_get_order_info(order_id, type_="get")
            if order_info is not None:
                ## Get parent_id, place_order_time
                if order_info.trd_obj_status == TradeObjectStatus.OPEN and self.CHILD_PARENT_EXITS.get(order_id, False) == False:
                    order_sent_time = self.get_order_sent_time(order_id)
                    grouping_order_info = self.get_grouping_order_info()
                    parent_order_id = self.load_child_parent_order_id(order_id)
                    if parent_order_id is not None:
                        self.CHILD_PARENT_EXITS[order_id] = True

                    if (order_sent_time is not None) and (parent_order_id is None): # Convert isoformat to datetime
                        time_diff = (dt.datetime.now() - order_sent_time).total_seconds()

                        if time_diff > ((2*grouping_order_info.grouping_order_interval) + grouping_order_info.grouping_order_update_interval):
                            msg_ = f"[ORDER GROUPING TIMEOUT] Child order '{order_id}' failed to be assigned to parent order. Manually verify order status"
                            configObject.masterlog.get_logger("order_grouping_timeout", "critical")(msg_)

                            if cool_off_period_check:
                                ## Updating order info
                                order_info_error = self.update_order_info_to_error_state(order_info)
                                reply = GetOrderDetailsResponseMsg(status=ResponseStatus.SUCCESS, order_id=order_id, order_info=order_info_error)
                                return reply

                ##
                if (order_info.trd_obj_status == TradeObjectStatus.OPEN):
                    if self.detect_order_timeout(order_info, order_id):
                        if cool_off_period_check:
                            ## Updating order info
                            order_info_error = self.update_order_info_to_error_state(order_info)
                            reply = GetOrderDetailsResponseMsg(status=ResponseStatus.SUCCESS, order_id=order_id, order_info=order_info_error)
                            return reply


                reply = GetOrderDetailsResponseMsg(status=ResponseStatus.SUCCESS, order_id=order_id, order_info=order_info)
                return reply
            
            else:
                order_info = self.load_order_info_mleg(order_id) or self.load_order_info_sleg(order_id)
                if order_info is not None:
                    self.update_get_order_info(order_id, order_info=order_info, type_="update")
                    reply = GetOrderDetailsResponseMsg(status=ResponseStatus.SUCCESS, order_id=order_id, order_info=order_info)
                    return reply
                
                else:
                    reply = GetOrderDetailsResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, order_info=None)
                    return reply
        
        except:
            tb = traceback.format_exc()
            msg_ = "Error getting order detail for {}".format(order_id)
            msg_ += "\n {}".format(tb)
            configObject.masterlog.get_logger("get_order_detail", "critical")(msg_)
            return GetOrderDetailsResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, order_info=None)

        ##
        try:
            init_time = time.time()
            while True:
                order_info = self.get_ws_order_info(order_id)
                if order_info is not None:
                    reply = GetOrderDetailsResponseMsg(status=ResponseStatus.SUCCESS, order_id=order_id, order_info=order_info)
                    return reply

                ##
                await self.get_async_order_status_rest([order_id])
                await asyncio.sleep(configObject.sleep_fast)
                if time.time() - init_time > configObject.request_timeout_config['get_order_detail']:
                    msg_ = "Order Not found"
                    configObject.masterlog.get_logger("get_order_detail", "critical")(msg_)
                    
                    reply = GetOrderDetailsResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, order_info=None)
                    return reply
        
        except:
            tb = traceback.format_exc()
            msg_ = "Error getting order detail for {}".format(order_id)
            msg_ += "\n {}".format(tb)
            configObject.masterlog.get_logger("get_order_detail", "critical")(msg_)
            return GetOrderDetailsResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, order_info=None)

    def get_cancel_order_obj(self, obj: OrderInfo):
        cancel_obj = CancelOrderResponseMsg(status=ResponseStatus.SUCCESS, order_id=obj.order_id, order_info=obj)
        return cancel_obj

    async def send_cancel_order(self, order_id: list):
        assert isinstance(order_id, list), "order_id must be a list"
        
        timeout = aiohttp.ClientTimeout(total=configObject.request_timeout_config["cancel_order"])
        session = await self.SESSION
        payload = {
            "custom_order_ids": order_id
        }

        msg_ = "Cancelling order: {}".format(order_id)
        configObject.masterlog.get_logger("ws", "debug")(msg_)
        # Removed interactive debugger and send payload as JSON in request body
        async with session.post(f"{configObject.base_rest_url}/api/cancel_multi_orders/", json=payload, timeout=timeout) as response:
            status = response.status
            json_response = await response.json()
            
            if status in [200, 201]:
                msg_ = "Cancel order sent"
                msg_ += "\n {}".format(json_response)
                configObject.masterlog.get_logger("ws", "info")(msg_)
            else:
                msg_ = "Error cancelling order: {}".format(order_id)
                msg_ += "\n {}".format(json_response)
                configObject.masterlog.get_logger("ws", "error")(msg_)


    async def cancel_order(self, cancel_order_obj: CancelOrderRequestMsg):
        order_id = cancel_order_obj.order_id
        model = cancel_order_obj.child_trading_model
        init_time = time.time()

        ##
        order_info = await self.get_order_detail(order_id)
        if order_info is not None:
            if order_info.raw_order_status in [OrderStatusState.CANCELLED, OrderStatusState.CLOSED]:
                reply = self.get_cancel_order_obj(order_info)
                return reply
        
        else:
            await asyncio.sleep(configObject.sleep_slow)
            return CancelOrderResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, order_info=None, retry_seconds=RETRY_SECONDS)
            
        ##
        try:
            ## Send cancel order request
            await self.send_cancel_order([order_id])
            while True:
                await asyncio.sleep(configObject.sleep_medium)

                order_info = self.get_ws_order_info(order_id)
                if order_info is not None:
                    if order_info.raw_order_status in [OrderStatusState.CANCELLED, OrderStatusState.CLOSED]:
                        reply = self.get_cancel_order_obj(order_info)
                        return reply

                ## Check order status
                if time.time() - init_time > configObject.request_timeout_config['cancel_order']:
                    msg_ = "Order not cancelled: {}".format(order_id)
                    configObject.masterlog.get_logger(f"ws_{model}", "critical")(msg_)

                    reply = CancelOrderResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, order_info=None)
                    return reply
        
        except:
            tb = traceback.format_exc()
            msg_ = "Error cancelling order: {}".format(order_id)
            msg_ += "\n {}".format(tb)
            configObject.masterlog.get_logger(f"ws_{model}", "critical")(msg_)

            reply = CancelOrderResponseMsg(status=ResponseStatus.FAILED, order_id=order_id, order_info=None)
            return reply
            




