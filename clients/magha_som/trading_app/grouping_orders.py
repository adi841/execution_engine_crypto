

from abc import ABC, abstractmethod
from queue import Queue
import asyncio
import time
import math
import datetime as dt
import traceback
from typing import List, Tuple
import copy
import threading
import pandas as pd
from collections import namedtuple

from config import configObject
from .redis_base import RedisBase
from .base import Base, PairOrderInfo
from utils.zmq_server_schema import OrderStatusState, SideEnum, TradeObjectStatus, VaisakhaSomOrderMleg, OrderExecType, OrderInfoMleg
from .trading_utils import place_order_checks, generate_secret_key, ClientOrderInfoMleg, MlegGroupingOrderInfo, ParentOrderRetryTracker, ChildOrderExecution
# from utils.sync_utils import dump_dust_orders
from .db_write_types import WriteTypeDB, DustOrderInfo, ExecReportGroupingInfo
from data.binance_data.ws_utils import DbnShmDataHandler

GroupingOrderParams = namedtuple("GroupingOrderParams", ["grouping_order_interval", "grouping_order_offset", "grouping_order_update_interval"])
class GroupingOrders(RedisBase, Base, ABC):
    
    def __init__(self):
        super().__init__()

        self.KEEP_GROUPING_THREAD_RUNNING = True
        self.CHILD_ORDER_INFO_DICT = {} # Client Order ID -> Client Order Info
        self.CHILD_PARENT_ORDER_MAP = {} # Redis
        self.PARENT_CHILD_ORDER_MAP = {} # Parent Order ID -> List of Child Order IDs
        self.PARENT_ORDER_RETRY_TRACKER = {}
        self.CLIENT_ORDER_ID_INFO = {} # ClientOrderId:OrderInfoMleg Maintains the info for each client order id. Like filled qty, status, etc

        ##
        self.place_order_queue = Queue()
        self.grouping_order_interval = None
        self.grouping_order_offset = None
        self.grouping_order_update_interval = None

        self.lock_grouping_order_info = threading.Lock()

        ##
        self.__dbn_ba_shm_reader = DbnShmDataHandler(name=configObject.shm_l2_trade_parameters["name"], num_instruments=configObject.shm_l2_trade_parameters["num_instruments"], 
                        num_levels=configObject.shm_l2_trade_parameters["num_levels"], create=False, force_create=False,  config_object=configObject, logger_name="shm_ba_data_reader", 
                        track=False, price_exponent=configObject.shm_l2_trade_price_exponent)


        self.load_init_data()

    def load_init_data(self):
        self.CHILD_ORDER_INFO_DICT = self.load_all_child_order_info_mlegs()
        self.CHILD_PARENT_ORDER_MAP = self.load_all_child_parent_mappings()
        self.PARENT_CHILD_ORDER_MAP = self.load_all_parent_children_mappings()
        self.PARENT_ORDER_RETRY_TRACKER = self.load_all_parent_order_retry_trackers()

    # A dead/stalled SHM writer keeps serving the LAST book (H1 live finding, 2026-07-02): the
    # snapshot stays readable but its row_timestamp ages. Do NOT block resolves on staleness --
    # alert CRITICAL so the operator can restart the feed (per user decision, threshold 60s).
    PN_STALE_BBO_ALERT_S = 60
    _PN_STALE_ALERT_EVERY_S = 30            # per-symbol alert rate limit

    def pn_bbo(self, symbol):
        """Public best (bid, ask) accessor for the pair-netting engine's SHM reader.

        Returns descaled (bid, ask) floats, or None if no consistent snapshot is available. Defined
        here so the pair_netting live adapter can read the SHM reader without reaching into the
        name-mangled ``__dbn_ba_shm_reader``. Emits a CRITICAL alert (but still returns the book)
        when the snapshot is older than PN_STALE_BBO_ALERT_S.
        """
        snap = self.__dbn_ba_shm_reader.get_bid_ask_snapshot(symbol)
        if snap is None or not snap.bids or not snap.asks:
            return None
        try:
            age_s = time.time() - snap.row_timestamp / 1e9          # row_timestamp is epoch-ns
            if 0 < age_s and age_s > self.PN_STALE_BBO_ALERT_S:
                alerts = getattr(self, "_pn_stale_alert_ts", None)
                if alerts is None:
                    alerts = self._pn_stale_alert_ts = {}
                if time.time() - alerts.get(symbol, 0.0) > self._PN_STALE_ALERT_EVERY_S:
                    alerts[symbol] = time.time()
                    configObject.masterlog.get_logger("pair_netting_alert", "critical")(
                        f"STALE BBO {symbol}: snapshot age {age_s:.0f}s > {self.PN_STALE_BBO_ALERT_S}s "
                        f"-- market-data feed may be down; resolves CONTINUE on the last book")
        except Exception:
            pass
        bid = float(self.__dbn_ba_shm_reader.descale_price(snap.bids[0][0]))
        ask = float(self.__dbn_ba_shm_reader.descale_price(snap.asks[0][0]))
        return (bid, ask)

    def place_grouping_orders(self):
        try:
            grouped_orders_by_key = {} # Maintains the order info for each grouping order key. 
            while not self.place_order_queue.empty():
                order_params_obj, client_order_id = self.place_order_queue.get()

                ##
                order_params_obj: VaisakhaSomOrderMleg
                account = order_params_obj.account

                order_param_key = order_params_obj.order_key
                if configObject.netting:
                    grouping_order_key = f"{order_param_key}"
                else:
                    sign_sym1 = 1 if order_params_obj.side1 == SideEnum.BUY else -1
                    sign_sym2 = 1 if order_params_obj.side2 == SideEnum.BUY else -1
                    grouping_order_key = f"{order_param_key}_{sign_sym1}_{sign_sym2}"

                symbol1 = order_params_obj.symbol1
                symbol2 = order_params_obj.symbol2  

                order_info_base = grouped_orders_by_key.get(grouping_order_key, None)
                account_base = order_info_base.account if order_info_base is not None else None

                ##
                msg_ = place_order_checks(symbol1=symbol1, symbol2=symbol2, order_param_key=order_param_key, account1=account, account_base=account_base)
                if msg_ is not None:
                    self.create_update_client_order_info(order_id=client_order_id, trd_obj_status=TradeObjectStatus.ERROR, raw_order_status=OrderStatusState.ERROR, exec_type=OrderExecType.ERROR, updated_time=dt.datetime.now(), \
                                                sent_qty1=0, sent_qty2=0, executed_qty1=0, executed_qty2=0, avg_price1=0, avg_price2=0, remaining_qty1=0, remaining_qty2=0, \
                                                side1=SideEnum.BUY, fees1=0, fees2=0, raw_data={"is_netted": False})
                    
                    msg_ += f" Client Order ID: {client_order_id}"
                    configObject.masterlog.get_logger("grouping_orders", "critical")(msg_)
                    continue

                if grouping_order_key not in grouped_orders_by_key:
                    grouped_orders_by_key[grouping_order_key] = MlegGroupingOrderInfo(symbol1=symbol1, qty1=0.0, symbol2=symbol2, qty2=0.0, account=account, long_client_order_ids=[], short_client_order_ids=[], order_param_key=order_param_key) # > 0, buy order, < 0, sell order.

                ##
                qty1, side1 = order_params_obj.qty1, order_params_obj.side1
                qty2, side2 = order_params_obj.qty2, order_params_obj.side2

                msg_ = f"Updating order key net positions: {grouped_orders_by_key} --> {grouping_order_key}. Symbol1: {symbol1}, Symbol2: {symbol2}, Qty1: {qty1}, Qty2: {qty2}, Side1: {side1}, Side2: {side2} Client Order ID: {client_order_id}"
                configObject.masterlog.get_logger("grouping_orders", "info")(msg_)

                ## Test this. Send 1 order as BTC-ETH and another as ETH-BTC.
                if symbol1 == grouped_orders_by_key[grouping_order_key].symbol1:
                    if side1 == SideEnum.BUY: # BTC is long
                        msg_ = "Adding to long client order ids"
                        configObject.masterlog.get_logger("grouping_orders", "info")(msg_)
                        grouped_orders_by_key[grouping_order_key].qty1 += qty1
                        grouped_orders_by_key[grouping_order_key].qty2 -= qty2
                        grouped_orders_by_key[grouping_order_key].long_client_order_ids.append(client_order_id)
                    
                    else:
                        msg_ = "Adding to short client order ids"
                        configObject.masterlog.get_logger("grouping_orders", "info")(msg_)
                        grouped_orders_by_key[grouping_order_key].qty1 -= qty1
                        grouped_orders_by_key[grouping_order_key].qty2 += qty2
                        grouped_orders_by_key[grouping_order_key].short_client_order_ids.append(client_order_id)

                else:
                    if side1 == SideEnum.BUY: # ETH is long
                        msg_ = "Adding to short client order ids"
                        configObject.masterlog.get_logger("grouping_orders", "info")(msg_)
                        grouped_orders_by_key[grouping_order_key].qty1 -= qty1
                        grouped_orders_by_key[grouping_order_key].qty2 += qty2
                        grouped_orders_by_key[grouping_order_key].short_client_order_ids.append(client_order_id)
                    else:
                        msg_ = "Adding to long client order ids"
                        configObject.masterlog.get_logger("grouping_orders", "info")(msg_)
                        grouped_orders_by_key[grouping_order_key].qty1 += qty2
                        grouped_orders_by_key[grouping_order_key].qty2 -= qty2
                        grouped_orders_by_key[grouping_order_key].long_client_order_ids.append(client_order_id)
                
                ## To track what order_info of each client order and dump to redis
                self.CHILD_ORDER_INFO_DICT[client_order_id] = ClientOrderInfoMleg(client_order_id=client_order_id, symbol1=symbol1, qty1=qty1, side1=side1, symbol2=symbol2, qty2=qty2, side2=side2, account=account)
                self.dump_child_order_info_mleg(self.CHILD_ORDER_INFO_DICT[client_order_id])

            ## Run `send_all_mleg_orders`
            # if order_key_net_positions:
            #     try:
            #         # Try to get running loop first
            #         try:
            #             loop = asyncio.get_running_loop()
            #             # If there's a running loop, schedule the coroutine and wait for completion
            #             future = asyncio.run_coroutine_threadsafe(self.send_all_mleg_orders(order_key_net_positions), loop)
            #             future.result(timeout=60)  # Increased timeout to 60 seconds
            #         except RuntimeError:
            #             # No running loop, safe to use asyncio.run()
            #             asyncio.run(self.send_all_mleg_orders(order_key_net_positions))
            #     except (asyncio.TimeoutError, asyncio.CancelledError) as e:
            #         msg_ = f"Timeout or cancellation error in send_all_mleg_orders: {e}"
            #         configObject.masterlog.get_logger("grouping_orders", "error")(msg_)
            #     except Exception as e:
            #         tb = traceback.format_exc()
            #         msg_ = f"Unexpected error in send_all_mleg_orders execution: {e}\n{tb}"
            #         configObject.masterlog.get_logger("grouping_orders", "critical")(msg_)
            if grouped_orders_by_key:
                self.send_all_mleg_orders(grouped_orders_by_key)
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error placing grouping orders: {}".format(e)
            msg_ += "\n {}".format(tb)
            configObject.masterlog.get_logger("grouping_orders", "critical")(msg_)

    def send_all_mleg_orders(self, grouped_orders_by_key: dict):
    # async def send_all_mleg_orders(self, order_key_net_positions: dict):
        try:
            send_order_ls = []
            for grouping_order_key, order_info in grouped_orders_by_key.items():
                order_info: MlegGroupingOrderInfo
                order_suffix = generate_secret_key()
                total_client_order_ids = len(order_info.long_client_order_ids) + len(order_info.short_client_order_ids)
                parent_order_id = f"{grouping_order_key}_{total_client_order_ids}_{order_suffix}"

                ##
                symbol1, symbol2 = order_info.symbol1, order_info.symbol2
                qty1, qty2 = order_info.qty1, order_info.qty2
                if qty1 == 0 and qty2 == 0: # Incase of perfect netting, add 1 to one of the legs to avoid error.
                    qty1 += 0.0000001
                    qty2 -= 0.0000001
                    msg_ = f"Perfect netting detected. Adding min order size to the legs to avoid error. Qty1: {qty1}, Qty2: {qty2}. Parent Order ID: {parent_order_id}"
                    configObject.masterlog.get_logger("grouping_orders", "info")(msg_)
                
                elif qty1 == 0 and qty2 != 0:
                    qty1 += 0.0000001
                    msg_ = f"Qty1 is 0. Adding min order size to the leg to avoid error. Qty1: {qty1}, Qty2: {qty2}. Parent Order ID: {parent_order_id}"
                    configObject.masterlog.get_logger("grouping_orders", "info")(msg_)
                
                elif qty1 != 0 and qty2 == 0:
                    qty2 -= 0.0000001
                    msg_ = f"Qty2 is 0. Adding min order size to the leg to avoid error. Qty1: {qty1}, Qty2: {qty2}. Parent Order ID: {parent_order_id}"
                    configObject.masterlog.get_logger("grouping_orders", "info")(msg_)

                side1 = SideEnum.BUY if qty1 > 0 else SideEnum.SELL
                side2 = SideEnum.BUY if qty2 > 0 else SideEnum.SELL
                account = order_info.account
                order_param_key = order_info.order_param_key
                logger_name = grouping_order_key

                qty1, qty2 = abs(qty1), abs(qty2)

                ## Not required anymore.
                # with self.static_dict_update_lock:
                #     min_order_size1 = self.SYMBOL_INFO_DICT[symbol1]["min_order_size"]
                #     min_order_size2 = self.SYMBOL_INFO_DICT[symbol2]["min_order_size"]
                #     if qty1 < min_order_size1 or qty2 < min_order_size2:
                #         # Dump into DUST DB. 
                #         side1 = "buy" if side1 == SideEnum.BUY else "sell"
                #         side2 = "buy" if side2 == SideEnum.BUY else "sell"
                #         msg_ = f"Qty1: {qty1} < min_order_size1: {min_order_size1} or qty2: {qty2} < min_order_size2: {min_order_size2}. "
                #         if qty1 < min_order_size1:
                #             base_qty1 = copy.deepcopy(qty1)
                #             adj_qty1 = min_order_size1 - qty1
                #             qty1 += adj_qty1
                #             # dump_dust_orders(id=parent_order_id, symbol=symbol1, side=side1, sent_qty=qty1, executed_qty=base_qty1, price=0, source="grouping_orders")
                #             dust_info1 = DustOrderInfo(id=parent_order_id, symbol=symbol1, side=side1, sent_qty=qty1, executed_qty=base_qty1, price=0, source="grouping_orders")
                #             self.db_dump_queue.put((WriteTypeDB.DUST_ORDER, dust_info1, 0)) # 0 is the retry count

                #         if qty2 < min_order_size2:
                #             base_qty2 = copy.deepcopy(qty2)
                #             adj_qty2 = min_order_size2 - qty2
                #             qty2 += adj_qty2
                #             # dump_dust_orders(id=parent_order_id, symbol=symbol2, side=side2, sent_qty=qty2, executed_qty=base_qty2, price=0, source="grouping_orders")
                #             dust_info2 = DustOrderInfo(id=parent_order_id, symbol=symbol2, side=side2, sent_qty=qty2, executed_qty=base_qty2, price=0, source="grouping_orders")
                #             self.db_dump_queue.put((WriteTypeDB.DUST_ORDER, dust_info2, 0)) # 0 is the retry count

                #         ##
                #         msg_ += f"Updated qty1: {qty1}, qty2: {qty2}: {parent_order_id}"
                #         configObject.masterlog.get_logger("grouping_orders", "warning")(msg_)

                ##
                msg_ = f"Sending mleg order: Order Key: {grouping_order_key}, Parent Order ID: {parent_order_id}, Order Info: {order_info}. Order Param Key: {order_param_key}"
                configObject.masterlog.get_logger("grouping_orders", "info")(msg_)

                # send_mleg_order_coro = self.send_mleg_order(symbol1=symbol1, side1=side1, qty1=qty1, symbol2=symbol2, side2=side2, qty2=qty2, order_param_key=order_key, account=account, order_id=parent_order_id, logger_name=logger_name)
                # send_order_ls.append(send_mleg_order_coro)
                
                send_mleg_order_params = self.get_mleg_place_order_payload(symbol1=symbol1, side1=side1, qty1=qty1, symbol2=symbol2, side2=side2, qty2=qty2, order_param_key=order_param_key, account=account, order_id=parent_order_id)
                send_order_ls.append(send_mleg_order_params)

                ##
                msg_ = f"Updating child parent order map: Long Client Order IDs: {order_info.long_client_order_ids} --> {parent_order_id}, Short Client Order IDs: {order_info.short_client_order_ids} --> {parent_order_id}"
                configObject.masterlog.get_logger("grouping_orders", "info")(msg_)
                
                self.update_child_parent_order_map(parent_order_id, order_info.long_client_order_ids)
                self.update_child_parent_order_map(parent_order_id, order_info.short_client_order_ids)

                msg_ = "Child parent order map updated"
                configObject.masterlog.get_logger("grouping_orders", "info")(msg_)

                ##
                self.PARENT_ORDER_RETRY_TRACKER[parent_order_id] = ParentOrderRetryTracker(parent_order_id=parent_order_id, order_sent_time=dt.datetime.now(), last_retry_time=dt.datetime.now(), retry_cnt=0, symbol1=symbol1, side1=side1, qty1=qty1, symbol2=symbol2, side2=side2, qty2=qty2, order_param_key=order_param_key, account=account, logger_name=logger_name)
                self.dump_parent_order_retry_tracker(self.PARENT_ORDER_RETRY_TRACKER[parent_order_id])
                self.dump_raw_parent_order_info(parent_order_id, order_info.__dict__)

            ##
            if send_order_ls:
                msg_ = f"Sending all mleg orders: {send_order_ls}"
                configObject.masterlog.get_logger("grouping_orders", "info")(msg_)

                self.place_all_mleg_batch_order(send_order_ls)

                ## OLD ASYNC WAY
                # try:
                #     # Use asyncio.gather with return_exceptions=True to handle individual failures
                #     results = await asyncio.gather(*send_order_ls, return_exceptions=True)
                    
                #     # Log any exceptions from individual order sends
                #     for i, result in enumerate(results):
                #         if isinstance(result, Exception):
                #             msg_ = f"Error sending individual mleg order {i}: {result}"
                #             configObject.masterlog.get_logger("grouping_orders", "critical")(msg_)
                            
                # except (asyncio.TimeoutError, asyncio.CancelledError) as e:
                #     msg_ = f"Timeout or cancellation error in asyncio.gather: {e}"
                #     configObject.masterlog.get_logger("grouping_orders", "critical")(msg_)
                #     # Don't re-raise, continue with cleanup
                # except Exception as e:
                #     tb = traceback.format_exc()
                #     msg_ = f"Unexpected error in asyncio.gather: {e}\n{tb}"
                #     configObject.masterlog.get_logger("grouping_orders", "critical")(msg_)
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error sending all mleg orders: {}".format(e)
            msg_ += "\n {}".format(tb)
            configObject.masterlog.get_logger("grouping_orders", "critical")(msg_)


    def update_child_parent_order_map(self, parent_order_id: str, child_order_id_ls: List[str]):
        if len(child_order_id_ls) == 0:
            return
        
        with self.order_info_lock:
            for child_order_id in child_order_id_ls:
                self.CHILD_PARENT_ORDER_MAP[child_order_id] = parent_order_id
                self.store_child_parent_mapping(child_order_id=child_order_id, parent_order_id=parent_order_id)
                msg_ = f"Updating child parent order map: {child_order_id} -> {parent_order_id}"
                configObject.masterlog.get_logger("child_parent_order_map", "info")(msg_)

                child_order_info : ClientOrderInfoMleg = self.CHILD_ORDER_INFO_DICT.get(child_order_id, None)
                self.db_dump_queue.put((WriteTypeDB.CHILD_PARENT, child_order_id, parent_order_id, child_order_info, 0)) # 0 is the retry count
            
            ##
            self.PARENT_CHILD_ORDER_MAP.setdefault(parent_order_id, []).extend(child_order_id_ls)
            all_child_order_ids = copy.deepcopy(self.PARENT_CHILD_ORDER_MAP[parent_order_id])
            
            msg_ = f"Updating parent child order map: {parent_order_id} -> {all_child_order_ids}"
            configObject.masterlog.get_logger("grouping_orders", "info")(msg_)
            self.store_parent_children_list(parent_order_id=parent_order_id, client_order_ids=all_child_order_ids)

    def retry_parent_order(self, parent_order_id: str):
        try:
            """
            1. Since we are retrying the order, we need to update/delete the following variables/redis:
                - UPDATE VARIABLES:
                    - PARENT_ORDER_RETRY_TRACKER
                    - PARENT_CHILD_ORDER_MAP
                    - CHILD_PARENT_ORDER_MAP
                - DELETE VARIABLES:
                    - PARENT_CHILD_ORDER_MAP (Old mapping)
                    - CHILD_PARENT_ORDER_MAP (Old mapping)
                
                - REDIS:
                    - DELETE:
                        - PARENT_CHILD_MAP
                        - PARENT_ORDER_RETRY_TRACKER
                    - UPDATE:
                        - PARENT_CHILD_MAP
                        - PARENT_ORDER_RETRY_TRACKER
            """

            parent_id2 = parent_order_id # + "_retry"

            ##
            retry_order_info: ParentOrderRetryTracker = self.PARENT_ORDER_RETRY_TRACKER.pop(parent_order_id)
            self.PARENT_ORDER_RETRY_TRACKER[parent_id2] = retry_order_info

            ##
            symbol1, symbol2 = retry_order_info.symbol1, retry_order_info.symbol2
            side1, side2 = retry_order_info.side1, retry_order_info.side2
            qty1, qty2 = retry_order_info.qty1, retry_order_info.qty2
            order_param_key = retry_order_info.order_param_key
            account = retry_order_info.account
            logger_name = retry_order_info.logger_name

            ##
            msg_ = f"Retrying parent order {parent_order_id} -> {parent_id2}. Symbol1: {symbol1}, Symbol2: {symbol2}, Side1: {side1}, Side2: {side2}, Qty1: {qty1}, Qty2: {qty2}, Order Param Key: {order_param_key}, Account: {account}, Logger Name: {logger_name}"
            configObject.masterlog.get_logger("grouping_orders", "info")(msg_)

            ##
            send_mleg_order_coro = self.send_mleg_order(symbol1=symbol1, side1=side1, qty1=qty1, symbol2=symbol2, side2=side2, qty2=qty2, order_param_key=order_param_key, account=account, order_id=parent_id2, logger_name=logger_name)

            ##
            existing_child_order_ids = self.PARENT_CHILD_ORDER_MAP.pop(parent_order_id)

            ##
            self.update_child_parent_order_map(parent_id2, existing_child_order_ids)
            self.delete_parent_children_list(parent_order_id)

            ##
            self.PARENT_ORDER_RETRY_TRACKER[parent_id2].order_sent_time = dt.datetime.now()
            self.PARENT_ORDER_RETRY_TRACKER[parent_id2].last_retry_time = dt.datetime.now()
            self.PARENT_ORDER_RETRY_TRACKER[parent_id2].retry_cnt += 1

            ##
            self.dump_parent_order_retry_tracker(self.PARENT_ORDER_RETRY_TRACKER[parent_id2])
            self.delete_parent_order_retry_tracker(parent_order_id)

            ## Execute the send_mleg_order_coro
            try:
                # Try to get running loop first
                try:
                    loop = asyncio.get_running_loop()
                    # If there's a running loop, schedule the coroutine and wait for completion
                    future = asyncio.run_coroutine_threadsafe(send_mleg_order_coro, loop)
                    future.result(timeout=60)  # Increased timeout to 60 seconds
                except RuntimeError:
                    # No running loop, safe to use asyncio.run()
                    asyncio.run(send_mleg_order_coro)
            except (asyncio.TimeoutError, asyncio.CancelledError) as e:
                msg_ = f"Timeout or cancellation error in retry order {parent_id2}: {e}"
                configObject.masterlog.get_logger("grouping_orders", "error")(msg_)
            except Exception as e:
                tb = traceback.format_exc()
                msg_ = f"Error executing retry order {parent_id2}: {e}"
                msg_ += f"\n{tb}"
                configObject.masterlog.get_logger("grouping_orders", "critical")(msg_)


        except Exception as e:
            tb = traceback.format_exc()
            msg_ = f"Error retrying parent order {parent_order_id}: {e}"
            msg_ += f"\n{tb}"
            configObject.masterlog.get_logger("grouping_orders", "critical")(msg_)

    def dump_error_order_info(self, parent_order_id: str):
        """
        Since we are just artificially updating the order info, we dont need to udpate redis/variables since it will handled in `process_completed_grouping_order` function
        """

        ##
        try:
            state = OrderStatusState.ERROR
            exec_type = OrderExecType.ERROR
            updated_at = dt.datetime.now()

            ##
            parent_order_info: ParentOrderRetryTracker = self.PARENT_ORDER_RETRY_TRACKER.get(parent_order_id)

            ##
            symbol1, symbol2 = parent_order_info.symbol1, parent_order_info.symbol2
            side1, side2 = parent_order_info.side1, parent_order_info.side2
            qty1, qty2 = parent_order_info.qty1, parent_order_info.qty2
            
            pair_order_info = PairOrderInfo(sent_qty1=qty1, sent_qty2=qty2, side1=side1, side2=side2, executed_qty1=0, executed_qty2=0, avg_price1=0, avg_price2=0, remaining_qty1=qty1, remaining_qty2=qty2, fee1=0, fee2=0)

            ##
            self.update_order_info(order_id=parent_order_id, order_info=pair_order_info, state=state, exec_type=exec_type, updated_at=updated_at, status=2)
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = f"Error dumping error order info for {parent_order_id}: {e}"
            msg_ += f"\n{tb}"
            configObject.masterlog.get_logger("grouping_orders", "critical")(msg_)

            msg_ = f"Kill Order {parent_order_id} from outside and manage it"
            configObject.masterlog.get_logger("grouping_orders", "critical")(msg_)


    def update_grouping_order_info(self):
        try:
            update_order_id_ls = []
            parent_order_id_ls = list(self.PARENT_CHILD_ORDER_MAP.keys())
            for parent_order_id in parent_order_id_ls:
                child_order_id_ls = self.PARENT_CHILD_ORDER_MAP[parent_order_id]
                ##
                order_info : OrderInfoMleg = self.get_ws_order_info(parent_order_id)
                if order_info is None:
                    update_order_id_ls.append(parent_order_id)

                    order_sent_time = self.PARENT_ORDER_RETRY_TRACKER[parent_order_id].order_sent_time
                    retry_count = self.PARENT_ORDER_RETRY_TRACKER[parent_order_id].retry_cnt
                    if ((dt.datetime.now() - order_sent_time).total_seconds() > configObject.max_retry_config["place_order"]["retry_interval"]) and \
                        (retry_count < configObject.max_retry_config["place_order"]["max_retry"]):

                        msg_ = f"Parent order {parent_order_id} no ack received in {configObject.max_retry_config['place_order']['retry_interval']} seconds. Retrying..."
                        configObject.masterlog.get_logger("grouping_orders", "critical")(msg_)
                        self.retry_parent_order(parent_order_id)
                        continue
                    
                    elif ((dt.datetime.now() - order_sent_time).total_seconds() > configObject.max_retry_config["place_order"]["retry_interval"]) and \
                        (retry_count >= configObject.max_retry_config["place_order"]["max_retry"]):
                        msg_ = f"Max retry count reached for parent order {parent_order_id}."
                        configObject.masterlog.get_logger("grouping_orders", "critical")(msg_)
                        self.dump_error_order_info(parent_order_id)
                        continue
                    
                    else:
                        msg_ = f"Parent Order {parent_order_id} not found."
                        configObject.masterlog.get_logger("grouping_orders", "info")(msg_)
                        continue

                ## Remove
                if order_info.raw_order_status in [OrderStatusState.CLOSED, OrderStatusState.CANCELLED, OrderStatusState.REJECTED, OrderStatusState.ERROR]:
                    msg_ = f"Parent Order {parent_order_id} is in a terminal state: {order_info.raw_order_status}. Processing completed grouping order"
                    configObject.masterlog.get_logger("grouping_orders", "info")(msg_)

                    self.process_completed_grouping_order(parent_order_id)
            
            ## 
            if update_order_id_ls:
                self.update_sync_order_info(update_order_id_ls)

        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error updating grouping order info: {}".format(e)
            msg_ += "\n {}".format(tb)
            configObject.masterlog.get_logger("grouping_orders", "critical")(msg_)

    def get_symbol_mapping(self, parent_order_id: str, child_order_id: str, remaining_child_qty1: float, remaining_child_qty2: float) -> dict:
        """
        Determine the symbol mapping between parent and child orders.
        Returns a mapping dict indicating how to map quantities and sides.
        """
        parent_info = self.PARENT_ORDER_RETRY_TRACKER.get(parent_order_id)
        child_info = self.CHILD_ORDER_INFO_DICT.get(child_order_id)
        
        if parent_info is None or child_info is None:
            msg_ = f"Missing order info - Parent: {parent_info is not None}, Child: {child_info is not None}"
            configObject.masterlog.get_logger("symbol_mapping", "error")(msg_)
            return None
            
        mapping = {
            "parent_symbol1": parent_info.symbol1,
            "parent_symbol2": parent_info.symbol2,
            "child_symbol1": child_info.symbol1,
            "child_symbol2": child_info.symbol2,
            "symbols_match": True,  # True if symbol1 matches symbol1
            "sides_match": True     # True if sides are consistent
        }
        
        # Check if symbols match in order
        if parent_info.symbol1 == child_info.symbol1 and parent_info.symbol2 == child_info.symbol2:
            mapping["symbols_match"] = True
            # Sanity check sides
            ## Side1 Check
            if abs(remaining_child_qty1) > 0:
                side1_check = parent_info.side1 == child_info.side1
            else:
                side1_check = True
            
            if abs(remaining_child_qty2) > 0:
                side2_check = parent_info.side2 == child_info.side2
            else:
                side2_check = True

            # if parent_info.side1 == child_info.side1 and parent_info.side2 == child_info.side2:
            if side1_check and side2_check:
                mapping["sides_match"] = True
            else:
                mapping["sides_match"] = False # Netting orders case
                msg_ = f"Side mismatch for matching symbols - Parent: ({parent_info.side1}, {parent_info.side2}), Child: ({child_info.side1}, {child_info.side2})"
                configObject.masterlog.get_logger("symbol_mapping", "info")(msg_)
        
        # Check if symbols are swapped
        elif parent_info.symbol1 == child_info.symbol2 and parent_info.symbol2 == child_info.symbol1:
            mapping["symbols_match"] = False
            # Sanity check sides (should be swapped too)
            if abs(remaining_child_qty2) > 0: # `qty` and `side` should match. If qty2, then use side2
                side1_check = parent_info.side1 == child_info.side2
            else:
                side1_check = True
            
            if abs(remaining_child_qty1) > 0:
                side2_check = parent_info.side2 == child_info.side1
            else:
                side2_check = True

            # if parent_info.side1 == child_info.side2 and parent_info.side2 == child_info.side1:
            if side1_check and side2_check:
                mapping["sides_match"] = True
            else:
                mapping["sides_match"] = False # Netting orders case
                msg_ = f"Side mismatch for swapped symbols - Parent: ({parent_info.side1}, {parent_info.side2}), Child: ({child_info.side1}, {child_info.side2})"
                configObject.masterlog.get_logger("symbol_mapping", "info")(msg_)
        else:
            msg_ = f"Symbol mismatch - Parent: ({parent_info.symbol1}, {parent_info.symbol2}), Child: ({child_info.symbol1}, {child_info.symbol2})"
            configObject.masterlog.get_logger("symbol_mapping", "error")(msg_)
            return None
            
        return mapping

    def map_parent_to_child_quantities(self, parent_order_id: str, child_order_id: str, parent_qty1: float, parent_qty2: float, child_qty1: float, child_qty2: float) -> Tuple[float, float]:
        """
        Map parent order quantities to child order quantities based on symbol positioning.
        Returns (child_qty1, child_qty2) that correspond to the parent quantities.
        """
        mapping = self.get_symbol_mapping(parent_order_id, child_order_id, child_qty1, child_qty2)
        if mapping is None:
            return 0.0, 0.0, None
            
        if not mapping["sides_match"]:
            msg_ = f"Sides don't match for {parent_order_id} -> {child_order_id}, returning zero quantities"
            configObject.masterlog.get_logger("symbol_mapping", "critical")(msg_)
            return 0.0, 0.0, None
            
        if mapping["symbols_match"]:
            # Direct mapping: parent qty1 -> child qty1, parent qty2 -> child qty2
            return parent_qty1, parent_qty2, mapping
        else:
            # Swapped mapping: parent qty1 -> child qty2, parent qty2 -> child qty1
            return parent_qty2, parent_qty1, mapping

    def allocate_execution_fifo(self, parent_order_id: str, child_order_ids: List[str], total_executed_qty1: float, total_executed_qty2: float, 
                               avg_price1: float, avg_price2: float, total_fees1: float, total_fees2: float, remaining_quantities: dict = None) -> List[ChildOrderExecution]:
        """
        Allocate execution quantities and fees using FIFO method with proper symbol mapping.
        If remaining_quantities is provided, use those instead of original quantities from CHILD_ORDER_INFO_DICT.
        """
        allocations = []
        remaining_qty1 = total_executed_qty1
        remaining_qty2 = total_executed_qty2
        
        # Use remaining quantities if provided (after netting), otherwise use original quantities
        if remaining_quantities:
            total_child_qty1 = sum(remaining_quantities.get(cid, {'qty1': 0})['qty1'] for cid in child_order_ids)
            total_child_qty2 = sum(remaining_quantities.get(cid, {'qty2': 0})['qty2'] for cid in child_order_ids)
        else:
            total_child_qty1 = sum(self.CHILD_ORDER_INFO_DICT[cid].qty1 for cid in child_order_ids)
            total_child_qty2 = sum(self.CHILD_ORDER_INFO_DICT[cid].qty2 for cid in child_order_ids)
        
        for i, child_order_id in enumerate(child_order_ids):
            child_info = self.CHILD_ORDER_INFO_DICT[child_order_id]
            
            # Get the effective quantities to use for this allocation
            if remaining_quantities and child_order_id in remaining_quantities:
                effective_qty1 = remaining_quantities[child_order_id]['qty1'] 
                effective_qty2 = remaining_quantities[child_order_id]['qty2']
            else:
                effective_qty1 = child_info.qty1
                effective_qty2 = child_info.qty2
            
            # Map parent executed quantities to child quantities based on symbol positioning
            child_executed_qty1, child_executed_qty2, sym_mapping_info = self.map_parent_to_child_quantities(parent_order_id, child_order_id, remaining_qty1, remaining_qty2, effective_qty1, effective_qty2)
            
            # FIFO allocation for qty1 and qty2 (use effective quantities as limits)
            allocated_qty1 = min(child_executed_qty1, effective_qty1)
            allocated_qty2 = min(child_executed_qty2, effective_qty2)
            
            # Map back to parent quantities for remaining calculation
            # mapping = self.get_symbol_mapping(parent_order_id, child_order_id)
            if sym_mapping_info is None or not sym_mapping_info["sides_match"]:
                msg_ = f"Cannot allocate to child order {child_order_id} due to mapping issues"
                configObject.masterlog.get_logger("fifo_allocation", "error")(msg_)
                continue
                
            if sym_mapping_info["symbols_match"]:
                # Direct mapping
                parent_allocated_qty1 = allocated_qty1
                parent_allocated_qty2 = allocated_qty2
                child_avg_price1 = avg_price1
                child_avg_price2 = avg_price2
            else:
                # Swapped mapping
                parent_allocated_qty1 = allocated_qty2
                parent_allocated_qty2 = allocated_qty1
                child_avg_price1 = avg_price2  # Swap prices too
                child_avg_price2 = avg_price1
            
            # VWAP allocation for fees based on effective quantities and symbol mapping
            # Fees are allocated proportionally based on effective child order quantities
            # and mapped according to symbol positions
            if sym_mapping_info["symbols_match"]:
                # Direct mapping: parent symbol1 fees -> child symbol1 fees, parent symbol2 fees -> child symbol2 fees
                if total_child_qty1 > 0:
                    fee1_allocation = total_fees1 * (effective_qty1 / total_child_qty1)
                else:
                    fee1_allocation = 0.0
                    
                if total_child_qty2 > 0:
                    fee2_allocation = total_fees2 * (effective_qty2 / total_child_qty2)
                else:
                    fee2_allocation = 0.0
            else:
                # Swapped mapping: parent symbol1 fees -> child symbol2 fees, parent symbol2 fees -> child symbol1 fees
                # This happens when child order has symbols in opposite order compared to parent
                if total_child_qty1 > 0:
                    fee1_allocation = total_fees2 * (effective_qty1 / total_child_qty1)  # Parent symbol2 fees -> child symbol1 fees
                else:
                    fee1_allocation = 0.0
                    
                if total_child_qty2 > 0:
                    fee2_allocation = total_fees1 * (effective_qty2 / total_child_qty2)  # Parent symbol1 fees -> child symbol2 fees
                else:
                    fee2_allocation = 0.0

            ## Handle the case where order is errored out
            if remaining_qty1 <= 0 and remaining_qty2 <= 0:
                msg_ = f"Premature end of FIFO allocation. Parent order {parent_order_id} has no remaining quantities, breaking out of FIFO allocation"
                configObject.masterlog.get_logger("fifo_allocation", "error")(msg_)
                break

            allocation = ChildOrderExecution(
                client_order_id=child_order_id,
                symbol1=child_info.symbol1,
                symbol2=child_info.symbol2,
                executed_qty1=allocated_qty1,
                executed_qty2=allocated_qty2,
                avg_price1=child_avg_price1,
                avg_price2=child_avg_price2,
                fees1=fee1_allocation,
                fees2=fee2_allocation,
                is_netted=False
            )
            
            allocations.append(allocation)
            remaining_qty1 -= parent_allocated_qty1
            remaining_qty2 -= parent_allocated_qty2
            
            msg_ = f"FIFO allocation - Child: {child_order_id}, Allocated: ({allocated_qty1}, {allocated_qty2}), Remaining: ({remaining_qty1}, {remaining_qty2})"
            configObject.masterlog.get_logger("fifo_allocation", "debug")(msg_)
            
            if remaining_qty1 <= 0 and remaining_qty2 <= 0:
                break
        
        return allocations



    def can_orders_be_netted(self, order1_id: str, order2_id: str, remaining_orders: dict) -> bool:
        """
        Check if two orders can be netted against each other.
        Orders can be netted if:
        1. They have matching symbols (either direct or swapped)
        2. They have opposite sides for the same symbols
        """
        order1_info : ClientOrderInfoMleg = self.CHILD_ORDER_INFO_DICT.get(order1_id)
        order2_info : ClientOrderInfoMleg = self.CHILD_ORDER_INFO_DICT.get(order2_id)
        
        if order1_info is None or order2_info is None:
            return False
        
        # Check if symbols match directly (symbol1-symbol2 vs symbol1-symbol2)
        if (order1_info.symbol1 == order2_info.symbol1 and order1_info.symbol2 == order2_info.symbol2):
            # Direct match - sides should be opposite
            netting_condition1 = (order1_info.side1 != order2_info.side1 and order1_info.side2 != order2_info.side2)
            netting_condition2 = (abs(order1_info.qty1) > 0 and abs(order2_info.qty1) > 0) or (abs(order1_info.qty2) > 0 and abs(order2_info.qty2) > 0)
            netting_condition3 = (abs(remaining_orders[order1_id]['qty1']) > 0 and abs(remaining_orders[order2_id]['qty1']) > 0) or (abs(remaining_orders[order1_id]['qty2']) > 0 and abs(remaining_orders[order2_id]['qty2']) > 0)
            return (netting_condition1 and netting_condition2 and netting_condition3)
        
        # Check if symbols are swapped (symbol1-symbol2 vs symbol2-symbol1)
        elif (order1_info.symbol1 == order2_info.symbol2 and order1_info.symbol2 == order2_info.symbol1):
            # Swapped match - order1.side1 should be opposite to order2.side2, and order1.side2 should be opposite to order2.side1
            netting_condition1 = (order1_info.side1 != order2_info.side2 and order1_info.side2 != order2_info.side1)
            netting_condition2 = (abs(order1_info.qty1) > 0 and abs(order2_info.qty2) > 0) or (abs(order1_info.qty2) > 0 and abs(order2_info.qty1) > 0)
            netting_condition3 = (abs(remaining_orders[order1_id]['qty1']) > 0 and abs(remaining_orders[order2_id]['qty2']) > 0) or (abs(remaining_orders[order1_id]['qty2']) > 0 and abs(remaining_orders[order2_id]['qty1']) > 0)
            return (netting_condition1 and netting_condition2 and netting_condition3)
        
        return False

    def net_two_orders(self, order1_id: str, order2_id: str, order1_info: ClientOrderInfoMleg, order2_info: ClientOrderInfoMleg, 
                       parent_order_symbol1: str, parent_order_symbol2: str, exec_price_sym1: float, exec_price_sym2: float) -> Tuple[dict, dict, List[ChildOrderExecution]]:
        """
        Net two orders against each other and return the remaining quantities and netted allocations.
        Returns: (remaining_order1_info, remaining_order2_info, netted_allocations). 

        We need exec_price_sym1 and exec_price_sym2 just to give avg price to the netted allocations.
        """

        if exec_price_sym1 == 0.0:
            exec_price_sym1 = self.__dbn_ba_shm_reader.get_ltp_snapshot(parent_order_symbol1)
            if exec_price_sym1 is not None:
                exec_price_sym1 = self.__dbn_ba_shm_reader.descale_price(exec_price_sym1.ltp_price)
            else:
                exec_price_sym1 = 0.0
            
            ##
            exec_price_sym1 = float(exec_price_sym1)

        if exec_price_sym2 == 0.0:
            exec_price_sym2 = self.__dbn_ba_shm_reader.get_ltp_snapshot(parent_order_symbol2)
            if exec_price_sym2 is not None:
                exec_price_sym2 = self.__dbn_ba_shm_reader.descale_price(exec_price_sym2.ltp_price)
            else:
                exec_price_sym2 = 0.0
            
            ##
            exec_price_sym2 = float(exec_price_sym2)

        ##
        if parent_order_symbol1 == order1_info.symbol1:
            exec_price_sym1 = exec_price_sym1
            exec_price_sym2 = exec_price_sym2
        else:
            exec_price_sym1 = exec_price_sym2
            exec_price_sym2 = exec_price_sym1

        netted_allocations = []
        # Determine symbol mapping and calculate net quantities
        msg_ = ""
        if (order1_info.symbol1 == order2_info.symbol1 and order1_info.symbol2 == order2_info.symbol2):
            # Direct symbol match - net same symbols against each other
            net_qty1 = min(order1_info.qty1, order2_info.qty1)
            net_qty2 = min(order1_info.qty2, order2_info.qty2)

            # Create netted allocations
            order1_netted = ChildOrderExecution(client_order_id=order1_id, symbol1=order1_info.symbol1, symbol2=order1_info.symbol2, executed_qty1=net_qty1, executed_qty2=net_qty2, avg_price1=exec_price_sym1, \
                                                avg_price2=exec_price_sym2, fees1=0.0, fees2=0.0, is_netted=True)
            
            order2_netted = ChildOrderExecution(client_order_id=order2_id, symbol1=order2_info.symbol1, symbol2=order2_info.symbol2, executed_qty1=net_qty1, executed_qty2=net_qty2, avg_price1=exec_price_sym1, \
                                                avg_price2=exec_price_sym2, fees1=0.0, fees2=0.0, is_netted=True)
            
            # Calculate remaining quantities
            remaining_order1 = {
                'qty1': order1_info.qty1 - net_qty1,
                'qty2': order1_info.qty2 - net_qty2
            }
            remaining_order2 = {
                'qty1': order2_info.qty1 - net_qty1,
                'qty2': order2_info.qty2 - net_qty2
            }

            msg_ = "CASE 1\n"
            
        elif (order1_info.symbol1 == order2_info.symbol2 and order1_info.symbol2 == order2_info.symbol1):
            # Swapped symbol match - net order1.symbol1 against order2.symbol2, and order1.symbol2 against order2.symbol1
            net_qty1 = min(order1_info.qty1, order2_info.qty2)  # order1.symbol1 vs order2.symbol2
            net_qty2 = min(order1_info.qty2, order2_info.qty1)  # order1.symbol2 vs order2.symbol1

            # Create netted allocations
            order1_netted = ChildOrderExecution(client_order_id=order1_id, symbol1=order1_info.symbol1, symbol2=order1_info.symbol2, executed_qty1=net_qty1, executed_qty2=net_qty2, avg_price1=exec_price_sym1,
                                        avg_price2=exec_price_sym2, fees1=0.0, fees2=0.0, is_netted=True)
            
            order2_netted = ChildOrderExecution(client_order_id=order2_id,symbol1=order2_info.symbol1,  symbol2=order2_info.symbol2,
                                                executed_qty1=net_qty2,  # Note: swapped quantities
                                                executed_qty2=net_qty1,
                                                avg_price1=exec_price_sym1, avg_price2=exec_price_sym2, fees1=0.0, fees2=0.0, is_netted=True)
            
            # Calculate remaining quantities
            remaining_order1 = {
                'qty1': order1_info.qty1 - net_qty1,
                'qty2': order1_info.qty2 - net_qty2
            }
            remaining_order2 = {
                'qty1': order2_info.qty1 - net_qty2,  # Note: swapped
                'qty2': order2_info.qty2 - net_qty1
            }

            msg_ = "CASE 2\n"
        else:
            # Should not happen if can_orders_be_netted returned True
            msg_ = f"Invalid symbol combination for netting: {order1_id} and {order2_id}"
            configObject.masterlog.get_logger("netting", "error")(msg_)
            return {}, {}, []
        
        netted_allocations = [order1_netted, order2_netted]
        
        msg_ += f"Netted orders: {order1_id} (remaining: {remaining_order1['qty1']}, {remaining_order1['qty2']}) vs {order2_id} (remaining: {remaining_order2['qty1']}, {remaining_order2['qty2']})"
        configObject.masterlog.get_logger("netting", "info")(msg_)
        
        return remaining_order1, remaining_order2, netted_allocations

    def perform_order_netting(self, all_child_order_ids: List[str], exec_info_mleg: OrderInfoMleg) -> Tuple[List[str], List[ChildOrderExecution], dict]:
        """
        Perform comprehensive netting across all child orders.
        Returns: (remaining_order_ids, all_netted_allocations, remaining_quantities_dict)
        """
        remaining_orders = {}  # order_id -> {'qty1': float, 'qty2': float}
        all_netted_allocations = []
        
        # Initialize remaining quantities for all orders
        for order_id in all_child_order_ids:
            order_info = self.CHILD_ORDER_INFO_DICT[order_id]
            remaining_orders[order_id] = {'qty1': order_info.qty1, 'qty2': order_info.qty2}
        
        # Iteratively net orders until no more netting is possible
        netted_something = True
        while netted_something:
            netted_something = False
            orders_to_check = list(remaining_orders.keys())
            
            for i in range(len(orders_to_check)):
                if orders_to_check[i] not in remaining_orders:
                    continue
                    
                for j in range(i + 1, len(orders_to_check)):
                    if orders_to_check[j] not in remaining_orders:
                        continue
                    
                    order1_id = orders_to_check[i]
                    order2_id = orders_to_check[j]
                    
                    # Check if these orders can be netted
                    if self.can_orders_be_netted(order1_id, order2_id, remaining_orders):
                        # Temporarily update the quantities in CHILD_ORDER_INFO_DICT for netting calculation
                        original_order1 : ClientOrderInfoMleg = self.CHILD_ORDER_INFO_DICT[order1_id]
                        original_order2 : ClientOrderInfoMleg = self.CHILD_ORDER_INFO_DICT[order2_id]

                        msg_ = f"Netting orders: {order1_id} and {order2_id}. Original order info: {original_order1}, {original_order2}"
                        configObject.masterlog.get_logger("netting", "info")(msg_)
                        
                        # Create temporary order info with remaining quantities
                        temp_order1 = ClientOrderInfoMleg(client_order_id=order1_id, symbol1=original_order1.symbol1, qty1=remaining_orders[order1_id]['qty1'], side1=original_order1.side1, symbol2=original_order1.symbol2, \
                                                        qty2=remaining_orders[order1_id]['qty2'], side2=original_order1.side2, account=original_order1.account)
                        
                        temp_order2 = ClientOrderInfoMleg(client_order_id=order2_id, symbol1=original_order2.symbol1, qty1=remaining_orders[order2_id]['qty1'], side1=original_order2.side1, symbol2=original_order2.symbol2, \
                                                        qty2=remaining_orders[order2_id]['qty2'], side2=original_order2.side2, account=original_order2.account)
                        
                        # Perform netting
                        parent_order_id = exec_info_mleg.order_id
                        parent_order_symbol1 = self.PARENT_ORDER_RETRY_TRACKER[parent_order_id].symbol1
                        parent_order_symbol2 = self.PARENT_ORDER_RETRY_TRACKER[parent_order_id].symbol2
                        
                        ##
                        exec_price_sym1 = exec_info_mleg.avg_price1
                        exec_price_sym2 = exec_info_mleg.avg_price2

                        remaining1, remaining2, netted_allocs = self.net_two_orders(order1_id=order1_id, order2_id=order2_id, order1_info=temp_order1, order2_info=temp_order2, 
                                                                                    parent_order_symbol1=parent_order_symbol1, parent_order_symbol2=parent_order_symbol2, exec_price_sym1=exec_price_sym1, exec_price_sym2=exec_price_sym2)
                        
                        msg_ = f"Remaining orders: {remaining1}, {remaining2}, Netted allocations: {netted_allocs}"
                        configObject.masterlog.get_logger("netting", "info")(msg_)
                        
                        if netted_allocs:
                            all_netted_allocations.extend(netted_allocs)
                            netted_something = True
                            
                            # Update remaining quantities
                            if remaining1['qty1'] <= 0 and remaining1['qty2'] <= 0:
                                remaining_orders.pop(order1_id, None)
                            else:
                                remaining_orders[order1_id] = remaining1
                                
                            if remaining2['qty1'] <= 0 and remaining2['qty2'] <= 0:
                                remaining_orders.pop(order2_id, None)
                            else:
                                remaining_orders[order2_id] = remaining2
                            
                            break  # Break inner loop to restart with updated remaining orders
                
                if netted_something:
                    break  # Break outer loop to restart
        
        # Return remaining order IDs that still have quantities > 0
        remaining_order_ids = [order_id for order_id, qtys in remaining_orders.items() 
                              if qtys['qty1'] > 0 or qtys['qty2'] > 0]
        
        msg_ = f"Netting completed. Original orders: {len(all_child_order_ids)}, Remaining orders: {len(remaining_order_ids)}, Netted allocations: {len(all_netted_allocations)}"
        configObject.masterlog.get_logger("netting", "info")(msg_)
        
        return remaining_order_ids, all_netted_allocations, remaining_orders

    def combine_netted_and_fifo_allocations(self, all_child_order_ids: List[str], netted_allocations: List[ChildOrderExecution], remaining_order_ids: List[str], remaining_quantities: dict, 
                                          parent_order_id: str, order_info) -> List[ChildOrderExecution]:
        """
        Combine netted allocations with FIFO allocations, ensuring each order ID appears only once.
        For partially netted orders, consolidate their netted and FIFO portions into single allocations.
        """
        # Group netted allocations by order ID
        netted_by_order = {}
        for alloc in netted_allocations:
            if alloc.client_order_id not in netted_by_order:
                netted_by_order[alloc.client_order_id] = []
            netted_by_order[alloc.client_order_id].append(alloc)
        
        # Process remaining orders with FIFO allocation  
        fifo_allocations = []
        if remaining_order_ids:
            fifo_allocations = self.allocate_execution_fifo(parent_order_id=parent_order_id, child_order_ids=remaining_order_ids, total_executed_qty1=order_info.executed_qty1, total_executed_qty2=order_info.executed_qty2, \
                                                            avg_price1=order_info.avg_price1, avg_price2=order_info.avg_price2, total_fees1=order_info.fees1, total_fees2=order_info.fees2, remaining_quantities=remaining_quantities)
        
        # Group FIFO allocations by order ID
        fifo_by_order = {}
        for alloc in fifo_allocations:
            fifo_by_order[alloc.client_order_id] = alloc
        
        # Create consolidated allocations for each child order
        combined_allocations = []
        for order_id in all_child_order_ids:
            child_info = self.CHILD_ORDER_INFO_DICT[order_id]
            
            # Get netted portions for this order
            netted_allocs = netted_by_order.get(order_id, [])
            # Get FIFO portion for this order
            fifo_alloc = fifo_by_order.get(order_id, None)
            
            # Calculate total executed quantities by combining netted + FIFO
            total_executed_qty1 = sum(alloc.executed_qty1 for alloc in netted_allocs)
            total_executed_qty2 = sum(alloc.executed_qty2 for alloc in netted_allocs)
            total_fees1 = sum(alloc.fees1 for alloc in netted_allocs)
            total_fees2 = sum(alloc.fees2 for alloc in netted_allocs)
            
            if fifo_alloc:
                total_executed_qty1 += fifo_alloc.executed_qty1
                total_executed_qty2 += fifo_alloc.executed_qty2
                total_fees1 += fifo_alloc.fees1
                total_fees2 += fifo_alloc.fees2
            
            # Calculate weighted average price
            if total_executed_qty1 > 0:
                # For netted portions, use the prices from netted allocations
                netted_qty1_value = sum(alloc.executed_qty1 * alloc.avg_price1 for alloc in netted_allocs)
                fifo_qty1_value = fifo_alloc.executed_qty1 * fifo_alloc.avg_price1 if fifo_alloc else 0
                avg_price1 = (netted_qty1_value + fifo_qty1_value) / total_executed_qty1 if total_executed_qty1 > 0 else 0
            else:
                avg_price1 = 0
                
            if total_executed_qty2 > 0:
                netted_qty2_value = sum(alloc.executed_qty2 * alloc.avg_price2 for alloc in netted_allocs)
                fifo_qty2_value = fifo_alloc.executed_qty2 * fifo_alloc.avg_price2 if fifo_alloc else 0
                avg_price2 = (netted_qty2_value + fifo_qty2_value) / total_executed_qty2 if total_executed_qty2 > 0 else 0
            else:
                avg_price2 = 0
            
            # Determine if order was netted (partially or fully)
            is_netted = len(netted_allocs) > 0
            
            # Create consolidated allocation
            consolidated_alloc = ChildOrderExecution(
                client_order_id=order_id,
                symbol1=child_info.symbol1,
                symbol2=child_info.symbol2,
                executed_qty1=total_executed_qty1,
                executed_qty2=total_executed_qty2,
                avg_price1=avg_price1,
                avg_price2=avg_price2,
                fees1=total_fees1,
                fees2=total_fees2,
                is_netted=is_netted
            )
            
            combined_allocations.append(consolidated_alloc)
            
            msg_ = f"Consolidated allocation for {order_id}: Netted portions: {len(netted_allocs)}, FIFO portion: {'Yes' if fifo_alloc else 'No'}, Total executed: ({total_executed_qty1}, {total_executed_qty2})"
            configObject.masterlog.get_logger("allocation_consolidation", "info")(msg_)
        
        return combined_allocations

    def update_child_order_executions(self, allocations: List[ChildOrderExecution], all_child_order_ids: List[str]):
        """
        Update CLIENT_ORDER_ID_INFO with execution allocations
        """
        processed_child_order_ids = []
        for allocation in allocations:
            # Create OrderInfoMleg for child order
            sent_qty1, sent_qty2 = self.CHILD_ORDER_INFO_DICT[allocation.client_order_id].qty1, self.CHILD_ORDER_INFO_DICT[allocation.client_order_id].qty2
            remaining_qty1 = self.CHILD_ORDER_INFO_DICT[allocation.client_order_id].qty1 - allocation.executed_qty1
            remaining_qty2 = self.CHILD_ORDER_INFO_DICT[allocation.client_order_id].qty2 - allocation.executed_qty2
            side1 = self.CHILD_ORDER_INFO_DICT[allocation.client_order_id].side1

            self.create_update_client_order_info(order_id=allocation.client_order_id, trd_obj_status=TradeObjectStatus.CLOSED, raw_order_status=OrderStatusState.CLOSED, exec_type=OrderExecType.FILLED, updated_time=dt.datetime.now(), \
                                                sent_qty1=sent_qty1, sent_qty2=sent_qty2, executed_qty1=allocation.executed_qty1, executed_qty2=allocation.executed_qty2, \
                                                avg_price1=allocation.avg_price1, avg_price2=allocation.avg_price2, remaining_qty1=remaining_qty1, remaining_qty2=remaining_qty2, \
                                                side1=side1, fees1=allocation.fees1, fees2=allocation.fees2, raw_data={"is_netted": allocation.is_netted})

            processed_child_order_ids.append(allocation.client_order_id)
            msg_ = f"Updated child order execution: {allocation.client_order_id}, Qty1: {allocation.executed_qty1}, Qty2: {allocation.executed_qty2}, Netted: {allocation.is_netted}"
            configObject.masterlog.get_logger("child_order_allocation", "info")(msg_)
        
        for child_order_id in all_child_order_ids:
            if child_order_id in processed_child_order_ids:
                continue

            ##
            sent_qty1, sent_qty2 = self.CHILD_ORDER_INFO_DICT[child_order_id].qty1, self.CHILD_ORDER_INFO_DICT[child_order_id].qty2
            remaining_qty1 = self.CHILD_ORDER_INFO_DICT[child_order_id].qty1
            remaining_qty2 = self.CHILD_ORDER_INFO_DICT[child_order_id].qty2
            side1 = self.CHILD_ORDER_INFO_DICT[child_order_id].side1

            ##
            msg_ = f"Child order {child_order_id} not processed"
            configObject.masterlog.get_logger("child_order_allocation", "error")(msg_)
            
            ## Create OrderInfoMleg for child order with Error state
            remaining_qty1 = self.CHILD_ORDER_INFO_DICT[child_order_id].qty1
            remaining_qty2 = self.CHILD_ORDER_INFO_DICT[child_order_id].qty2
            side1 = self.CHILD_ORDER_INFO_DICT[child_order_id].side1

            self.create_update_client_order_info(order_id=child_order_id, trd_obj_status=TradeObjectStatus.ERROR, raw_order_status=OrderStatusState.ERROR, exec_type=OrderExecType.ERROR, updated_time=dt.datetime.now(), \
                                                sent_qty1=sent_qty1, sent_qty2=sent_qty2, executed_qty1=0, executed_qty2=0, \
                                                avg_price1=0, avg_price2=0, remaining_qty1=remaining_qty1, remaining_qty2=remaining_qty2, \
                                                side1=side1, fees1=0, fees2=0, raw_data={"is_netted": False})

            msg_ = f"Updated child order execution: {child_order_id}, Qty1: {0}, Qty2: {0}, Netted: {False}"
            configObject.masterlog.get_logger("child_order_allocation", "info")(msg_)

    ##
    def create_update_client_order_info(self, order_id: str, trd_obj_status: TradeObjectStatus, raw_order_status: OrderStatusState, exec_type: OrderExecType, updated_time: dt.datetime, sent_qty1: float, \
                                    sent_qty2: float, executed_qty1: float, executed_qty2: float, avg_price1: float, avg_price2: float, remaining_qty1: float, remaining_qty2: float, side1: SideEnum, fees1: float, fees2: float, raw_data: dict):
        
        ##
        child_order_info_mleg = OrderInfoMleg(
            order_id=order_id,
            trd_obj_status=trd_obj_status,
            raw_order_status=raw_order_status,
            exec_type=exec_type,
            updated_time=updated_time,
            sent_qty1=sent_qty1,
            sent_qty2=sent_qty2,
            executed_qty1=executed_qty1,
            executed_qty2=executed_qty2,
            avg_price1=avg_price1,
            avg_price2=avg_price2,
            remaining_qty1=remaining_qty1,
            remaining_qty2=remaining_qty2,
            side1=side1,
            fees1=fees1,
            fees2=fees2,
            raw_data=raw_data
        )

        side1_str = "buy" if side1 == SideEnum.BUY else "sell"
        side2_str = "sell" if side1 == SideEnum.BUY else "buy"

        ##
        self.update_get_order_info(order_id, order_info=child_order_info_mleg, type_="update")
        self.cleanup_child_order_data(order_id)

        ## Get exec_report keys redis
        query_keys = ["signal_id", "signal_floor_time", "order_type", "exec_purpose", "order_tag", "child_trading_model", "symbol1", "symbol2"]
        exec_report_keys = self.load_place_order_info(order_id, key=query_keys)

        ##
        exec_report_info1 = ExecReportGroupingInfo(
            signal_time=pd.to_datetime(exec_report_keys["signal_floor_time"]),
            child_trading_model=exec_report_keys["child_trading_model"],
            security_symbol=exec_report_keys["symbol1"],
            avg_exec_price=avg_price1,
            signal_id=exec_report_keys["signal_id"],
            side=side1_str,
            sent_quantity=sent_qty1,
            executed_quantity=executed_qty1,
            order_type=exec_report_keys["order_type"],
            exec_purpose=exec_report_keys["exec_purpose"],
            order_ids=[order_id],
            trading_fee=fees1,
            order_tag=exec_report_keys["order_tag"]
        )

        exec_report_info2 = ExecReportGroupingInfo(
            signal_time=pd.to_datetime(exec_report_keys["signal_floor_time"]),
            child_trading_model=exec_report_keys["child_trading_model"],
            security_symbol=exec_report_keys["symbol2"],
            avg_exec_price=avg_price2,
            signal_id=exec_report_keys["signal_id"],
            side=side2_str,
            sent_quantity=sent_qty2,
            executed_quantity=executed_qty2,
            order_type=exec_report_keys["order_type"],
            exec_purpose=exec_report_keys["exec_purpose"],
            order_ids=[order_id],
            trading_fee=fees2,
            order_tag=exec_report_keys["order_tag"]
        )
        
        self.db_dump_queue.put((WriteTypeDB.EXEC_REPORT_GROUPING, exec_report_info1, 0))
        self.db_dump_queue.put((WriteTypeDB.EXEC_REPORT_GROUPING, exec_report_info2, 0))

        msg_ = f"Updated exec report info: {exec_report_info1}, {exec_report_info2}"
        configObject.masterlog.get_logger("child_order_allocation", "info")(msg_)

    def cleanup_child_order_data(self, child_order_id: str):
        self.delete_child_order_info_mleg(child_order_id)
        self.delete_child_parent_mapping(child_order_id)

        ##
        self.CHILD_PARENT_ORDER_MAP.pop(child_order_id, None)
        self.CHILD_ORDER_INFO_DICT.pop(child_order_id, None)
    
    ##
    def cleanup_parent_order_data(self, parent_order_id: str):
        self.delete_parent_children_list(parent_order_id)
        self.delete_parent_order_retry_tracker(parent_order_id)
        self.PARENT_CHILD_ORDER_MAP.pop(parent_order_id, None)
        self.PARENT_ORDER_RETRY_TRACKER.pop(parent_order_id, None)
    
    def update_get_order_info(self, child_order_id: str, order_info: OrderInfoMleg = None, type_: str = ""):
        ## 
        with self.order_info_lock:
            if type_ == "get":
                return self.CLIENT_ORDER_ID_INFO.get(child_order_id, None)
            
            elif type_ == "update":
                self.CLIENT_ORDER_ID_INFO[child_order_id] = order_info
                if isinstance(order_info, OrderInfoMleg):
                    self.dump_order_info_mleg(order_info)
                else:
                    self.dump_order_info_sleg(order_info)

    def get_long_short_orders(self, parent_order_id: str):
        all_child_order_ids = self.PARENT_CHILD_ORDER_MAP[parent_order_id]
        long_orders, short_orders = [], []
        for child_order_id in all_child_order_ids:
            # Since only symbols match is used, we can pass 0.0 for child_qty1 and child_qty2 to avoid unnecessary computation
            _sym_map = self.get_symbol_mapping(parent_order_id, child_order_id, remaining_child_qty1=0.0, remaining_child_qty2=0.0)

            ## if side1 is buy and child_order symbol1 ==  parent_order symbol1, then add to long_orders and vice versa for short_orders
            if _sym_map["symbols_match"]:
                child_side = self.CHILD_ORDER_INFO_DICT[child_order_id].side1
            else:  # symbols are swapped
                child_side = self.CHILD_ORDER_INFO_DICT[child_order_id].side2  # ← notice side2

            if child_side == SideEnum.BUY:
                long_orders.append(child_order_id)
            elif child_side == SideEnum.SELL:
                short_orders.append(child_order_id)

        ## Buggy
        # long_orders = [order_id for order_id in all_child_order_ids if self.CHILD_ORDER_INFO_DICT[order_id].side1 == SideEnum.BUY]
        # short_orders = [order_id for order_id in all_child_order_ids if self.CHILD_ORDER_INFO_DICT[order_id].side1 == SideEnum.SELL]
        return long_orders, short_orders

    def process_completed_grouping_order(self, parent_order_id: str):
        try:
            all_child_order_ids = self.PARENT_CHILD_ORDER_MAP[parent_order_id]
            long_orders, short_orders = self.get_long_short_orders(parent_order_id)

            ##
            order_info: OrderInfoMleg = self.get_ws_order_info(parent_order_id)
            
            if order_info is None:
                msg_ = f"No order info found for parent order: {parent_order_id}"
                configObject.masterlog.get_logger("child_order_allocation", "error")(msg_)
                return

            msg_ = f"Processing completed grouping order: {parent_order_id}, Long orders: {len(long_orders)}, Short orders: {len(short_orders)}"
            configObject.masterlog.get_logger("child_order_allocation", "info")(msg_)

            all_allocations = []
            if len(long_orders) > 0 and len(short_orders) == 0:
                ## Processing only long orders - simple FIFO allocation
                msg_ = f"Processing only long orders: {len(long_orders)} with FIFO allocation"
                configObject.masterlog.get_logger("child_order_allocation", "info")(msg_)
                
                ##
                allocations = self.allocate_execution_fifo(parent_order_id=parent_order_id, child_order_ids=long_orders, total_executed_qty1=order_info.executed_qty1, total_executed_qty2=order_info.executed_qty2, \
                                                        avg_price1=order_info.avg_price1, avg_price2=order_info.avg_price2, total_fees1=order_info.fees1, total_fees2=order_info.fees2)
                                                        
                all_allocations.extend(allocations)
            
            elif len(long_orders) == 0 and len(short_orders) > 0:
                ## Processing only short orders - simple FIFO allocation
                msg_ = f"Processing only short orders: {len(short_orders)} with FIFO allocation"
                configObject.masterlog.get_logger("child_order_allocation", "info")(msg_)
                
                allocations = self.allocate_execution_fifo(parent_order_id=parent_order_id, child_order_ids=short_orders, total_executed_qty1=order_info.executed_qty1, total_executed_qty2=order_info.executed_qty2, \
                                                        avg_price1=order_info.avg_price1, avg_price2=order_info.avg_price2, total_fees1=order_info.fees1, total_fees2=order_info.fees2)

                all_allocations.extend(allocations)
            
            else:
                """
                Issues:
                    1. If the order placed < minimum dollar quantity, then the avg exec price will be 0.
                """
                ## Processing both long and short orders - use new comprehensive netting logic
                msg_ = f"Processing mixed long and short orders with comprehensive symbol-wise netting. Long orders: {len(long_orders)}, Short orders: {len(short_orders)}"
                configObject.masterlog.get_logger("child_order_allocation", "info")(msg_)
                
                # Perform comprehensive netting across all orders
                remaining_order_ids, netted_allocations, remaining_quantities = self.perform_order_netting(all_child_order_ids, order_info)
                
                # Combine netted and FIFO allocations properly
                combined_allocations = self.combine_netted_and_fifo_allocations(all_child_order_ids, netted_allocations, remaining_order_ids, remaining_quantities, parent_order_id, order_info)
                all_allocations.extend(combined_allocations)
            
            # Update child order execution information
            self.update_child_order_executions(all_allocations, all_child_order_ids)

            ##
            self.cleanup_parent_order_data(parent_order_id)
            
            msg_ = f"Completed processing grouping order: {parent_order_id}, Total allocations: {len(all_allocations)}"
            configObject.masterlog.get_logger("child_order_allocation", "info")(msg_)
            
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = f"Error processing completed grouping order {parent_order_id}: {e}"
            msg_ += f"\n{tb}"
            configObject.masterlog.get_logger("child_order_allocation", "critical")(msg_)

    def grouping_orders(self):
        last_order_update_time = time.time()
        last_order_sent_time = time.time()
        while self.KEEP_GROUPING_THREAD_RUNNING:
            try:
                now_time = time.time()
                now_time_floor = math.floor(now_time)

                grouping_order_info : GroupingOrderParams = self.get_grouping_order_info()

                if ((now_time_floor % grouping_order_info.grouping_order_interval) == grouping_order_info.grouping_order_offset) and (now_time_floor != last_order_sent_time):
                    ## Concat and place orders here
                    last_order_sent_time = now_time_floor
                    self.place_grouping_orders()

                if (now_time - last_order_update_time) > grouping_order_info.grouping_order_update_interval:
                    last_order_update_time = now_time
                    self.update_grouping_order_info()
                
                time.sleep(0.1) # sleep for 100ms

            except:
                pass

    def get_grouping_order_info(self):
        with self.lock_grouping_order_info:
            return GroupingOrderParams(grouping_order_interval=self.grouping_order_interval, grouping_order_offset=self.grouping_order_offset, grouping_order_update_interval=self.grouping_order_update_interval)
            
    
    def update_grouping_params(self, grouping_order_interval: int, grouping_order_offset: int, grouping_order_update_interval: int):
        with self.lock_grouping_order_info:
            self.grouping_order_interval = grouping_order_interval
            self.grouping_order_offset = grouping_order_offset
            self.grouping_order_update_interval = grouping_order_update_interval


