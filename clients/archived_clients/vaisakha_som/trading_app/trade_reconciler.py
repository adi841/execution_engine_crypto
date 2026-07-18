
import threading
import requests
import traceback
from abc import ABC, abstractmethod
import aiohttp
import datetime as dt

from .redis_base import RedisBase
from .base import Base
from config import configObject
from utils.zmq_server_schema import TradeObjectStatus

class TradeReconciler(RedisBase, Base):
    def __init__(self):
        super().__init__()
        self.stop_event = threading.Event()
        self.reconcile_lookback = configObject.reconcile_lookback/3600
        self.timeout_notified_orders = set()

    def start_reconcile_thread(self):
        self.reconcile_thread = threading.Thread(target=self.reconcile_thread_run)
        self.reconcile_thread.daemon = True
        self.reconcile_thread.start()

    def reconcile_thread_run(self):
        while not self.stop_event.is_set():
            # Use event.wait() instead of time.sleep() - this can be interrupted immediately
            if self.stop_event.wait(timeout=configObject.reconcile_interval):
                break  # Event was set, time to stop
                
            ##
            msg_ = "Reconciling recent orders"
            configObject.masterlog.get_logger("trade_reconciler", "info")(msg_)

            order_ids = self.get_recent_lv_orders(status=[0, 1], hours=self.reconcile_lookback)
            if len(order_ids) > 0:
                self.reconcile_orders(order_ids)
            else:
                msg_ = "No orders to reconcile"
                configObject.masterlog.get_logger("trade_reconciler", "info")(msg_)
            
            ## Open orders check
            self.open_child_orders_check()

    def reconcile_all_orders(self):
        """
        Reconcile all orders in the redis.

        Used when restarting the reconciliation thread.
        """
        try:
            msg_ = "Reconciling all orders"
            configObject.masterlog.get_logger("trade_reconciler", "info")(msg_)

            all_order_ids = self.get_all_lv_orders(status=[0, 1])
            if len(all_order_ids) > 0:
                self.reconcile_orders(all_order_ids)
            else:
                msg_ = "No orders to reconcile"
                configObject.masterlog.get_logger("trade_reconciler", "info")(msg_)
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = f"Error reconciling all orders: {e}\n{tb}"
            configObject.masterlog.get_logger("trade_reconciler", "error")(msg_)

    def reconcile_orders(self, order_ids: list):
        try:
            url = f"{configObject.base_rest_url}/api/multi_orders/"
            headers = self.get_headers()

            ##
            if isinstance(order_ids, list):
                order_ids_str = ",".join(order_ids)
            else:
                order_ids_str = order_ids

            ##
            params = {
            'include_child_orders': True,
            'custom_order_ids': order_ids_str
            }
        
            response = requests.get(url, headers=headers, params=params)
            if response.status_code in [200, 201]:
                json_response = response.json()
                output = json_response["multi_orders"]
                for order in output:
                    self.parse_rest_order_info(order)
            else:
                msg_ = f"Error getting order status: {response.status_code}. Order id: {order_ids_str}"
                configObject.masterlog.get_logger("trade_reconciler", "error")(msg_)

        except Exception as e:
            tb = traceback.format_exc()
            msg_ = f"Error reconciling orders: {e}\n{tb}"
            configObject.masterlog.get_logger("trade_reconciler", "error")(msg_)
    
    def open_child_orders_check(self):
        try:
            child_parent_order_ids = self.load_all_child_parent_order_ids()
            for child_order_id, parent_order_id in child_parent_order_ids.items():
                if child_order_id in self.timeout_notified_orders:
                    continue

                order_info = self.update_get_order_info(child_order_id, type_="get")
                if order_info is not None and order_info.trd_obj_status == TradeObjectStatus.OPEN:
                    if self.detect_order_timeout(order_info, child_order_id):
                        self.timeout_notified_orders.add(child_order_id)
            
            ##
            msg_ = f"Open child orders: {len(self.timeout_notified_orders)}"
            configObject.masterlog.get_logger("trade_reconciler", "info")(msg_)
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = f"Error checking open child orders: {e}\n{tb}"
            configObject.masterlog.get_logger("trade_reconciler", "error")(msg_)


    def detect_order_timeout(self, *args, **kwargs):
        ## Implemented in trading_client.py
        raise NotImplementedError("Not implemented")

    def close_reconcile_thread(self):
        self.stop_event.set()  # Signal the thread to stop immediately
        self.reconcile_thread.join()

    def parse_rest_order_info(self, raw_order_dict: dict):
        try:
            updated_at = self.get_updated_at(raw_order_dict["updated_at"])

            order_id = raw_order_dict["custom_order_id"]
            order_info = self.get_ws_order_info(order_id)

            msg_ = f"Parsing order info: {order_id}"
            configObject.masterlog.get_logger("trade_reconciler", "info")(msg_)
            
            if (order_info is not None) and (order_info.updated_time > updated_at):
                msg_ = f"Order info is already updated. Skipping... {order_id}"
                configObject.masterlog.get_logger("trade_reconciler", "info")(msg_)
                return

            ##
            order_info = self.get_child_order_info(raw_order_dict)
            if not order_info:
                msg_ = f"No order info found. Skipping... {order_id}"
                configObject.masterlog.get_logger("trade_reconciler", "info")(msg_)
                return

            ##
            state, exec_type, redis_status = self.get_state(raw_order_dict["status"])
            if not state:
                msg_ = f"Invalid status: {raw_order_dict['status']}\n OrderDict: {raw_order_dict}"
                configObject.masterlog.get_logger("trade_reconciler", "error")(msg_)
                return

            ##
            self.update_order_info(order_id=order_id, order_info=order_info, state=state, exec_type=exec_type, updated_at=updated_at, status=redis_status)
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = f"Error parsing order info: {tb}"
            configObject.masterlog.get_logger("trade_reconciler", "error")(msg_)
            return

    def get_order_info_rest(self, order_id: list):
        url = f"{configObject.base_rest_url}/api/multi_orders/"
        headers = self.get_headers()
        payload = {
            'include_child_orders': 'true',
            'custom_order_ids': ",".join(order_id)
        }
        return url, headers, payload

    ##
    async def get_async_order_status_rest(self, order_id: list):
        try:
            timeout = aiohttp.ClientTimeout(total=configObject.request_timeout_config["get_order_detail"])
            session = await self.SESSION
            url, headers, payload = self.get_order_info_rest(order_id)
            order_ids = ",".join(order_id)
            async with session.get(url, params=payload, timeout=timeout) as response:
                status = response.status
                json_response = await response.json()

                msg_ = "Order status: {}".format(json_response)
                configObject.masterlog.get_logger("trade_reconciler", "info")(msg_)

                ##
                if status in [200, 201]:
                    output = json_response["multi_orders"]
                    for order in output:
                        self.parse_rest_order_info(order)

                else:
                    msg_ = "Error getting order status: {}. Order id: {}".format(json_response, order_ids)
                    configObject.masterlog.get_logger("trade_reconciler", "critical")(msg_)
        except:
            tb = traceback.format_exc()
            msg_ = "Error getting order status: {}".format(tb)
            configObject.masterlog.get_logger("trade_reconciler", "critical")(msg_)   
    
    ##
    def update_sync_order_info(self, order_id: list):
        """Update order info synchronously using requests library."""
        import requests
        
        try:
            url, headers, payload = self.get_order_info_rest(order_id)
            timeout = configObject.request_timeout_config.get("get_order_detail", 30)
            
            response = requests.get(url, headers=headers, params=payload, timeout=timeout)
            
            if response.status_code in [200, 201]:
                json_response = response.json()
                msg_ = "Order status: {}".format(json_response)
                configObject.masterlog.get_logger("trade_reconciler", "info")(msg_)
                
                output = json_response["multi_orders"]
                for order in output:
                    self.parse_rest_order_info(order)
            else:
                msg_ = "Error getting order status: {}. Order id: {}".format(response.text, order_id)
                configObject.masterlog.get_logger("trade_reconciler", "critical")(msg_)
                
        except Exception as e:
            import traceback
            tb = traceback.format_exc()
            msg_ = "Error getting order status: {}".format(tb)
            configObject.masterlog.get_logger("trade_reconciler", "critical")(msg_)



    @property
    @abstractmethod
    async def SESSION(self):
        pass
