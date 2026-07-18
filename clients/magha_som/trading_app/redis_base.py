
import redis
import time
import json
from typing import List, Optional, Dict
from dataclasses import asdict, fields
from enum import Enum
import traceback as tb
import datetime as dt

from config import configObject
from .base import Base
from .trading_utils import ClientOrderInfoMleg, ParentOrderRetryTracker
from utils.zmq_server_schema import SideEnum, OrderInfo, OrderInfoMleg, TradeObjectStatus, OrderStatusState, OrderExecType, VaisakhaSomOrderMleg


class RedisBase(Base):
    _initialized = False
    
    def __init__(self):
        # Prevent reinitialization if already initialized
        if RedisBase._initialized:
            return
            
        super().__init__()
        self.redis_tx_log = "redis_tx"
        self.order_key_prefix = "order:"
        self.order_set_key = "order_ids"
        self.connect_redis()
        
        # Mark as initialized
        RedisBase._initialized = True
    
    def connect_redis(self):
        self.redis_client = redis.Redis(host=configObject.redis_host, port=configObject.redis_port, db=configObject.redis_dbnum, socket_timeout=1, retry_on_timeout=True, socket_keepalive=True, decode_responses=True)

    def check_and_reconnect(self):
        try:
            # Check connection with ping
            if self.redis_client.ping():
                configObject.masterlog.get_logger(self.redis_tx_log, "info")("Connected to Redis.")
                return True
        except (redis.ConnectionError, redis.TimeoutError) as e:
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Connection failed: {e}")
        
        # Attempt to reconnect
        configObject.masterlog.get_logger(self.redis_tx_log, "info")("Attempting to reconnect to Redis...")
        try:
            self.redis_client = self.connect_redis()
            if self.redis_client.ping():
                configObject.masterlog.get_logger(self.redis_tx_log, "info")("Reconnected successfully.")
                return self.redis_client
        except Exception as e:
            configObject.masterlog.get_logger(self.redis_tx_log, "critical")(f"Reconnection failed: {e}")

        return None
    
    def close_redis_connection(self):
        self.redis_client.close()

    ##
    def dump_lv_order(self, order_id: str, status: int, hours: float = 12) -> None:
        """
        Store the custom order ID used to place order to treadfi. under its own key with a 12-hour TTL,
        and add it to the sorted set for time-based queries.
        
        Status:
            0 = Order is sent
            1 = Ack/Open
            2 = Filled/Closed
        """
        key = f"{self.order_key_prefix}{order_id}"
        ttl_seconds = int(hours * 3600)
        now_ts = time.time()

        # Store order data as JSON with status information
        order_data = {
            "order_id": order_id,
            "status": status,
            "timestamp": now_ts
        }

        # Use individual commands instead of pipeline for thread safety
        self.redis_client.set(key, json.dumps(order_data), ex=ttl_seconds)
        self.redis_client.zadd(self.order_set_key, {order_id: now_ts})

    ##
    def get_all_lv_orders(self, status: List[int]) -> List[str]:
        """
        Return all order IDs that still exist with the specified status (and prune expired ones from the ZSET).
        """
        all_ids = self.redis_client.zrange(self.order_set_key, 0, -1)
        if not all_ids:
            return []

        valid = []
        stale_entries = []
        
        # Use individual commands instead of pipeline for thread safety
        for oid in all_ids:
            order_data = self.redis_client.get(f"{self.order_key_prefix}{oid}")
            if order_data is not None:
                try:
                    parsed_data = json.loads(order_data)
                    if parsed_data.get("status") in status:
                        valid.append(oid)
                except (json.JSONDecodeError, KeyError):
                    # Handle legacy data format (just order_id string)
                    if order_data == oid:
                        valid.append(oid)
            else:
                # Mark for cleanup
                stale_entries.append(oid)
        
        # Clean up stale entries
        for oid in stale_entries:
            self.redis_client.zrem(self.order_set_key, oid)
            
        return valid

    ##
    def get_recent_lv_orders(self, status: List[int], hours: float = 1.0) -> List[str]:
        """
        Return all order IDs created in the last `hours` hours (default 1h)
        that still exist with the specified status, pruning stale ZSET entries on the way.
        """
        now_ts = time.time()
        cutoff = now_ts - hours * 3600

        recent_ids = self.redis_client.zrangebyscore(self.order_set_key, cutoff, now_ts)
        if not recent_ids:
            return []

        valid = []
        stale_entries = []
        
        # Use individual commands instead of pipeline for thread safety
        for oid in recent_ids:
            order_data = self.redis_client.get(f"{self.order_key_prefix}{oid}")
            if order_data is not None:
                try:
                    parsed_data = json.loads(order_data)
                    if parsed_data.get("status") in status:
                        valid.append(oid)
                except (json.JSONDecodeError, KeyError):
                    # Handle legacy data format (just order_id string)
                    if order_data == oid:
                        valid.append(oid)
            else:
                # Mark for cleanup
                stale_entries.append(oid)
        
        # Clean up stale entries
        for oid in stale_entries:
            self.redis_client.zrem(self.order_set_key, oid)
            
        return valid

    ##
    # Helper method for dynamic dataclass serialization
    def _serialize_dataclass_for_redis(self, dataclass_instance) -> dict:
        """
        Helper method to dynamically convert dataclass to dict suitable for Redis storage.
        Handles enum conversion automatically.
        """
        order_dict = asdict(dataclass_instance)
        
        # Convert enum values to strings for JSON serialization
        for field_name, field_value in order_dict.items():
            if hasattr(field_value, 'value'):  # Check if it's an enum
                order_dict[field_name] = field_value.value
        
        return order_dict

    def _deserialize_dataclass_from_redis(self, data_dict: dict, dataclass_type, enum_fields: dict = None) -> object:
        """
        Helper method to dynamically convert dict back to dataclass.
        
        Args:
            data_dict: Dictionary loaded from Redis
            dataclass_type: The dataclass type to create
            enum_fields: Dictionary mapping field names to their enum types
        """
        if enum_fields:
            for field_name, enum_type in enum_fields.items():
                if field_name in data_dict:
                    data_dict[field_name] = enum_type(data_dict[field_name])
        
        return dataclass_type(**data_dict)

    def _auto_deserialize_dataclass_from_redis(self, data_dict: dict, dataclass_type) -> object:
        """
        Advanced helper method that automatically detects enum fields from dataclass annotations.
        This is the most dynamic approach that requires no manual enum field specification.
        """
        # Get field annotations from the dataclass
        dataclass_fields = fields(dataclass_type)
        
        for field in dataclass_fields:
            field_name = field.name
            field_type = field.type
            
            # Check if the field type is an Enum or subclass of Enum
            if field_name in data_dict and hasattr(field_type, '__bases__'):
                if any(issubclass(base, Enum) for base in field_type.__bases__ if isinstance(base, type)):
                    data_dict[field_name] = field_type(data_dict[field_name])
                elif issubclass(field_type, Enum):
                    data_dict[field_name] = field_type(data_dict[field_name])
        
        return dataclass_type(**data_dict)
        
    ##
    def _safe_serialize_for_json(self, obj, _visited_ids=None):
        """
        Convert arbitrary Python objects into JSON-serializable structures.
        - Enums -> enum.value
        - datetime/date/time -> ISO format
        - Objects -> their public attributes (non-callable, not starting with "_")
        - Containers (dict, list, tuple, set) handled recursively
        Circular references are avoided via an internal visited set.
        """
        if _visited_ids is None:
            _visited_ids = set()

        # Primitive types
        if obj is None or isinstance(obj, (bool, int, float, str)):
            return obj

        # Enums
        if hasattr(obj, "value") and isinstance(getattr(obj, "value"), (str, int, float)) and isinstance(obj, Enum):
            return obj.name.lower()

        # Datetime-like
        if isinstance(obj, (dt.datetime, dt.date, dt.time)):
            try:
                return obj.isoformat()
            except Exception:
                return str(obj)

        # Dict
        if isinstance(obj, dict):
            return {str(self._safe_serialize_for_json(k, _visited_ids)): self._safe_serialize_for_json(v, _visited_ids) for k, v in obj.items()}

        # Iterables
        if isinstance(obj, (list, tuple, set)):
            return [self._safe_serialize_for_json(v, _visited_ids) for v in obj]
            
        # Prevent circular refs
        oid = id(obj)
        if oid in _visited_ids:
            return None
        _visited_ids.add(oid)

        # Generic object: serialize public attributes
        try:
            attrs = {}
            for attr, value in vars(obj).items():
                if attr.startswith("_"):
                    continue
                if callable(value):
                    continue
                attrs[attr] = self._safe_serialize_for_json(value, _visited_ids)
            return attrs
        except Exception:
            # Fallback to string representation
            try:
                return str(obj)
            except Exception:
                return None


    def _get_nested_value(self, data: dict, path: str):
        """
        Retrieve nested value from dict using dot-separated path (e.g., "leg1_info.symbol").
        Returns None for missing keys along the path.
        """
        if not isinstance(path, str) or not path:
            return None
        curr = data
        for part in path.split('.'):
            if isinstance(curr, dict) and part in curr:
                curr = curr[part]
            else:
                return None
        return curr

    ##
    # ClientOrderInfoMleg functions (multi-leg orders)
    def dump_child_order_info_mleg(self, order_info: ClientOrderInfoMleg, ttl_hours: float = 24.0) -> None:
        """
        Store ClientOrderInfoMleg dataclass in Redis with TTL.
        Key format: child_order_info_mleg:{client_order_id}.
        """
        assert ttl_hours >= 24.0, "TTL must be at least 24 hours"
        key = f"child_order_info_mleg:{order_info.client_order_id}"
        ttl_seconds = int(ttl_hours * 3600)

        try:
            # Convert dataclass to dict dynamically using helper method
            order_dict = self._serialize_dataclass_for_redis(order_info)
            self.redis_client.set(key, json.dumps(order_dict), ex=ttl_seconds)
            configObject.masterlog.get_logger(self.redis_tx_log, "info")(f"Stored ClientOrderInfoMleg for {order_info.client_order_id}")
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to store ClientOrderInfoMleg {order_info.client_order_id}: {e}\n{tb_}")

    def load_child_order_info_mleg(self, client_order_id: str) -> Optional[ClientOrderInfoMleg]:
        """
        Load ClientOrderInfoMleg dataclass from Redis.
        Returns None if not found or error occurs.
        
        This function demonstrates three approaches for dynamic deserialization:
        1. Manual enum field specification (most explicit)
        2. Auto-detection of enum fields (most dynamic)
        3. Mixed approach for complex cases
        """
        key = f"child_order_info_mleg:{client_order_id}"
        
        try:
            data = self.redis_client.get(key)
            if data is None:
                return None
            
            order_dict = json.loads(data)
            
            # Approach 1: Manual enum field specification (current implementation)
            enum_fields = {
                "side1": SideEnum,
                "side2": SideEnum
            }
            return self._deserialize_dataclass_from_redis(order_dict, ClientOrderInfoMleg, enum_fields)
            
            # Approach 2: Fully automatic enum detection (alternative)
            # return self._auto_deserialize_dataclass_from_redis(order_dict, ClientOrderInfoMleg)
            
            # Approach 3: Hybrid approach - copy the dict to avoid modifying original
            # order_dict_copy = order_dict.copy()
            # return self._auto_deserialize_dataclass_from_redis(order_dict_copy, ClientOrderInfoMleg)
            
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to load ClientOrderInfoMleg {client_order_id}: {e}\n{tb_}")
            return None

    def delete_child_order_info_mleg(self, client_order_id: str) -> bool:
        """
        Delete ClientOrderInfoMleg from Redis.
        Returns True if deleted, False if not found or error.
        """
        key = f"child_order_info_mleg:{client_order_id}"
        
        try:
            result = self.redis_client.delete(key)
            if result:
                configObject.masterlog.get_logger(self.redis_tx_log, "info")(f"Deleted ClientOrderInfoMleg for {client_order_id}")
                return True
            else:
                configObject.masterlog.get_logger(self.redis_tx_log, "warning")(f"ClientOrderInfoMleg {client_order_id} not found for deletion")
                return False
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to delete ClientOrderInfoMleg {client_order_id}: {e}\n{tb_}")
            return False
    
    def load_all_child_order_info_mlegs(self) -> Dict[str, ClientOrderInfoMleg]:
        """
        Load all ClientOrderInfoMleg dataclasses from Redis.
        Returns a dictionary of client_order_id -> ClientOrderInfoMleg.
        """
        try:
            all_mlegs = {}
            all_keys = self.redis_client.keys("child_order_info_mleg:*")
            for key in all_keys:
                client_order_id = key.split(":")[1]
                mleg = self.load_child_order_info_mleg(client_order_id)
                if mleg:
                    all_mlegs[client_order_id] = mleg
            return all_mlegs
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to load all ClientOrderInfoMleg dataclasses: {e}\n{tb_}")
            return {}

    ##
    # Child order to parent order mapping functions
    def store_child_parent_mapping(self, child_order_id: str, parent_order_id: str, ttl_hours: float = 750.0) -> None:
        """
        Store mapping between client_order_id and parent_order_id.
        Key format: parent_child_map:{client_order_id}
        """
        key = f"child_parent_map:{child_order_id}"
        ttl_seconds = int(ttl_hours * 3600)
        
        try:
            self.redis_client.set(key, parent_order_id, ex=ttl_seconds)
            configObject.masterlog.get_logger(self.redis_tx_log, "info")(f"Stored parent mapping: {child_order_id} -> {parent_order_id}")
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to store parent mapping {child_order_id} -> {parent_order_id}: {e}\n{tb_}")

    def load_child_parent_order_id(self, child_order_id: str) -> Optional[str]:
        """
        Load parent_order_id for a given client_order_id.
        Returns None if not found or error occurs.
        """
        key = f"child_parent_map:{child_order_id}"
        
        try:
            parent_order_id = self.redis_client.get(key)
            return parent_order_id
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to load parent order ID for {child_order_id}: {e}\n{tb_}")
            return None

    def load_all_child_parent_order_ids(self) -> Dict[str, str]:
        """
        Load all child-parent mappings from Redis.
        Returns a dictionary of child_order_id -> parent_order_id.
        """
        try:
            all_keys = self.redis_client.keys("child_parent_map:*")
            return {key.split(":")[1]: self.load_child_parent_order_id(key.split(":")[1]) for key in all_keys}
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to load all child-parent mappings: {e}\n{tb_}")
            return {}

    def delete_child_parent_mapping(self, child_order_id: str) -> bool:
        """
        Delete parent-child mapping from Redis.
        Returns True if deleted, False if not found or error.

        This function is used when parent order is completed/cancelled. As long parent order is open, we need to keep the child order info.
        Also used in reconciliation to get all open child orders.
        """
        key = f"child_parent_map:{child_order_id}"
        
        try:
            result = self.redis_client.delete(key)
            if result:
                configObject.masterlog.get_logger(self.redis_tx_log, "info")(f"Deleted parent mapping for {child_order_id}")
                return True
            else:
                configObject.masterlog.get_logger(self.redis_tx_log, "warning")(f"Parent mapping for {child_order_id} not found for deletion")
                return False
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to delete parent mapping for {child_order_id}: {e}\n{tb_}")
            return False
    
    def load_all_child_parent_mappings(self) -> Dict[str, str]:
        """
        Load all child-parent mappings from Redis.
        Returns a dictionary of child_order_id -> parent_order_id.
        """
        try:
            all_mappings = {}
            all_keys = self.redis_client.keys("child_parent_map:*")
            for key in all_keys:
                child_order_id = key.split(":")[1]
                parent_order_id = self.load_child_parent_order_id(child_order_id)
                if parent_order_id:
                    all_mappings[child_order_id] = parent_order_id
            return all_mappings
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to load all child-parent mappings: {e}\n{tb_}")
            return {}

    ##
    # Parent order to children list mapping functions
    def store_parent_children_list(self, parent_order_id: str, client_order_ids: List[str], ttl_hours: float = 24.0) -> None:
        """
        Store list of client_order_ids for a given parent_order_id.
        Key format: parent_children:{parent_order_id}
        """
        key = f"parent_children:{parent_order_id}"
        ttl_seconds = int(ttl_hours * 3600)
        
        try:
            self.redis_client.set(key, json.dumps(client_order_ids), ex=ttl_seconds)
            configObject.masterlog.get_logger(self.redis_tx_log, "info")(f"Stored children list for parent {parent_order_id}: {client_order_ids}")
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to store children list for parent {parent_order_id}: {e}\n{tb_}")

    def load_parent_children_list(self, parent_order_id: str) -> Optional[List[str]]:
        """
        Load list of client_order_ids for a given parent_order_id.
        Returns None if not found or error occurs.
        """
        key = f"parent_children:{parent_order_id}"
        
        try:
            data = self.redis_client.get(key)
            if data is None:
                return None
            
            return json.loads(data)
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to load children list for parent {parent_order_id}: {e}\n{tb_}")
            return None

    def delete_parent_children_list(self, parent_order_id: str) -> bool:
        """
        Delete parent-children list mapping from Redis.
        Returns True if deleted, False if not found or error.
        """
        key = f"parent_children:{parent_order_id}"
        
        try:
            result = self.redis_client.delete(key)
            if result:
                configObject.masterlog.get_logger(self.redis_tx_log, "info")(f"Deleted children list for parent {parent_order_id}")
                return True
            else:
                configObject.masterlog.get_logger(self.redis_tx_log, "warning")(f"Children list for parent {parent_order_id} not found for deletion")
                return False
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to delete children list for parent {parent_order_id}: {e}\n{tb_}")
            return False
        
    def load_all_parent_children_mappings(self) -> Dict[str, List[str]]:
        """
        Load all parent-children mappings from Redis.
        Returns a dictionary of parent_order_id -> list of client_order_ids.
        """
        try:
            all_mappings = {}
            all_keys = self.redis_client.keys("parent_children:*")
            for key in all_keys:
                parent_order_id = key.split(":")[1]
                client_order_ids = self.load_parent_children_list(parent_order_id)
                if client_order_ids:
                    all_mappings[parent_order_id] = client_order_ids
            return all_mappings

        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to load all parent-children mappings: {e}\n{tb_}")
            return {}

    ##
    # Parent order retry tracker functions
    def dump_parent_order_retry_tracker(self, retry_tracker: ParentOrderRetryTracker, ttl_hours: float = 3.0) -> None:
        """
        Store ParentOrderRetryTracker dataclass in Redis with TTL.
        Key format: parent_order_retry_tracker:{parent_order_id}
        """
        key = f"parent_order_retry_tracker:{retry_tracker.parent_order_id}"
        ttl_seconds = int(ttl_hours * 3600)
        
        try:
            # Convert dataclass to dict dynamically using helper method
            tracker_dict = self._serialize_dataclass_for_redis(retry_tracker)
            
            # Convert datetime objects to ISO format strings for JSON serialization
            if 'last_retry_time' in tracker_dict:
                tracker_dict['last_retry_time'] = tracker_dict['last_retry_time'].isoformat()
            if 'order_sent_time' in tracker_dict:
                tracker_dict['order_sent_time'] = tracker_dict['order_sent_time'].isoformat()
            
            self.redis_client.set(key, json.dumps(tracker_dict), ex=ttl_seconds)
            configObject.masterlog.get_logger(self.redis_tx_log, "info")(f"Stored ParentOrderRetryTracker for {retry_tracker.parent_order_id}")
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to store ParentOrderRetryTracker {retry_tracker.parent_order_id}: {e}\n{tb_}")

    def load_parent_order_retry_tracker(self, parent_order_id: str) -> Optional[ParentOrderRetryTracker]:
        """
        Load ParentOrderRetryTracker dataclass from Redis.
        Returns None if not found or error occurs.
        """
        key = f"parent_order_retry_tracker:{parent_order_id}"
        
        try:
            data = self.redis_client.get(key)
            if data is None:
                return None
            
            tracker_dict = json.loads(data)
            
            # Convert ISO format strings back to datetime objects
            if 'last_retry_time' in tracker_dict and tracker_dict['last_retry_time']:
                tracker_dict['last_retry_time'] = dt.datetime.fromisoformat(tracker_dict['last_retry_time'])
            if 'order_sent_time' in tracker_dict and tracker_dict['order_sent_time']:
                tracker_dict['order_sent_time'] = dt.datetime.fromisoformat(tracker_dict['order_sent_time'])
            
            # Convert enum values back to enum objects
            enum_fields = {
                "side1": SideEnum,
                "side2": SideEnum
            }
            return self._deserialize_dataclass_from_redis(tracker_dict, ParentOrderRetryTracker, enum_fields)
            
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to load ParentOrderRetryTracker {parent_order_id}: {e}\n{tb_}")
            return None

    def delete_parent_order_retry_tracker(self, parent_order_id: str) -> bool:
        """
        Delete ParentOrderRetryTracker from Redis.
        Returns True if deleted, False if not found or error.
        """
        key = f"parent_order_retry_tracker:{parent_order_id}"
        
        try:
            result = self.redis_client.delete(key)
            if result:
                configObject.masterlog.get_logger(self.redis_tx_log, "info")(f"Deleted ParentOrderRetryTracker for {parent_order_id}")
                return True
            else:
                configObject.masterlog.get_logger(self.redis_tx_log, "warning")(f"ParentOrderRetryTracker {parent_order_id} not found for deletion")
                return False
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to delete ParentOrderRetryTracker {parent_order_id}: {e}\n{tb_}")
            return False
    
    def load_all_parent_order_retry_trackers(self) -> Dict[str, ParentOrderRetryTracker]:
        """
        Load all ParentOrderRetryTracker dataclasses from Redis.
        Returns a dictionary of parent_order_id -> ParentOrderRetryTracker.
        """
        try:
            all_trackers = {}
            all_keys = self.redis_client.keys("parent_order_retry_tracker:*")
            for key in all_keys:
                parent_order_id = key.split(":")[1]
                tracker : Optional[ParentOrderRetryTracker] = self.load_parent_order_retry_tracker(parent_order_id)
                if tracker:
                    tracker.last_retry_time = dt.datetime.now()
                    tracker.order_sent_time = dt.datetime.now()
                    all_trackers[parent_order_id] = tracker

            return all_trackers
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to load all ParentOrderRetryTracker dataclasses: {e}\n{tb_}")
            return {}

    ##
    # OrderInfoMleg functions
    def dump_order_info_mleg(self, order_info: OrderInfoMleg, ttl_hours: float = 7200.0) -> None:
        """
        Store Client Order ID -> OrderInfoMleg dataclass in Redis with TTL.
        Key format: order_info_mleg:{order_id}
        """
        key = f"order_info_mleg:{order_info.order_id}"
        ttl_seconds = int(ttl_hours * 3600)
        
        try:
            # Convert dataclass to dict dynamically using helper method
            order_dict = self._serialize_dataclass_for_redis(order_info)
            
            # Convert datetime object to ISO format string for JSON serialization
            if 'updated_time' in order_dict and order_dict['updated_time']:
                order_dict['updated_time'] = order_dict['updated_time'].isoformat()
            
            self.redis_client.set(key, json.dumps(order_dict), ex=ttl_seconds)
            configObject.masterlog.get_logger(self.redis_tx_log, "info")(f"Stored OrderInfoMleg for {order_info.order_id}")
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to store OrderInfoMleg {order_info.order_id}: {e}\n{tb_}")

    def load_order_info_mleg(self, order_id: str) -> Optional[OrderInfoMleg]:
        """
        Load OrderInfoMleg dataclass from Redis.
        Returns None if not found or error occurs.
        """
        key = f"order_info_mleg:{order_id}"
        
        try:
            data = self.redis_client.get(key)
            if data is None:
                return None
            
            order_dict = json.loads(data)
            
            # Convert ISO format string back to datetime object
            if 'updated_time' in order_dict and order_dict['updated_time']:
                order_dict['updated_time'] = dt.datetime.fromisoformat(order_dict['updated_time'])
            
            # Manual enum field specification for OrderInfoMleg
            enum_fields = {
                "trd_obj_status": TradeObjectStatus,
                "raw_order_status": OrderStatusState,
                "exec_type": OrderExecType,
                "side1": SideEnum
            }
            return self._deserialize_dataclass_from_redis(order_dict, OrderInfoMleg, enum_fields)
            
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to load OrderInfoMleg {order_id}: {e}\n{tb_}")
            return None

    def delete_order_info_mleg(self, order_id: str) -> bool:
        """
        Delete OrderInfoMleg from Redis.
        Returns True if deleted, False if not found or error.
        """
        key = f"order_info_mleg:{order_id}"
        
        try:
            result = self.redis_client.delete(key)
            if result:
                configObject.masterlog.get_logger(self.redis_tx_log, "info")(f"Deleted OrderInfoMleg for {order_id}")
                return True
            else:
                configObject.masterlog.get_logger(self.redis_tx_log, "warning")(f"OrderInfoMleg {order_id} not found for deletion")
                return False
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to delete OrderInfoMleg {order_id}: {e}\n{tb_}")
            return False

    ##
    # OrderInfo (single-leg) functions
    def dump_order_info_sleg(self, order_info: OrderInfo, ttl_hours: float = 7200.0) -> None:
        """
        Store Client Order ID -> OrderInfo (single-leg) dataclass in Redis with TTL.
        Key format: order_info_sleg:{order_id}
        """
        key = f"order_info_sleg:{order_info.order_id}"
        ttl_seconds = int(ttl_hours * 3600)

        try:
            order_dict = self._serialize_dataclass_for_redis(order_info)

            if 'updated_time' in order_dict and order_dict['updated_time']:
                order_dict['updated_time'] = order_dict['updated_time'].isoformat()

            self.redis_client.set(key, json.dumps(order_dict), ex=ttl_seconds)
            configObject.masterlog.get_logger(self.redis_tx_log, "info")(f"Stored OrderInfo for {order_info.order_id}")
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to store OrderInfo {order_info.order_id}: {e}\n{tb_}")

    def load_order_info_sleg(self, order_id: str) -> Optional[OrderInfo]:
        """
        Load OrderInfo (single-leg) dataclass from Redis.
        Returns None if not found or error occurs.
        """
        key = f"order_info_sleg:{order_id}"

        try:
            data = self.redis_client.get(key)
            if data is None:
                return None

            order_dict = json.loads(data)

            if 'updated_time' in order_dict and order_dict['updated_time']:
                order_dict['updated_time'] = dt.datetime.fromisoformat(order_dict['updated_time'])

            enum_fields = {
                "trd_obj_status": TradeObjectStatus,
                "raw_order_status": OrderStatusState,
                "exec_type": OrderExecType,
                "side": SideEnum
            }
            return self._deserialize_dataclass_from_redis(order_dict, OrderInfo, enum_fields)

        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to load OrderInfo {order_id}: {e}\n{tb_}")
            return None

    def delete_order_info_sleg(self, order_id: str) -> bool:
        """
        Delete OrderInfo (single-leg) from Redis.
        Returns True if deleted, False if not found or error.
        """
        key = f"order_info_sleg:{order_id}"

        try:
            result = self.redis_client.delete(key)
            if result:
                configObject.masterlog.get_logger(self.redis_tx_log, "info")(f"Deleted OrderInfo for {order_id}")
                return True
            else:
                configObject.masterlog.get_logger(self.redis_tx_log, "warning")(f"OrderInfo {order_id} not found for deletion")
                return False
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to delete OrderInfo {order_id}: {e}\n{tb_}")
            return False


    def dump_raw_parent_order_info(self, parent_order_id: str, dict_data: dict, ttl_hours: float = 24.0) -> None:
        """
        Store parent order info in Redis with TTL.
        Key format: parent_order_info:{parent_order_id}
        """
        key = f"parent_order_info:{parent_order_id}"
        ttl_seconds = int(ttl_hours * 3600)
        
        try:
            self.redis_client.set(key, json.dumps(dict_data), ex=ttl_seconds)
            configObject.masterlog.get_logger(self.redis_tx_log, "info")(f"Stored parent order info for {parent_order_id}")
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to store parent order info for {parent_order_id}: {e}\n{tb_}")


    def load_raw_parent_order_info(self, parent_order_id: str) -> Optional[dict]:
        """
        Load parent order info from Redis.
        Returns None if not found or error occurs.
        """
        key = f"parent_order_info:{parent_order_id}"
        
        try:
            data = self.redis_client.get(key)
            if data is None:
                return None
            
            return json.loads(data)
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to load parent order info for {parent_order_id}: {e}\n{tb_}")
            return None

    def dump_place_order_info(self, order_id: str, place_order_info: VaisakhaSomOrderMleg, ttl_hours: float = 24.0) -> None:
        key = f"place_order_info:{order_id}"
        ttl_seconds = int(ttl_hours * 3600)
        try:
            info_dict = self._safe_serialize_for_json(place_order_info)
            info_dict["order_sent_time"] = dt.datetime.now().isoformat()
            self.redis_client.set(key, json.dumps(info_dict), ex=ttl_seconds)
            configObject.masterlog.get_logger(self.redis_tx_log, "info")(f"Stored place order info for {order_id}")
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to store place order info for {order_id}: {e}\n{tb_}")

    def load_place_order_info(self, order_id: str, key=None) -> Optional[dict]:
        """
        Load stored place-order info. If `key` is provided (string path like "leg1_info.symbol"
        or a list of such paths), return only the requested fields as a dict mapping
        path -> value. If `key` is None, return the entire stored dict. Returns None
        when not found or on error.
        """
        redis_key = f"place_order_info:{order_id}"
        try:
            data = self.redis_client.get(redis_key)
            if data is None:
                return None
            d = json.loads(data)

            # No key(s) requested: return entire dict
            if key is None:
                return d

            # Single key path
            if isinstance(key, str):
                return {key: self._get_nested_value(d, key)}

            # List of key paths
            if isinstance(key, list):
                out = {}
                for k in key:
                    out[k] = self._get_nested_value(d, k)
                return out

            # Unsupported key type
            return None
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to load place order info for {order_id}: {e}\n{tb_}")
            return None

    def delete_place_order_info(self, order_id: str) -> bool:
        """
        Delete stored place order info for given order_id.
        Returns True if deleted, False if not found or error.
        """
        key = f"place_order_info:{order_id}"
        try:
            result = self.redis_client.delete(key)
            if result:
                configObject.masterlog.get_logger(self.redis_tx_log, "info")(f"Deleted place order info for {order_id}")
                return True
            else:
                configObject.masterlog.get_logger(self.redis_tx_log, "warning")(f"Place order info {order_id} not found for deletion")
                return False
        except Exception as e:
            self.check_and_reconnect()
            tb_ = tb.format_exc()
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Failed to delete place order info for {order_id}: {e}\n{tb_}")
            return False