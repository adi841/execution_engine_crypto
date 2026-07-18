
import websocket
import json
import os
import time
import threading
import traceback
import datetime as dt
from config import configObject

from collections import namedtuple
from utils.zmq_server_schema import OrderStatusState, OrderExecType
from .base import Base

PairOrderInfo = namedtuple("PairOrderInfo", ["sent_qty1", "sent_qty2", "side1", "side2", "executed_qty1", "executed_qty2", "avg_price1", "avg_price2", "remaining_qty1", "remaining_qty2", "fee1", "fee2"])

token = os.getenv("TREADFI_API_KEY")
class TreadFiOrderUpdateHandler(Base):
    def __init__(self):
        super().__init__()

    def on_message(self, ws, message):
        """
        Callback executed when message is received from websocket. 
        
        Processes the data and writes to database after few seconds

        Parameters
        ----------
        message: str
            Message received from websocket
        """
        msg_ = f"on_message: {message}"
        configObject.masterlog.get_logger("treadfi_ws", "debug")(msg_)
        if isinstance(message, str):
            json_message = json.loads(message)
        else:
            json_message = message

        try:
            if json_message["type"] == "order_update":
                data_message = json_message["data"]
                update_type = data_message["update_type"]
                order_info = data_message["order"]

                if update_type == "order_created":
                    self.callback_order_created(order_info)
                elif update_type == "order_activated":
                    self.callback_order_activated(order_info)
                elif update_type == "order_canceled":
                    self.callback_order_canceled(order_info)
                elif update_type == "order_completed":
                    self.callback_order_completed(order_info)
                elif update_type == "order_paused":
                    self.callback_order_paused(order_info)
                elif update_type == "child_order_created":
                    self.callback_child_order_created(order_info)
                elif update_type == "child_order_activated":
                    self.callback_child_order_activated(order_info)
                elif update_type == "child_order_canceled":
                    self.callback_child_order_canceled(order_info)
                elif update_type == "child_order_completed":
                    self.callback_child_order_completed(order_info)
                elif update_type == "child_order_fill_received":
                    self.callback_child_order_fill_received(order_info)
                elif update_type in ["child_order_paused"]:
                    pass
                elif update_type == "keep_alive":
                    pass
                else:
                    msg_ = f"Unknown update type: {update_type}"
                    configObject.masterlog.get_logger("treadfi_ws", "error")(msg_)
            
            elif json_message["type"] == "keep_alive":
                pass

            else:
                msg_ = f"Unknown message type: {json_message['type']}"
                configObject.masterlog.get_logger("treadfi_ws", "error")(msg_)

        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Error in on_message: {e}\n{tb_}"
            configObject.masterlog.get_logger("treadfi_ws", "error")(msg_)

    def callback_order_created(self, data_message):
        """Callback for when a parent order is created"""
        order_id = data_message.get("custom_order_id", None)
        if order_id is None:
            # Error
            msg_ = f"Order ID is None"
            configObject.masterlog.get_logger("treadfi_ws", "error")(msg_)
            return

        ##
        updated_at = data_message["updated_at"]
        updated_at = dt.datetime.fromisoformat(updated_at)
        if updated_at.tzinfo is not None:
            updated_at = updated_at.replace(tzinfo=None)

        msg_ = f"Order created: {order_id} at {updated_at}"
        configObject.masterlog.get_logger("treadfi_ws", "debug")(msg_)

    def callback_order_activated(self, data_message):
        """Callback for when a parent order becomes active"""
        order_id = data_message.get("custom_order_id", None)
        if order_id is None:
            # Error
            print("Order ID is None")
            return
        
        ##
        updated_at = self.get_updated_at(data_message["updated_at"])
        order_info = self.get_child_order_info(data_message)

        msg_ = f"Order activated: {order_id} at {updated_at}"
        configObject.masterlog.get_logger("treadfi_ws", "debug")(msg_)

        self.update_order_info(order_id=order_id, order_info=order_info, state=OrderStatusState.OPEN, exec_type=OrderExecType.NEW, updated_at=updated_at, status=1)

    def callback_order_canceled(self, data_message):
        """Callback for when a parent order is canceled"""
        order_id = data_message.get("custom_order_id", None)
        if order_id is None:
            # Error
            print("Order ID is None")
            return
        
        ## Status = "canceled"
        updated_at = self.get_updated_at(data_message["updated_at"])
        order_info = self.get_child_order_info(data_message)

        msg_ = f"Order canceled: {order_id} at {updated_at}"
        configObject.masterlog.get_logger("treadfi_ws", "debug")(msg_)

        self.update_order_info(order_id=order_id, order_info=order_info, state=OrderStatusState.CANCELLED, exec_type=OrderExecType.CANCELLED, updated_at=updated_at, status=1)

        ## Pair-netting cancel-confirm (behavior change #3): the runner's held resolve retries on
        ## its own 0.1s cadence and reads this ORDERS_DICT update; the ping below just wakes the
        ## queue immediately (unknown vids no-op, so legacy combos pass through harmlessly).
        try:
            runner = getattr(self, "pn_runner", None)
            if runner is not None:
                runner.notify_venue_complete(order_id)
        except Exception as e:
            configObject.masterlog.get_logger("treadfi_ws", "error")(
                f"pn cancel-confirm notify failed for {order_id}: {e}")


    def callback_order_completed(self, data_message):
        """Callback for when a parent order is completed"""
        order_id = data_message.get("custom_order_id", None)
        if order_id is None:
            # Error
            print("Order ID is None")
            return
        
        ##
        updated_at = self.get_updated_at(data_message["updated_at"])
        order_info = self.get_child_order_info(data_message)

        msg_ = f"Order completed: {order_id} at {updated_at}"
        configObject.masterlog.get_logger("treadfi_ws", "debug")(msg_)

        self.update_order_info(order_id=order_id, order_info=order_info, state=OrderStatusState.CLOSED, exec_type=OrderExecType.CLOSED, updated_at=updated_at, status=1)

        ## Pair-netting early completion: signal the runner (engine settles on the grouping
        ## thread within ~0.1s). custom_order_id == the pn combo vid; unknown vids are ignored
        ## by the runner, so legacy combos pass through harmlessly.
        try:
            runner = getattr(self, "pn_runner", None)
            if runner is not None:
                runner.notify_venue_complete(order_id)
        except Exception as e:
            configObject.masterlog.get_logger("treadfi_ws", "error")(
                f"pn early-complete notify failed for {order_id}: {e}")

    def callback_order_paused(self, data_message):
        """Callback for when a parent order is paused"""
        order_id = data_message.get("custom_order_id", None)
        if order_id is None:
            # Error
            print("Order ID is None")
            return
        
        ##
        msg_ = f"Order paused: {order_id}"
        configObject.masterlog.get_logger("treadfi_ws", "error")(msg_)

    def callback_child_order_created(self, data_message):
        """Callback for when a child order is created"""
        ## Status = "open"
        order_id = data_message.get("custom_order_id", None)
        if order_id is None:
            # Error
            print("Order ID is None")
            return
        
        ##
        updated_at = self.get_updated_at(data_message["updated_at"])
        order_info = self.get_child_order_info(data_message)

        msg_ = f"Child order created: {order_id} at {updated_at}"
        configObject.masterlog.get_logger("treadfi_ws", "debug")(msg_)

        ##
        if order_info is not None:
            self.update_order_info(order_id=order_id, order_info=order_info, state=OrderStatusState.OPEN, exec_type=OrderExecType.NEW, updated_at=updated_at, status=1)

    def callback_child_order_activated(self, data_message):
        """Callback for when a child order becomes active"""
        order_id = data_message.get("custom_order_id", None)
        if order_id is None:
            # Error
            print("Order ID is None")
            return
        
        ##
        updated_at = self.get_updated_at(data_message["updated_at"])
        order_info = self.get_child_order_info(data_message)

        msg_ = f"Child order activated: {order_id} at {updated_at}"
        configObject.masterlog.get_logger("treadfi_ws", "debug")(msg_)

        ##
        if order_info is not None:
            self.update_order_info(order_id=order_id, order_info=order_info, state=OrderStatusState.OPEN, exec_type=OrderExecType.NEW, updated_at=updated_at, status=1)

    def callback_child_order_canceled(self, data_message):
        """Callback for when a child order is canceled"""
        order_id = data_message.get("custom_order_id", None)
        if order_id is None:
            # Error
            print("Order ID is None")
            return
        
        ## Status
        updated_at = self.get_updated_at(data_message["updated_at"])
        order_info = self.get_child_order_info(data_message)

        msg_ = f"Child order canceled: {order_id} at {updated_at}"
        configObject.masterlog.get_logger("treadfi_ws", "debug")(msg_)

        ## Order is still open, but child order is canceled.
        self.update_order_info(order_id=order_id, order_info=order_info, state=OrderStatusState.OPEN, exec_type=OrderExecType.NEW, updated_at=updated_at, status=1)

    def callback_child_order_completed(self, data_message):
        """Callback for when a child order is completed"""
        order_id = data_message.get("custom_order_id", None)
        if order_id is None:
            # Error
            print("Order ID is None")
            return
        
        ##
        updated_at = self.get_updated_at(data_message["updated_at"])
        order_info = self.get_child_order_info(data_message)

        msg_ = f"Child order completed: {order_id} at {updated_at}"
        configObject.masterlog.get_logger("treadfi_ws", "debug")(msg_)

        ## Child order is completed, but parent order is still open.
        self.update_order_info(order_id=order_id, order_info=order_info, state=OrderStatusState.OPEN, exec_type=OrderExecType.TRADE, updated_at=updated_at, status=1)

    def callback_child_order_fill_received(self, data_message):
        """Callback for when a child order receives a fill"""
        order_id = data_message.get("custom_order_id", None)
        if order_id is None:
            # Error
            print("Order ID is None")
            return
        
        ##
        updated_at = self.get_updated_at(data_message["updated_at"])
        order_info = self.get_child_order_info(data_message)

        msg_ = f"Child order fill received: {order_id} at {updated_at}"
        configObject.masterlog.get_logger("treadfi_ws", "debug")(msg_)

        ## Order is still open, child order is partially filled.
        self.update_order_info(order_id=order_id, order_info=order_info, state=OrderStatusState.OPEN, exec_type=OrderExecType.PARTIALLY_FILLED, updated_at=updated_at, status=1)

