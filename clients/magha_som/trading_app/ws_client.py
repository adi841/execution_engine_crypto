
import websocket
import json
import os
import time
import threading
import signal
import sys
import datetime as dt
import traceback

from config import configObject
from .ws_order_handler import TreadFiOrderUpdateHandler
from utils.zmq_server_schema import OrderInfoMleg

##
token = os.getenv("TREADFI_API_KEY")

class TreadeFiWebsocket(TreadFiOrderUpdateHandler):
    """
    TreadFi websocket handler class. 
    
    Connects to TreadFi websocket and subscribes to symbols in sub_ls and dumps data to database.    
    """

    def __init__(self):
        super().__init__()
        
        self.ws = None
        self.is_ws_closing = False
        self.reconnect_attempts = 0
        
    def create_ws(self):
        """Create a new WebSocket connection"""
        return websocket.WebSocketApp(
            f'{configObject.base_ws_url}/ws/orders/?token={token}',
            on_open=self.on_open,
            on_close=self.on_close,
            on_message=self.on_message,
            on_error=self.on_error,
            on_ping=self.on_ping,
            on_pong=self.on_pong
        )
        
    def on_open(self, ws):
        """Callback executed when websocket connection is opened"""
        msg_ = "WebSocket connection opened"
        configObject.masterlog.get_logger("treadfi_ws", "info")(msg_)
        self.reconnect_attempts = 0  # Reset counter on successful connection
        
        msg_ = {
            "command": "subscribe",
            "data_type": "user_orders"
        }
        try:
            ws.send(json.dumps(msg_))
            print("Subscribed to user orders")
        except Exception as e:
            print(f"Error sending subscription message: {e}")

    def on_close(self, ws, close_status_code=None, close_msg=None):
        """Callback executed when websocket connection is closed"""
        msg_ = f"WebSocket connection closed. Code: {close_status_code}, Message: {close_msg}"
        configObject.masterlog.get_logger("treadfi_ws", "critical")(msg_)

        ##
        if not self.is_ws_closing:
            self._reconnect_after_delay(3)

    def on_ping(self, ws, message):
        """Handle ping messages"""
        ws.send(json.dumps({"command": "keep_alive"}))
        if isinstance(message, bytes):
            decoded_message = message.decode('utf-8', 'ignore')
            msg_ = f"on_ping: {decoded_message}"
            configObject.masterlog.get_logger("treadfi_ws", "info")(msg_)
    
    def on_pong(self, ws, message):
        """Handle pong messages"""
        msg_ = f"Pong received: {message}"
        configObject.masterlog.get_logger("treadfi_ws", "info")(msg_)
    
    def on_error(self, ws, error):
        """
        Callback executed when error is received from websocket
        
        Handles various error types and schedules reconnection
        """
        if not self.is_ws_closing:
            error_msg = str(error)
            msg_ = f"WebSocket error: {error_msg}"
            configObject.masterlog.get_logger("treadfi_ws", "critical")(msg_)

            ##
            self._reconnect_after_delay(3)

    
    def _reconnect_after_delay(self, delay):
        """Reconnect after specified delay"""
        time.sleep(delay)

        try:
            self.ws.close()
        except Exception as e:
            msg_ = f"Error closing WebSocket: {e}"
            configObject.masterlog.get_logger("treadfi_ws", "error")(msg_)
        
        if self.is_ws_closing:
            return
            
        try:
            msg_ = f"Attempting to reconnect... (attempt {self.reconnect_attempts})"
            configObject.masterlog.get_logger("treadfi_ws", "info")(msg_)
            self.ws = self.create_ws()
            self.ws.run_forever(ping_interval=10, ping_timeout=5, ping_payload=json.dumps({"command": "keep_alive"}))

        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Reconnection failed: {e}\n{tb_}"
            configObject.masterlog.get_logger("treadfi_ws", "critical")(msg_)

    def start_ws(self):
        """Start the WebSocket connection"""
        if self.is_ws_closing:
            msg_ = "WebSocket is closing, cannot start"
            configObject.masterlog.get_logger("treadfi_ws", "critical")(msg_)
            return
            
        try:
            self.ws = self.create_ws()
            msg_ = "Starting WebSocket connection..."
            configObject.masterlog.get_logger("treadfi_ws", "info")(msg_)
            self.ws.run_forever(ping_interval=10, ping_timeout=5, ping_payload=json.dumps({"command": "keep_alive"}))
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Error starting WebSocket: {e}\n{tb_}"
            configObject.masterlog.get_logger("treadfi_ws", "critical")(msg_)
            self._reconnect_after_delay(3)

    def ws_close(self):
        """Close the WebSocket connection gracefully"""
        msg_ = "Closing WebSocket connection..."
        configObject.masterlog.get_logger("treadfi_ws", "info")(msg_)
        self.is_ws_closing = True
        
        if self.ws:
            try:
                self.ws.close()
            except Exception as e:
                msg_ = f"Error closing WebSocket: {e}"
                configObject.masterlog.get_logger("treadfi_ws", "error")(msg_)

    def unsubscribe(self):
        """Unsubscribe from current subscriptions"""
        if self.ws and not self.is_ws_closing:
            try:
                msg = {
                    "command": "unsubscribe",
                    "data_type": "user_orders"
                }
                self.ws.send(json.dumps(msg))
                print("Unsubscribed from user orders")
            except Exception as e:
                print(f"Error unsubscribing: {e}")


if __name__ == "__main__":
    ws = TreadeFiWebsocket()
    try:
        ws.start()
    except KeyboardInterrupt:
        print("Shutting down...")
        ws.close()



