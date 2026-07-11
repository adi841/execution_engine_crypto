
import zmq
import zmq.asyncio
import pickle
from functools import lru_cache
import asyncio
import sys
import random
from zmq.utils.monitor import parse_monitor_message


from config import configObject
from shared_codes.utils.zmq_utils import get_dealer_socket, get_events_dict
from utils.zmq_server_schema import ZmqServerReqMsgType, ResponseStatus, SocketNotConnectedException, MaxRetryException, CancelOrderResponseMsg

class ZMQ_TRADING_CLIENT:
    """
    A class for a ZeroMQ trading client.

    This class provides methods for sending requests to a ZeroMQ server.

    Parameters
    ----------
    identity : str
        The identity of the client.
    router_server_id : str
        The number of the client.

    Attributes
    ----------
    client : zmq.sugar.socket.Socket
        The ZeroMQ socket for the client.
    context : zmq.sugar.context.Context
        The ZeroMQ context for the client.
    """
    def __init__(self, identity, child_model):
        """
        Initialize a ZMQ_TRADING_CLIENT instance.

        Parameters
        ----------
        identity : str
            The identity of the client.
        router_server_id : str
            The number of the client.
        """
        assert isinstance(identity, str), "Identity must be a string"
        
        self.child_model = child_model
        self.identity = identity
        self.get_zmq_client()
        self.is_socket_connected = True
    
    async def async_event_monitoring(self):
        try:
            for _ in range(50):
                msg = await self.client_socket_monitor.recv_multipart(zmq.NOBLOCK) # Add NOBLOCK flag to make it non-blocking
                event = parse_monitor_message(msg)
                
                event_dict = get_events_dict()
                event_zmq = event['event']
                event_name = event_dict.get(event_zmq, "UNKNOWN")
                msg_ = f"{event_name}. Value is: {event['value']}, Address is: {event['endpoint']}"
                configObject.masterlog.get_logger(self.child_model, "info")(msg_)

                # if event_zmq in ['EVENT_CLOSED', 'EVENT_DISCONNECTED']:
                if event_zmq in [zmq.EVENT_CLOSED, zmq.EVENT_DISCONNECTED]:
                    msg_ = f"Socket {event['endpoint']} is disconnected."
                    configObject.masterlog.get_logger(self.child_model, "critical")(msg_)
                    self.is_socket_connected = False
                
                elif event_zmq in [zmq.EVENT_CONNECTED, zmq.EVENT_CONNECT_DELAYED]:
                    msg_ = f"Socket {event['endpoint']} is connected."
                    configObject.masterlog.get_logger(self.child_model, "info")(msg_)
                    self.is_socket_connected = True
        
        except zmq.error.Again as e:
            return None

        except Exception as e:
            import traceback
            tb_ = traceback.format_exc()
            msg_ = f"Exception in event_monitoring: {e} \n {tb_}"
            configObject.masterlog.get_logger(self.child_model, "error")(msg_)


    async def run_monitor(self):
        """
        Run the monitor for the ZeroMQ client.
        """
        await self.async_event_monitoring()
    
    async def send_request(self, req_obj, retry_count=0):
        """
        Send a request to the ZeroMQ server.

        Parameters
        ----------
        **kwargs
            The request parameters to send.

        Returns
        -------
        dict
            The server's reply to the request.

        Examples
        --------
        >>> client = ZMQ_TRADING_CLIENT('client1', '1')
        >>> await client.send_request(req_type="get_order_detail", order_id=tradeObjectModel.order_id)
        """
        ##
        await self.run_monitor()
        if not self.is_socket_connected:
            self.reconnect()
            msg_ = f"Socket is not connected. Reconnecting to server. Not sending request: {req_obj}"
            configObject.masterlog.get_logger(self.child_model, "error")(msg_)
            raise SocketNotConnectedException(msg_, self.child_model)        
        
        ##
        msg_ = f"Sending request to server: {req_obj}"
        configObject.masterlog.get_logger(f"{self.child_model}", "debug")(msg_)

        serialized = pickle.dumps(req_obj)
        try:
            await self.client.send_multipart([serialized])
            reply = await self.client.recv_multipart()
        
        except zmq.error.Again as e:
            msg_ = f"Error while receiving reply from server: {e}"
            configObject.masterlog.get_logger(f"{self.child_model}", "error")(msg_)
            self.reconnect()

            raise Exception(msg_)

        except Exception as e:
            msg_ = f"Error while sending request to server: {e}"
            configObject.masterlog.get_logger(f"{self.child_model}", "error")(msg_)
            self.reconnect()

            raise Exception(msg_)
        
        ###
        reply = pickle.loads(reply[0])
        if reply.status != ResponseStatus.SUCCESS:            
            if reply.type == ZmqServerReqMsgType.PLACE_ORDER:
                msg_ = f"Error while placing order: {req_obj}: {reply}"
                configObject.masterlog.get_logger(f"{self.child_model}", "critical")(msg_)

                if retry_count < configObject.max_retry_config["place_order"]["max_retry"]:
                    await asyncio.sleep(configObject.max_retry_config["place_order"]["retry_interval"])
                    retry_count += 1
                    return await self.send_request(req_obj, retry_count)

                else:
                    raise MaxRetryException(msg_, self.child_model, retry_count)
            
            elif reply.type == ZmqServerReqMsgType.GET_ORDER_DETAILS:
                msg_ = f"Error while getting order details: {req_obj}: {reply}"
                configObject.masterlog.get_logger(f"{self.child_model}", "critical")(msg_)

                if retry_count < configObject.max_retry_config["get_order_detail"]["max_retry"]:
                    await asyncio.sleep(configObject.max_retry_config["get_order_detail"]["retry_interval"])
                    retry_count += 1
                    return await self.send_request(req_obj, retry_count)

                else:
                    raise MaxRetryException(msg_, self.child_model, retry_count)
            
            elif reply.type == ZmqServerReqMsgType.CANCEL_ORDER:
                msg_ = f"Error while cancelling order: {req_obj}: {reply}"
                configObject.masterlog.get_logger(f"{self.child_model}", "critical")(msg_)

                ##
                reply: CancelOrderResponseMsg
                cancel_order_sleep = configObject.max_retry_config["cancel_order"]["retry_interval"]
                cancel_order_sleep = max(cancel_order_sleep, reply.retry_seconds)
                if retry_count < configObject.max_retry_config["cancel_order"]["max_retry"]:
                    await asyncio.sleep(cancel_order_sleep)
                    retry_count += 1
                    return await self.send_request(req_obj, retry_count)

                else:
                    raise MaxRetryException(msg_, self.child_model, retry_count)
            
            elif reply.type == ZmqServerReqMsgType.MODIFY_ORDER:
                msg_ = f"Error while modifying order: {req_obj}: {reply}"
                configObject.masterlog.get_logger(f"{self.child_model}", "critical")(msg_)

                if retry_count < configObject.max_retry_config["modify_order"]["max_retry"]:
                    await asyncio.sleep(configObject.max_retry_config["modify_order"]["retry_interval"])
                    retry_count += 1
                    return await self.send_request(req_obj, retry_count)
                
                else:
                    raise MaxRetryException(msg_, self.child_model, retry_count)
                
        
        ##
        if reply.type == ZmqServerReqMsgType.PLACE_ORDER:
            msg_ = f"Order ID: {reply.order_id} Placed"
            configObject.masterlog.get_logger(f"{self.child_model}", "info")(msg_)
            return reply.order_id
        
        elif reply.type == ZmqServerReqMsgType.GET_ORDER_DETAILS:
            msg_ = f"Order details: {reply.order_info}"
            configObject.masterlog.get_logger(f"{self.child_model}", "info")(msg_)
            return reply.order_info
        
        elif reply.type == ZmqServerReqMsgType.CANCEL_ORDER:
            msg_ = f"Order ID: {reply.order_id} Cancelled"
            configObject.masterlog.get_logger(f"{self.child_model}", "info")(msg_)
            return reply.order_id
    
        elif reply.type == ZmqServerReqMsgType.MODIFY_ORDER:
            msg_ = f"Order ID: {reply.order_id} Modified"
            configObject.masterlog.get_logger(f"{self.child_model}", "info")(msg_)
            return reply.order_id
        
        
        msg_ = f"Unknown reply type: {reply}"
        configObject.masterlog.get_logger(f"{self.child_model}", "error")(msg_)

        raise Exception(msg_)

    
    def close(self):
        """
        Close the ZeroMQ client.
        """
        msg_ = f"Closing zmq client for {self.identity}"
        configObject.masterlog.get_logger(f"{self.child_model}", "info")(msg_)

        self.client.setsockopt(zmq.LINGER, 0)
        self.client_socket_monitor.setsockopt(zmq.LINGER, 0)
        self.client_socket_monitor.close()
        self.client.close()
        self.ctx.term()
    
    def reconnect(self):
        """
        Reconnect the ZeroMQ client.
        """
        try:
            self.close()
        
        except Exception as e:
            msg_ = f"Error while closing the client: {e}"
            configObject.masterlog.get_logger(f"{self.child_model}", "error")(msg_)
        
        ##
        self.identity = self.identity[:5] + str(random.randint(1, 1000000))
        self.get_zmq_client()
        
        msg_ = f"Reconnected to server with new identity: {self.identity}"
        configObject.masterlog.get_logger(f"{self.child_model}", "info")(msg_)

    def get_zmq_client(self):
        """
        Create a ZeroMQ client with the specified identity and client number.

        This function is cached using lru_cache for efficient repeated calls.

        Parameters
        ----------
        identity : str
            The identity of the client.
        router_server_id : str
            The number of the client so that the correct port of the dealer socket can be used.

        Returns
        -------
        tuple
            The client and context for the ZeroMQ socket.

        Examples
        --------
        >>> client, ctx = get_zmq_client('client1', '1')
        """
        msg_ = f"Creating zmq client for {self.identity}"
        configObject.masterlog.get_logger(self.child_model, "debug")(msg_)

        self.ctx = zmq.asyncio.Context()
        self.client = self.ctx.socket(zmq.DEALER)
        self.client.setsockopt(zmq.IDENTITY, self.identity.encode())
        self.client, self.ctx  = get_dealer_socket(self.identity, self.ctx, configObject.zmq_server, recv_timeout=configObject.exec_client_timeout)
        
        ###
        self.client_socket_monitor = self.client.get_monitor_socket()
        self.client_socket_monitor.setsockopt(zmq.RCVHWM, 40)

