import zmq
import zmq.asyncio
import asyncio
import pickle
import argparse
import traceback
import time
import datetime as dt
import os
import psutil
import signal
import threading
import tracemalloc

from config import configObject
from base_checks import BASE_CHECKS
from socket_manager.zmq_server_process.server_socket import ServerSocket
from socket_manager.base import SocketType
from utils.zmq_server_schema import HeartBeatResponseMsg, ZmqServerReqMsgType, ResponseStatus
from shared_codes.utils.misc_utils import is_market_trading

if configObject.run_destination == 'magha_som_execution':
    from clients.magha_som.magha_som_trading_client import TradingClass

# elif configObject.run_destination == 'phalguna_mangal_execution':
#     from clients.phalguna_mangal.phalguna_mangal_trading_client import TradingClass

# elif configObject.run_destination == 'chaitra_som_execution':
#     from clients.chaitra_som.chaitra_som_trading_client import TradingClass

# elif configObject.run_destination == 'vaisakha_som_execution':
#     from clients.vaisakha_som.vaisakha_som_trading_client import TradingClass

'''
Send request to zmq server
'''

class ZMQ_SERVER_CLASS(TradingClass, ServerSocket):
    """
    A ZeroMQ server class for handling client requests.

    This class inherits from the TradingClass and provides methods for handling client requests 
    including placing orders, getting order details, and cancelling orders.

    Methods
    -------
    handle_client(socket, ident_, message_deserialised):
        Handle a client request.
        
    handle_client_thread(*args, **kwargs):
        Handle a client request in a new event loop. Created to call async methods from a thread.
    """

    def __init__(self, server_num, load_staged_orders, track_memory=False):
        """
        Initialize the ZMQ_SERVER_CLASS object.
        """
        # super().__init__()
        ServerSocket.__init__(self, server_num)
        TradingClass.__init__(self, load_staged_orders)
        
        self.track_memory  = track_memory
        self.KEEP_MEMORY_THREAD_RUNNING = True
        self.ALL_TASKS_DICT = {}
        self.server_num = server_num
        self.START_TIME = dt.datetime.utcnow().replace(microsecond=0)
        
        ##
        self.setup_poller()
        signal.signal(signal.SIGINT, self.handle_shutdown)
        signal.signal(signal.SIGTERM, self.handle_shutdown)
        signal.signal(signal.SIGQUIT, self.handle_shutdown)
    
        # Initialize memory tracking with 25 frames
        if self.track_memory:
            tracemalloc.start(25)
            
            # Create an event for memory logging thread shutdown
            self.memory_shutdown_event = threading.Event()
                    
            # Start memory logging thread
            self.memory_logging_thread = threading.Thread(target=self._memory_logging_worker)
            self.memory_logging_thread.daemon = True
            self.memory_logging_thread.start()

    def _memory_logging_worker(self):
        """Worker thread that logs memory usage every 120 seconds"""
        while self.KEEP_MEMORY_THREAD_RUNNING:
            try:
                # Wait for 120 seconds or until shutdown event is set
                if self.memory_shutdown_event.wait(timeout=120):
                    # Event was set, which means shutdown was requested
                    break
                
                # If we reach here, 120 seconds have passed without shutdown
                # Take memory snapshot
                snapshot = tracemalloc.take_snapshot()
                top_stats = snapshot.statistics('lineno')
                
                # Create log message with memory statistics
                log_msg = "Memory Usage Report (Top 10 memory consumers):\n"
                log_msg += f"{'='*60}\n"
                
                for index, stat in enumerate(top_stats[:10], 1):
                    log_msg += f"{index:2d}. {stat.traceback.format()[-1]}\n"
                    log_msg += f"    Size: {stat.size / 1024 / 1024:.2f} MB, Count: {stat.count}\n"
                
                # Add total memory usage
                total_size = sum(stat.size for stat in top_stats)
                log_msg += f"\nTotal Memory Usage: {total_size / 1024 / 1024:.2f} MB\n"
                log_msg += f"{'='*60}"
                
                # Log to file using the existing logging system
                configObject.masterlog.get_logger("memory_tracker", "info")(log_msg)
                
            except Exception as e:
                # Log error but don't crash the thread
                error_msg = f"Error in memory logging worker: {str(e)}"
                configObject.masterlog.get_logger("memory_tracker", "error")(error_msg)


    def handle_shutdown(self, signum=None, frame=None):
        msg_ = f"SHUTDOWN CALLED!!!!!"
        configObject.masterlog.get_logger("shutdown", "critical")(msg_)

        self.handle_shutdown_client()
        self.KEEP_MEMORY_THREAD_RUNNING = False
        if self.track_memory:
            # Signal the memory logging thread to stop immediately
            self.memory_shutdown_event.set()
            self.memory_logging_thread.join()

        asyncio.create_task(self.shutdown())
        import sys; sys.exit(0)

    def setup_poller(self):
        self.zmq_poller = zmq.asyncio.Poller()
        for socket in self.all_polling_sockets:
            socket_name = self.socket_name_dict[socket.underlying]
            msg_ = f"Registering {socket_name}"
            configObject.masterlog.get_logger(socket_name, "info")(msg_)
            
            self.zmq_poller.register(socket, zmq.POLLIN)

    def get_open_file_descriptors(self):
        process = psutil.Process(os.getpid())
        return process.num_fds()
        
    ####
    async def handle_client(self, ident_, message_deserialised):
        """
        Handle a client request.

        Parameters
        ----------
        socket : zmq.asyncio.Socket
            The ZeroMQ socket to communicate with the client.
        ident_ : bytes
            The trading model, encoded as bytes.
        message_deserialised : dict
            The deserialized message from the client.
        """
        try:
            msg_source = message_deserialised.source
            
            if message_deserialised.req_type == ZmqServerReqMsgType.PLACE_ORDER:
                msg_ = "Place order request received"
                configObject.masterlog.get_logger(msg_source, "info")(msg_)
                
                reply = asyncio.create_task(self.server_place_order(message_deserialised))

                msg_ = "Place order request completed"
                configObject.masterlog.get_logger(msg_source, "info")(msg_)
            
            elif message_deserialised.req_type == ZmqServerReqMsgType.GET_ORDER_DETAILS:
                msg_ = "Get order detail request received"
                configObject.masterlog.get_logger(msg_source, "debug")(msg_)
                
                reply = asyncio.create_task(self.server_get_order_detail(message_deserialised))
            
            elif message_deserialised.req_type == ZmqServerReqMsgType.CANCEL_ORDER:
                msg_ = "Cancel order request received"
                configObject.masterlog.get_logger(msg_source, "info")(msg_)
                
                reply = asyncio.create_task(self.server_cancel_order(message_deserialised))
                
            elif message_deserialised.req_type == ZmqServerReqMsgType.HEARTBEAT:
                msg_ = "Heartbeat request received"
                configObject.masterlog.get_logger(msg_source, "debug")(msg_)
                
                reply = HeartBeatResponseMsg(status=ResponseStatus.SUCCESS, 
                                             server_start_time=self.START_TIME
                                             )
            
            elif message_deserialised.req_type == ZmqServerReqMsgType.MODIFY_ORDER:
                msg_ = "Modify order request received"
                configObject.masterlog.get_logger(msg_source, "info")(msg_)
                reply = asyncio.create_task(self.modify_order(message_deserialised))
            
            elif message_deserialised.req_type == ZmqServerReqMsgType.GET_INSTRUMENT_STATUS:
                msg_ = "Get instrument status request received"
                configObject.masterlog.get_logger(msg_source, "critical")(msg_)
                
            elif message_deserialised.req_type == ZmqServerReqMsgType.CANCEL_STALL_ORDER:
                msg_ = "Cancel model stall order request received"
                configObject.masterlog.get_logger(msg_source, "info")(msg_)
                
                reply = asyncio.create_task(self.cancel_stall_order(message_deserialised))
                
            elif message_deserialised.req_type == ZmqServerReqMsgType.MASS_CANCEL:
                msg_ = "Mass cancel orders request received"
                configObject.masterlog.get_logger(msg_source, "info")(msg_)
                
                reply = asyncio.create_task(self.mass_cancel_orders(**message_deserialised))

            if message_deserialised.req_type != ZmqServerReqMsgType.HEARTBEAT:
                await reply
                reply = reply.result()
            
            # Send the reply back to the client
            msg_ = "Sending reply {}".format(reply)
            configObject.masterlog.get_logger(msg_source, "debug")(msg_)
            
            msg_ = "Sending reply {}: Model: {}".format(reply, ident_.decode())
            configObject.masterlog.get_logger("server_log", "debug")(msg_)
            
            await self.server_socket.send_multipart([ident_, pickle.dumps(reply)])
                
            ### checking if the message has been sent
            msg_ = "Reply sent: {}".format(ident_.decode())
            configObject.masterlog.get_logger(msg_source, "debug")(msg_)

            configObject.masterlog.get_logger("server_log", "debug")(msg_)
        
        except:
            msg_ = traceback.format_exc()
            configObject.masterlog.get_logger(msg_source, "warning")(msg_)
            
            msg_ = "Reply not sent: {}".format(ident_.decode())
            configObject.masterlog.get_logger(msg_source, "warning")(msg_)
            
            configObject.masterlog.get_logger("server_log", "warning")(msg_)
    
        return 1
    
    
    async def handle_message(self):
        
        try:                
            ##
            ident_, message = await self.server_socket.recv_multipart()
            
            msg_ = "Received request from {}. Msg: {}".format(ident_.decode(), message)
            configObject.masterlog.get_logger("server_log", "info")(msg_)
            
            message_deserialised = pickle.loads(message)

            # Place your logic here for handling the received message
            # Example: Spawning a thread to handle the message
            dict_key = time.time_ns()
            self.ALL_TASKS_DICT[dict_key] = {}
            self.ALL_TASKS_DICT[dict_key]['kwargs'] = [ident_, message_deserialised]
            self.ALL_TASKS_DICT[dict_key]['task'] = asyncio.create_task(self.handle_client(ident_, message_deserialised))
            self.ALL_TASKS_DICT[dict_key]['st_time'] = dt.datetime.utcnow()

        except Exception as e:
            msg_ = traceback.format_exc()
            configObject.masterlog.get_logger("server_log", "warning")(msg_)


    async def monitor(self):
        # Get all tasks running in the current event loop
        tasks = asyncio.all_tasks()
        # print(f"Number of active tasks: {len(tasks)}")
        msg_ = f"Number of active tasks: {len(tasks)}"
        configObject.masterlog.get_logger("async_monitor_log", "debug")(msg_)

        for task in tasks:
            msg_ = f"Task: {task}"
            configObject.masterlog.get_logger("async_monitor_log", "debug")(msg_)
    
    def tasks_cleanup(self):
        try:
            dict_key_list = list(self.ALL_TASKS_DICT.keys())
            for key in dict_key_list:
                if self.ALL_TASKS_DICT[key]['task'].done():
                    
                    result = self.ALL_TASKS_DICT[key]['task'].result()
                    if not isinstance(result, int):
                        msg_ = "Result of task is not int. Result: {}".format(result)
                        configObject.masterlog.get_logger("server_log", "warning")(msg_)
                    
                    self.ALL_TASKS_DICT.pop(key)

                else:
                    if (dt.datetime.utcnow() - self.ALL_TASKS_DICT[key]['st_time']).total_seconds() > configObject.zmq_config["max_thread_time"]:
                        msg_ = "Thread for {} is already running. {}".format(key, self.ALL_TASKS_DICT[key])
                        configObject.masterlog.get_logger("server_log", "critical")(msg_)
                        self.ALL_TASKS_DICT[key]['st_time'] = dt.datetime.utcnow()
                        self.ALL_TASKS_DICT[key]['task'].cancel()

        except Exception as e:
            msg_ = traceback.format_exc()
            configObject.masterlog.get_logger("server_log", "warning")(msg_)

    
    async def server_run(self):
        publisher_timer = dt.datetime.utcnow().replace(microsecond=0, second=0, minute=0)
        while True:
            try:
                socks = dict(await self.zmq_poller.poll(None))
                for socket, status in socks.items():
                    if status == zmq.POLLIN:
                        socket_profile = self.socket_profile_dict[socket.underlying]
                        callback = self.callback_dict[socket]
                        
                        if socket_profile == SocketType.MONITOR:
                            # await callback(socket, configObject)
                            asyncio.create_task(callback(socket, configObject))

                        # if self.socket_dict[socket.underlying]['name'] in ["monitor_server_socket"]:
                        #     asyncio.create_task(self.callback_dict[socket](socket))
                        
                        else:
                            msg_ = "Received message from {}".format(self.socket_name_dict[socket.underlying])
                            configObject.masterlog.get_logger("server_log", "debug")(msg_)
                            # asyncio.create_task(callback())
                            await callback()
                
                #####
                if dt.datetime.utcnow() > publisher_timer:
                    publisher_timer = dt.datetime.utcnow().replace(microsecond=0, second=0) + dt.timedelta(seconds=configObject.zmq_monitor_interval)
                    ## Check for open file descriptors
                    total_fds = self.get_open_file_descriptors()
                    msg_ = f"Total open file descriptors: {str(total_fds)}"
                    configObject.masterlog.get_logger("file_descriptor", "info")(msg_)

                    ## Checking Open Threads
                    active_threads = threading.enumerate()
                    thread_count = len(active_threads)
                    msg_ = f"Active threads: {thread_count}"
                    configObject.masterlog.get_logger("thread_monitor", "info")(msg_)

                    for thread in active_threads:
                        msg_ = f"Thread: {thread}"
                        configObject.masterlog.get_logger("thread_monitor", "info")(msg_)
                    
                    ## MONITOR TASKS
                    len_tasks = len(self.ALL_TASKS_DICT)
                    msg_ = f"Number of tasks: {len_tasks}"
                    configObject.masterlog.get_logger("server_log", "info")(msg_)

                    ## TASKS CLEANUP
                    self.tasks_cleanup()

                    ## DBN
                    asyncio.create_task(self.monitor())

            except Exception as e:
                tb = traceback.format_exc()
                msg_ = f"Exception \n {e} \n {tb}"
                configObject.masterlog.get_logger("server_log", "warning")(msg_)                        
         

if __name__ == "__main__":
    """
    PYTHON_GIL=0 python ZMQ_SERVER.py --load_staged_orders 1
    """
    filename = os.path.basename(__file__).split('.')[0]
    filename = filename.replace(".py", "").lower()
    BASE_CHECKS(type_=filename)
    
    parser = argparse.ArgumentParser(description='Server Num to be run on this thread.')
    parser.add_argument('--server_num', type=str, help='Server Num to be run on this thread.', default="0")
    parser.add_argument('--load_staged_orders', type=int, help='Load staged orders from pickle file.', choices=[0, 1], required=True)
    parser.add_argument('--track_memory', type=int, help='Track memory usage.', choices=[0, 1], required=True, default=0)
    args = parser.parse_args()

    zmq_class = ZMQ_SERVER_CLASS(args.server_num, load_staged_orders=args.load_staged_orders, track_memory=args.track_memory)
    asyncio.run(zmq_class.server_run())





