from pythonclient.marketDataServerClient import MarketDataServerClient
from pythonclient.tradingServerClient import TradeServerClient
from pythonclient.GUIServerClient import GUIServerClient
from pythonclient.base import BaseClient
from pythonclient.trading_timers import OnceTimer, PeriodicTimer

import threading
import asyncio
import time
import traceback
from typing import Dict, Union
import datetime as dt
import redis
import json
from functools import lru_cache
import psycopg2
from psycopg2 import pool
from queue import Queue

from config import configObject
from utils.sync_utils import connect_postgre
from utils.sync_utils import safe_run
from shared_codes.utils.config_utils import get_db_params

'''
executed_qty, updated_at, remaining_qty, order_status_state

order_status_state --> open, closed, cancelled, error

'''

class phalguna_mangalApp(TradeServerClient, MarketDataServerClient, BaseClient):
    
    def __init__(self, config_path: str):
        
        # super().__init__(config_path)
        TradeServerClient.__init__(self, config_path)
        MarketDataServerClient.__init__(self, config_path)
        # GUIServerClient.__init__(self, config_path)
        BaseClient.__init__(self, config_path)
        
        self.ORDERS_DICT = {}
        self.PRE_ACK_DICT : Dict[int:int]  = {}
        self.REQ_ID_INFO_DICT = {}
        self.REQ_ID = 1
        self.STATUS_SYMBOL_SET = set()
        self.INSTRUMENT_STATUS_DICT_AARGO = {} # ESU24: 1, RTYU24: 0
        self.SYMBOL_LIST = []
        self.MSG_QUEUE = Queue()
        self.create_conn_pool()

        #
        self.suman_redis_client = redis.Redis(host='localhost', port=6379, db=1)

        #
        self.dump_thread = threading.Thread(target=self.dump_msg)
        self.dump_thread.daemon = True
        self.dump_thread.start()
    
    ##
    def create_conn_pool(self):
        params = get_db_params()
        self.conn_pool = psycopg2.pool.SimpleConnectionPool(params.min_conn, params.max_conn, 
                                                            user="execution_engine", password=params.password, 
                                                            host=params.host, port=params.port, 
                                                            database=params.database)
        
    ###
    def dump_msg(self):
        while True:
            try:
                conn = self.conn_pool.getconn()
                time.sleep(configObject.sleep_medium)
                while not self.MSG_QUEUE.empty():
                    
                    dump_dict = self.MSG_QUEUE.get()
                    query = """
                                INSERT INTO execution_logs (timestamp, child_trading_model, symbol, total_quantity, executed_quantity, avg_price, remaining_quantity, side, signal_id, order_state, order_id, message_type, error_message, raw_dict)
                                VALUES (%(timestamp)s, %(child_trading_model)s, %(symbol)s, %(total_quantity)s, %(executed_quantity)s, %(avg_price)s, %(remaining_quantity)s, %(side)s, %(signal_id)s, %(order_state)s, %(order_id)s, %(message_type)s, %(error_message)s, %(raw_dict)s)
                                ;
                            """
                    
                    with conn.cursor() as cursor:
                        cursor.execute(query, dump_dict)
                        conn.commit()
            
            
            except (psycopg2.OperationalError, psycopg2.InterfaceError) as e:
                self.conn_pool.putconn(conn, close=True)
                self.MSG_QUEUE.put(dump_dict)
                conn = None
            
            except Exception as e:
                tb_ = traceback.format_exc()
                msg_ = "Error dumping fix message: {}\n {}".format(dump_dict, tb_)
                configObject.masterlog.get_logger("fix", "critical")(msg_)
                
                try:
                    if conn:
                        conn.rollback()
                    
                except Exception as e:
                    tb_ = traceback.format_exc()
                    msg_ = "Error rolling back transaction: {} \n {}".format(dump_dict, tb_)
                    configObject.masterlog.get_logger("fix", "critical")(msg_)
            
            
            finally:
                try:
                    if conn:
                        self.conn_pool.putconn(conn)
                
                except Exception as e:
                    tb_ = traceback.format_exc()
                    msg_ = "Error putting connection back to pool: {}".format(tb_)
                    configObject.masterlog.get_logger("fix", "critical")(msg_)
                    self.create_conn_pool()


    @safe_run
    def on_state_update(self, row_index, state, strategy_id, client_id, error_code, error_reason):
        msg_ = f"STATE UPDATE RECEIVED: {row_index} {state} {strategy_id} {client_id} {error_code} {error_reason}"
        self.config.masterlog.info(msg_)
    
    @safe_run
    def on_parameter_update(self, parameter_ls):
        msg_ = "PARAMETER UPDATE RECEIVED: %s" % str(parameter_ls)
        self.config.masterlog.info(msg_)

    @safe_run
    def on_trade_data(self, timestamp, symbol, price, size, open_interest, seq_num):
        msg_ = f"TRADE DATA RECEIVED: {timestamp} {symbol} {price} {size} {open_interest}"
        self.config.masterlog.info(msg_)
    
    @safe_run
    def on_ohlcv_data(self, start_timestamp, end_timestamp, symbol, open, high, low, close, volume, open_interest):
        msg_ = f"OHLCV DATA RECEIVED: {start_timestamp} {end_timestamp} {symbol} {open} {high} {low} {close} {volume} {open_interest}"
        self.config.masterlog.info(msg_)
            
    @safe_run
    def on_bidask_data(self, timestamp, symbol, status, price, size, data_action, side, data_type, remaining_packets_ask, remaining_packets_bid, seq_num):
        msg_ = f"BIDASK DATA RECEIVED: {timestamp} {symbol} {status} {price} {size} {data_action} {side} {data_type} {remaining_packets_bid}"
        self.config.masterlog.info(msg_)
        
    @safe_run
    def on_instrument_status(self, timestamp, symbol, symbol_status, symbol_status_code, req_status):
        msg_ = f"INSTRUMENT STATUS RECEIVED: {symbol} {symbol_status} {timestamp} {req_status}"
        self.config.masterlog.info(msg_)
        
        if req_status == "SUCCESS":
            if symbol_status == "AVAILABLE_TO_TRADE":
                self.INSTRUMENT_STATUS_DICT_AARGO[symbol] = 1

            else:
                self.INSTRUMENT_STATUS_DICT_AARGO[symbol] = 0

        ##
        asyncio.run(self.pub_inst_status("Phalguna_Mangal"))

    @safe_run
    def on_position_update(self, account_id, strategy_id, client_id, symbol, position, avg_price, status):
        msg_ = f"POSITION UPDATE RECEIVED: {account_id} {strategy_id} {client_id} {symbol} {position} {avg_price} {status}"            
        self.config.masterlog.info(msg_)
    
    @safe_run
    def on_pre_acknowledge(self, req_id, uuid):
        msg_ = f"PRE-ACKNOWLEDGE RECEIVED: {req_id} {uuid}"
        self.config.masterlog.info(msg_)
        self.PRE_ACK_DICT[req_id] = uuid
        
        ###
        if req_id in self.REQ_ID_INFO_DICT:
            dict_uuid = self.REQ_ID_INFO_DICT.pop(req_id)
            model = dict_uuid["model"]
            signal_id = dict_uuid["signal_id"]
            symbol = dict_uuid["symbol"]
            
            ##
            msg_ = "Updating redis for UUID: {}.. model: {}.. signal_id: {}.. symbol: {}".format(uuid, model, signal_id, symbol)
            configObject.masterlog.get_logger(f"phalguna_mangal_{model}", "info")(msg_)
            
            self.suman_redis_client.hset(uuid, "model", str(model))
            self.suman_redis_client.hset(uuid, "signal_id", str(signal_id))
            self.suman_redis_client.hset(uuid, "symbol", str(symbol))
        
    
    @safe_run
    def on_acknowledge(self, timestamp, account_id, strategy_id, client_id, symbol, uuid, side, sent_price, sent_size, sent_stop_price, order_state, order_source, broker_id, price_type, time_in_force):
        msg_ = f"ACKNOWLEDGE RECEIVED: {timestamp} {account_id} {strategy_id} {client_id} {symbol} {uuid} {side} {sent_price} {sent_size} {sent_stop_price} {order_state} {order_source} {broker_id} {price_type} {time_in_force}"
        self.config.masterlog.info(msg_)
        
        model_ = self.get_model(uuid)
        configObject.masterlog.get_logger(f"phalguna_mangal_{model_}", "info")(msg_)
        
        ##
        self.ORDERS_DICT[uuid] = {"updated_at": str(timestamp), "executed_qty": 0, "remaining_qty": sent_size, "order_status_state": 'open', "side": side.lower(), 'avg_price': 0.0}
        
        self.dump_data(timestamp=timestamp, uuid=uuid, sent_size=sent_size, executed_qty=0, avg_price=0, remaining_qty=sent_size, side=side, symbol=symbol, order_status_state='open')
            
    @safe_run
    def on_partial_fill(self, timestamp, account_id, strategy_id, client_id, symbol, uuid, side, sent_price, sent_size, remaining_size, stop_price, exec_price, exec_size, order_state, order_source, broker_id):
        msg_ = f"PARTIAL FILL RECEIVED: {timestamp} {account_id} {strategy_id} {client_id} {symbol} {uuid} {side} {sent_price} {sent_size} {remaining_size} {stop_price} {exec_price} {exec_size} {order_state} {order_source} {broker_id}"
        self.config.masterlog.info(msg_)

        model_ = self.get_model(uuid)
        configObject.masterlog.get_logger(f"phalguna_mangal_{model_}", "info")(msg_)

        total_exec_qty = sent_size - remaining_size

        self.ORDERS_DICT[uuid] = {"updated_at": str(timestamp), "executed_qty": total_exec_qty, "remaining_qty": remaining_size, "order_status_state": 'open', "side": side.lower(), 'avg_price': exec_price}
        self.dump_data(timestamp=timestamp, uuid=uuid, sent_size=sent_size, executed_qty=total_exec_qty, avg_price=exec_price, remaining_qty=remaining_size, side=side, symbol=symbol, order_status_state=self.ORDERS_DICT[uuid]["order_status_state"])

    @safe_run
    def on_filled(self, timestamp, account_id, strategy_id, client_id, symbol, uuid, side, sent_price, sent_size, stop_price, exec_price, exec_size, order_state, order_source, broker_id):
        msg_ = f"FILL RECEIVED: {timestamp} {account_id} {strategy_id} {client_id} {symbol} {uuid} {side} {sent_price} {sent_size} {stop_price} {exec_price} {exec_size} {order_state} {order_source} {broker_id}"
        self.config.masterlog.info(msg_)
        
        model_ = self.get_model(uuid)
        configObject.masterlog.get_logger(f"phalguna_mangal_{model_}", "info")(msg_)
                
        self.ORDERS_DICT[uuid] = {"updated_at": str(timestamp), "executed_qty": sent_size, "remaining_qty": 0, "order_status_state": 'closed', "side": side.lower(), 'avg_price': exec_price}
        self.dump_data(timestamp=timestamp, uuid=uuid, sent_size=sent_size, executed_qty=sent_size, avg_price=exec_price, remaining_qty=0, side=side, symbol=symbol, order_status_state=self.ORDERS_DICT[uuid]["order_status_state"])
        
    @safe_run
    def on_cancel(self, timestamp, account_id, strategy_id, client_id, symbol, uuid, sent_price, sent_size, stop_price, remaining_size, order_state, order_source, broker_id):
        msg_ = f"CANCEL RECEIVED: {timestamp} {account_id} {strategy_id} {client_id} {symbol} {uuid} {sent_price} {sent_size} {stop_price} {remaining_size} {order_state} {order_source} {broker_id}"
        self.config.masterlog.info(msg_)
        
        model_ = self.get_model(uuid)
        configObject.masterlog.get_logger(f"phalguna_mangal_{model_}", "info")(msg_)
        
        total_exec_qty = sent_size - remaining_size

        side = 'buy'        
        if uuid in self.ORDERS_DICT:
            self.ORDERS_DICT[uuid].update({"updated_at": str(timestamp), "executed_qty": total_exec_qty, "remaining_qty": remaining_size, "order_status_state": 'cancelled'})
            side = self.ORDERS_DICT[uuid]["side"].lower()

        ##
        self.dump_data(timestamp=timestamp, uuid=uuid, sent_size=sent_size, executed_qty=total_exec_qty, avg_price=0, remaining_qty=remaining_size, side=side, symbol=symbol, order_status_state='cancelled')

    @safe_run
    def on_reject(self, timestamp, account_id, strategy_id, client_id, symbol, uuid, sent_size, sent_price, stop_price, order_state, rejection_code, rejection_reason, order_source, broker_id):
        msg_ = f"REJECT RECEIVED: {timestamp} {account_id} {strategy_id} {client_id} {symbol} {uuid} {sent_price} {stop_price} {order_state} {rejection_code} {rejection_reason} {order_source} {broker_id}"
        self.config.masterlog.info(msg_)
        
        model = self.get_model(uuid)
        symbol = self.suman_redis_client.hget(uuid, "symbol")
        
        if symbol:
            symbol = symbol.decode('utf-8')            
        
        msg_ = "Order Rejected: {}.. for symbol: {}.. model: {} Reason: {}".format(uuid, symbol, model, rejection_reason)
        configObject.masterlog.get_logger(f"phalguna_mangal_{model}", "critical")(msg_)
        
        if uuid in self.ORDERS_DICT:
            self.ORDERS_DICT[uuid].update({"updated_at": str(timestamp), "executed_qty": 0, "remaining_qty": 0, "order_status_state": 'error', 'text': rejection_reason})
            side = self.ORDERS_DICT[uuid]["side"].lower()
            
            ##
            self.dump_data(timestamp=timestamp, uuid=uuid, sent_size=0, executed_qty=0, avg_price=0, remaining_qty=0, side=side, symbol=symbol, order_status_state='error', text=rejection_reason)
        

    def on_expired(self, timestamp, account_id, strategy_id, client_id, symbol, uuid, sent_price, sent_size, stop_price, order_state, exec_price, exec_size, order_source, broker_id):
        msg_ = f"EXPIRED RECEIVED: {timestamp} {account_id} {strategy_id} {client_id} {symbol} {uuid} {sent_price} {sent_size} {stop_price} {order_state} {exec_price} {exec_size} {order_source} {broker_id}"
        self.config.masterlog.info(msg_)

    def on_replaced(self, timestamp, account_id, strategy_id, client_id, symbol, uuid, side, sent_price, sent_size, stop_price, order_state, remaining_size, order_source, price_type, time_in_force, broker_id):
        msg_ = f"REPLACED RECEIVED: {timestamp} {account_id} {strategy_id} {client_id} {symbol} {uuid} {side} {sent_price} {sent_size} {stop_price} {order_state} {remaining_size} {order_source} {price_type} {time_in_force} {broker_id}"
        self.config.masterlog.info(msg_)

    @safe_run
    def on_order_details(self, timestamp, account_id, strategy_id, client_id, symbol, uuid, side, sent_price, sent_size, stop_price, order_state, exec_price, exec_size, price_type, time_in_force, broker_id, order_source):
        msg_ = f"ORDER DETAILS RECEIVED: {timestamp} {account_id} {strategy_id} {client_id} {symbol} {uuid} {side} {sent_price} {sent_size} {stop_price} {order_state} {exec_price} {exec_size} {price_type} {time_in_force}"
        self.config.masterlog.info(msg_)
        
        if order_state in ['UNACKED', 'ACKED', 'PARTIALLY_FILLED']:
            order_state_ = 'open'
        
        elif order_state in ['FILLED']:
            order_state_ = 'closed'
        
        elif order_state in ['CANCELLED']:
            order_state_ = 'cancelled'
        
        elif order_state in ['REJECTED']:
            order_state_ = 'error'
        
        else:
            msg_ = f"UNKNOWN ORDER STATE: {order_state} for UUID: {uuid}"
            configObject.masterlog.get_logger("phalguna_mangal", "critical")(msg_)
            
            order_state_ = 'error'

        model_ = self.get_model(uuid)
        configObject.masterlog.get_logger(f"phalguna_mangal_{model_}", "info")(msg_)

        if not self.suman_redis_client.exists(uuid):
            msg_ = "UUID: {} not found in redis.. Updating REDIS".format(uuid)
            configObject.masterlog.get_logger("phalguna_mangal", "critical")(msg_)

            ##
            self.suman_redis_client.hset(uuid, "model", 0)
            self.suman_redis_client.hset(uuid, "signal_id", 0)
            self.suman_redis_client.hset(uuid, "symbol", symbol)
            
        ##
        model_ = self.get_model(uuid)
        configObject.masterlog.get_logger(f"phalguna_mangal_{model_}", "info")(msg_)
        
        self.ORDERS_DICT[uuid] = {"updated_at": timestamp, "executed_qty": exec_size, "remaining_qty": sent_size - exec_size, "order_status_state": order_state_, "side": side.lower(), 'avg_price': exec_price}
        
        ##
        self.dump_data(timestamp=timestamp, uuid=uuid, sent_size=sent_size, executed_qty=exec_size, avg_price=exec_price, remaining_qty=sent_size - exec_size, side=side, symbol=symbol, order_status_state=order_state_)
        self.STATUS_SYMBOL_SET.add(symbol)
    
    def get_model(self, uuid):
        try:
            model = self.suman_redis_client.hget(uuid, "model")
            if model:
                model = int(model.decode('utf-8'))
            
            else:
                model = -1
        
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = "Error in getting model for UUID: {}.. Error: {} \n {}".format(uuid, e, tb_)
            configObject.masterlog.get_logger("get_model", "error")(msg_)
            model = -1
        
        finally:
            return model

    
    ##
    def get_signal_id(self, uuid):
        try:
            signal_id = self.suman_redis_client.hget(uuid, "signal_id")
            if signal_id:
                signal_id = int(signal_id.decode('utf-8'))
            
            else:
                signal_id = -1
        
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = "Error in getting signal_id for UUID: {}.. Error: {} \n {}".format(uuid, e, tb_)
            configObject.masterlog.get_logger("get_signal_id", "error")(msg_)
            signal_id = -1
        
        finally:
            return signal_id


    @safe_run
    def dump_data(self, **message_dict):
        
        ##
        side = message_dict['side'].lower()
        uuid = str(message_dict['uuid'])
        
        model = self.get_model(uuid)
        
        dump_dict = {}
        dump_dict['timestamp'] = message_dict['timestamp']
        dump_dict['child_trading_model'] = model
        dump_dict['symbol'] = message_dict["symbol"]
        dump_dict['total_quantity'] = float(message_dict.get('sent_size', 0)) * (1 if side == "buy" else -1)
        dump_dict['executed_quantity'] = float(message_dict.get('executed_qty', 0)) * (1 if side == "buy" else -1)
        dump_dict['avg_price'] = float(message_dict.get('avg_price', 0))
        dump_dict['remaining_quantity'] = float(message_dict.get('remaining_qty', dump_dict['total_quantity'])) * (1 if side == "buy" else -1)
        dump_dict['side'] = side
        dump_dict['signal_id'] = self.get_signal_id(uuid)
        dump_dict['order_state'] = message_dict.get('order_status_state', '')
        dump_dict['order_id'] = str(uuid)
        dump_dict['message_type'] = "EXECUTION_REPORT"
        dump_dict['error_message'] = message_dict.get('text', '')
        dump_dict['raw_dict'] = json.dumps({str(k): str(v) for k, v in message_dict.items()})

        self.MSG_QUEUE.put(dump_dict)

    def run_app(self):
        self.run()
    
    async def phalguna_send_order(self, retry_cnt=0, **kwargs):
        
        model = kwargs.pop('model')
        signal_id = kwargs.pop('signal_id')
        symbol = kwargs['symbol']
        
        if retry_cnt > 1:
            return {"error": "Order Not placed"}
                
        ##
        sent_time = time.time()
        
        try:
            current_req_id = self.REQ_ID
            self.place_order(req_id=current_req_id, **kwargs)
            
            msg_ = "Order SENT: Req ID: {}..".format(current_req_id)
            configObject.masterlog.get_logger(f"phalguna_mangal_{model}", "info")(msg_)
            
            ###
            self.REQ_ID_INFO_DICT[current_req_id] = {"model": model, "signal_id": signal_id, "symbol": symbol}
            
            self.REQ_ID += 1
            while True:
                if current_req_id in self.PRE_ACK_DICT:
                    uuid = self.PRE_ACK_DICT[current_req_id]
                    break
                
                if (time.time() - sent_time) > configObject.sleep_wait:
                    msg_ = "ACK is not received yet. Req ID: {}".format(current_req_id)
                    configObject.masterlog.get_logger(f"phalguna_mangal_{model}", "critical")(msg_)
                    return {"error": "Order is not placed yet. Req ID: {}".format(current_req_id)}
                
                await asyncio.sleep(configObject.sleep_fast)
            
            sent_time = time.time()        
            while True:
                if uuid in self.ORDERS_DICT:
                    if self.ORDERS_DICT[uuid]["order_status_state"] in ['closed', 'cancelled', 'open']:
                        msg_ = "Order PLACED: {}.. Status: {}".format(uuid, self.ORDERS_DICT[uuid]["order_status_state"])
                        configObject.masterlog.get_logger(f"phalguna_mangal_{model}", "info")(msg_)

                        return uuid
                    
                    elif self.ORDERS_DICT[uuid]["order_status_state"] == 'error':
                        msg_ = "Order PLACED: {}.. Status: {}".format(uuid, self.ORDERS_DICT[uuid]["text"])
                        configObject.masterlog.get_logger(f"phalguna_mangal_{model}", "info")(msg_)
                        
                        return {"error": self.ORDERS_DICT[uuid]}

                    else:
                        msg_ = "Order Info. UUID: {}. DIC: {}".format(uuid, self.ORDERS_DICT[uuid])
                        configObject.masterlog.get_logger(f"phalguna_mangal_{model}", "info")(msg_)
                
                else:
                    if (time.time() - sent_time) > configObject.sleep_slow:
                        msg_ = "Order is not placed yet. UUID: {}".format(uuid)
                        configObject.masterlog.get_logger("fix", "critical")(msg_)
                        configObject.masterlog.get_logger(f"phalguna_mangal_{model}", "critical")(msg_)
                        self.query_order(req_id=self.REQ_ID, uuid=uuid)
                        self.REQ_ID += 1
                
                
                if (time.time() - sent_time) > configObject.sleep_wait:
                    msg_ = "Order Not placed, sending Error"
                    configObject.masterlog.get_logger(f"phalguna_mangal_{model}", "critical")(msg_)
                    
                    plc_order = await self.send_order(retry_cnt=retry_cnt+1, **kwargs)
                    return plc_order

                ##
                await asyncio.sleep(configObject.sleep_medium)
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error in sending order: {} \n{}".format(e, tb)
            configObject.masterlog.get_logger(f"phalguna_mangal_{model}", "error")(msg_)
            
            return {"error": str(e)}
            
    
    async def phalguna_send_cancel_order(self, order_id: int, model: int):
        try:
            current_req_id = self.REQ_ID
            
            if order_id not in self.ORDERS_DICT:
                msg_ = "Order ID: {} not found".format(order_id)
                configObject.masterlog.get_logger(f"phalguna_mangal_{model}", "critical")(msg_)
            
                #####
                order_detail = await self.phalguna_get_order_detail(order_id)
                if "error" in order_detail:
                    return order_detail
                
                if order_detail["order_status_state"] in ['closed', 'cancelled']:
                    msg_ = "Order Cancelled: {}".format(order_id)
                    configObject.masterlog.get_logger(f"phalguna_mangal_{model}", "info")(msg_)
                    return order_detail
                    
            
            if self.ORDERS_DICT[order_id]["order_status_state"] in ['closed', 'cancelled']:
                return self.ORDERS_DICT[order_id]
            
            
            self.cancel_order(req_id=current_req_id, uuid=order_id)
            self.REQ_ID += 1
            
            while True:
                if current_req_id in self.PRE_ACK_DICT:
                    break
                
                await asyncio.sleep(configObject.sleep_fast)
            
            while True:
                if order_id in self.ORDERS_DICT and self.ORDERS_DICT[order_id]["order_status_state"] in ['cancelled', 'closed']:
                    break
                    
                
                await asyncio.sleep(configObject.sleep_fast)
        
        except Exception as e:
            tb_ = traceback.format_exc()
            model_ = self.get_model(order_id)
            msg_ = "Error in cancelling order: {} \n{}".format(e, tb_)
            configObject.masterlog.get_logger(f"phalguna_mangal_{model_}", "error")(msg_)
    
    
    def parse_redis_data(self, order_detail):
        
        data_dict = {k.decode(): v.decode() for k, v in order_detail.items()}
        
        exec_qty = float(data_dict.get("executed_qty", 0.0))
        remaining_qty = float(data_dict.get("sent_size", 0.0)) - exec_qty
        side = data_dict['side'].lower()
        avg_price = float(data_dict.get("exec_price", 0.0))
        order_state = data_dict.get("order_state", "ACKED")
        
        if order_state in ['UNACKED', 'ACKED', 'PARTIALLY_FILLED']:
            order_state_ = 'open'
        
        elif order_state in ['FILLED']:
            order_state_ = 'closed'
        
        elif order_state in ['CANCELLED']:
            order_state_ = 'cancelled'
        
        elif order_state in ['REJECTED']:
            order_state_ = 'error'
        
        
        return {"updated_at": data_dict['timestamp'], "executed_qty": exec_qty, "remaining_qty": remaining_qty, "order_status_state": order_state_, "side": side.lower(), 'avg_price': avg_price}
        
    
    async def phalguna_query_order_server(self, order_id: int):
        '''
        Query the orde from the Trade server
        '''
        try:
            self.query_order(req_id=self.REQ_ID, uuid=order_id)
            self.REQ_ID += 1
            
            sent_time = time.time()
            while True:
                if order_id in self.ORDERS_DICT:
                    return self.ORDERS_DICT[order_id]
            
                await asyncio.sleep(configObject.sleep_fast)
                
                if (time.time() - sent_time) > configObject.sleep_wait:
                    return {"error": "Order ID: {} not found".format(order_id)}
        
        except Exception as e:
            tb = traceback.format_exc()
            model_ = self.get_model(order_id)
            
            msg_ = "Error in querying order: {} \n{}".format(e, tb)
            configObject.masterlog.get_logger(f"phalguna_mangal_{model_}", "error")(msg_)
            
    
    async def phalguna_get_order_detail(self, order_id: int):
        
        msg_ = "Getting order detail: {}".format(order_id)
        configObject.masterlog.get_logger("get_order_details", "info")(msg_)

        #
        try:
            if order_id not in self.ORDERS_DICT:
                if self.redis_client.exists(order_id):
                    self.query_order(req_id=self.REQ_ID, uuid=order_id)
                    self.REQ_ID += 1
                    
                    order_detail = self.redis_client.hgetall(order_id)
                    return self.parse_redis_data(order_detail)
            
                else:
                    return await self.phalguna_query_order_server(order_id)
                    # return {"error": "Order ID: {} not found".format(order_id)}
            
            else:
                return self.ORDERS_DICT[order_id]
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error in getting order detail: {} \n{}".format(e, tb)
            configObject.masterlog.get_logger("get_order_details", "error")(msg_)
            
            return {"error": str(e)}
    
    def non_trading_hour_check(self, ts: dt.datetime):
        '''
        Check if the current time is within the non trading hours
        '''
        
        if ts.weekday() == 4 and ts.time() >= dt.time(22, 0):
            return True
        # Check if the day is Saturday
        elif ts.weekday() == 5:
            return True
        # Check if the day is Sunday before 10 PM
        elif ts.weekday() == 6 and ts.time() < dt.time(19, 0):
            return True
        else:
            return False
    
    ##
    def get_all_instrument_status(self):
        return self.INSTRUMENT_STATUS_DICT_AARGO
        

    @safe_run
    @lru_cache(maxsize=1)
    def get_master_symbol_list(self, time_hour):
        conn, cursor = connect_postgre("execution_engine")

        ##
        now_dt = dt.datetime.utcnow().date() - dt.timedelta(days=2)
        query_ = """ SELECT * FROM symbol_info where expiry_date < '2050-01-01' and expiry_date >= '{}' """.format(now_dt)

        cursor.execute(query_)
        symbol_list = cursor.fetchall()
        symbol_list = [x['symbol'] for x in symbol_list]

        conn.close(); cursor.close()

        return symbol_list


    ##
    def phalguna_update_instrument_status(self):
        import time; time.sleep(1) # TT API is not updating the status immediately. 
        conn, cursor = connect_postgre("execution_engine")

        ##
        try:
            now_hour = dt.datetime.utcnow().hour
            self.SYMBOL_LIST = self.get_master_symbol_list(now_hour)

            msg_ = "Symbol list: {}".format(self.SYMBOL_LIST)
            configObject.masterlog.get_logger("phalguna_mangal_instrument_status", "info")(msg_)
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = "Error in getting symbol list: {} \n {}".format(e, tb)
            configObject.masterlog.get_logger("phalguna_mangal", "error")(msg_)

        ##
        curr_time = dt.datetime.utcnow()
        st_time = curr_time - dt.timedelta(days=7)
        symbols_query = """select distinct(symbol) from ohlcv_data where start_time >= '{}' and start_time <= '{}'""".format(st_time, curr_time)
        cursor.execute(symbols_query)

        live_symbol_list = cursor.fetchall()
        query_symbol_list = [x['symbol'] for x in live_symbol_list if x['symbol'] in self.SYMBOL_LIST]

        ##
        for symbol in query_symbol_list:
            self.phalguna_get_instrument_status(symbol=symbol)

        ##
        conn.close(); cursor.close()
        asyncio.run(self.pub_inst_status("Phalguna_Mangal"))

    def phalguna_get_instrument_status(self, symbol: str):
        
        msg_ = "Getting instrument status for symbol: {}".format(symbol)
        configObject.masterlog.get_logger("get_instrument_status", "info")(msg_)
        
        now_utc = dt.datetime.utcnow()
        if self.non_trading_hour_check(now_utc):
            self.INSTRUMENT_STATUS_DICT_AARGO[symbol] = 0
            return
        ##
        self.query_instrument_status(symbol=symbol)

    def phalguna_start(self):
        
        ##
        self.t1 = threading.Thread(target=self.run_app)
        self.t1.daemon = True
        self.t1.start()
        
        ##
        dt1 = dt.datetime.now().replace(second=0) + dt.timedelta(seconds=20)
        once_timer1 = OnceTimer(target_time=dt1, callback=self.phalguna_update_instrument_status)
        self.add_timer(once_timer1)
        # self.phalguna_update_instrument_status()

        self.REQ_ID += 1
        # raise ValueError("Starting the app. Fix the below with account dict or something else")
        # self.cancel_all_orders(self.REQ_ID, 'CME')
        for exchange in self.config.account_id_config:
            self.REQ_ID += 1
            self.query_all_active_orders(req_id=self.REQ_ID, exchange=exchange)

        ##
        dt2 = dt.datetime.now().replace(minute=0, second=0, microsecond=0)
        timer1 = PeriodicTimer(sec_timedelta=900, callback=self.phalguna_update_instrument_status, start_time=dt2)
        self.add_timer(timer1)
        
####
if __name__ == "__main__":

    config_path = "/home/ubuntu/execution_engine/clients/phalguna_mangal/phalguna_mangal_exec_tradefi_config.json"
    import ipdb; ipdb.set_trace()
    cls_ = phalguna_mangalApp(config_path = config_path)

    # symbol_universe = ['ESH24', 'RTYH24']
    # for symbol in symbol_universe:
    #     cls_.query_bidask_snapshot(symbol)
    
    # cls_.subscribe_data(symbol_universe)
    cls_.run()
    
    # You have to request a snapshot for each symbol in the trading universe before you can subscribe to data for that symbol
    # This is important if you are planning to use bidask data
    
    # ##
    import datetime as dt
    
