
import zmq
import zmq.asyncio
from functools import partial
import traceback
import datetime as dt
import pickle
import pandas as pd
from abc import ABC, abstractmethod
from typing import Dict, List
import numpy as np
import asyncio

from shared_codes.utils.zmq_utils import async_event_monitoring, set_router_socketopt
from shared_codes.utils.dataclass_utils import SocketStatus, StrategyStatus, StrategyType
from config.config_read import configObject
from socket_manager.base import SocketPurpose, SocketType
from socket_manager.main_process.trades_forwarder import TradesForwarder
from shared_codes.utils.dataclass_utils import MsgType, SymbolInfo, TradingParams, SendOrderInfo, ChildTradingModel, ChildModelTradingInfo, SocketInfo, TradingParamsMleg
from shared_codes.utils.misc_utils import check_nan, get_asset1_asset2_quantities_crypto, get_executed_qty_crypto, _snap_to_increment
from utils.async_utils import get_nav
from utils.sync_utils import query_gmv

"""
Check open trades capacity before starting new trades

"""
MAX_TRADE_NOTIONAL_USDT = 300  # TEMP testing guard — no trade over 300 USDT notional


class TradesReceiver(TradesForwarder):
    
    def __init__(self, socket_config_key: int):
        super().__init__(socket_config_key)

        ##
        self.trades_receiver_logger = f"trades_receiver_{socket_config_key}"
        self.setup_trades_receiver()
        self.sent_trades_dict : Dict[int: TradingParams | TradingParamsMleg] = {} 
        # Also used in pull socket
        self.child_model_last_trading_info_dict : Dict[int: ChildModelTradingInfo] = {}
        self.nav_dict : Dict[str: float] = {}
        self.child_range_dict = None
        self.child_model_init_action_dict : Dict[int: int] = {} # Parent ID -> Init Action

        self.last_ts = None
        self.gmv = None
        self.last_gmv_update_date = None
    
    @abstractmethod
    async def get_db_data(self):
        self.child_id_info: Dict[int: ChildTradingModel] = {}
        self.all_child_ids: List[int] = []
        self.trading_params_df: pd.DataFrame = pd.DataFrame()
        self.trading_params_dict: Dict[int: Dict[str:str]] = {}
        self.execution_params : Dict[int: Dict[str:str]] = {}
        self.symbol_info: Dict[str: SymbolInfo] = {}
        self.child_id_weights: Dict[int: float] = {}
    
    @abstractmethod
    async def pub_data(self, msg_type, data):
        pass
    
    def setup_trades_receiver(self):
        trades_receiver_bind_address = configObject.socket_config[self.socket_config_key]["trades_receiver"]
        msg_ = f"Setting up the Execution Router on {trades_receiver_bind_address}"
        configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)

        self.trades_receiver_socket = self.context.socket(zmq.ROUTER)
        self.trades_receiver_socket = set_router_socketopt(self.trades_receiver_socket)
        # self.trades_receiver_socket.setsockopt(zmq.IDENTITY, configObject.signal_broker_identity) # Only useful for router-router communication.

        self.trades_receiver_socket.bind(trades_receiver_bind_address)
        self.trades_receiver_monitor = self.trades_receiver_socket.get_monitor_socket()
        
        ##
        self.update_socket_lists(self.trades_receiver_socket, type=SocketPurpose.TRADES_RECEIVER, profile=SocketType.DEALER, poll=True)
        self.update_socket_lists(self.trades_receiver_monitor, type=SocketPurpose.TRADES_RECEIVER, profile=SocketType.MONITOR, poll=True)
        
        self.callback_dict[self.trades_receiver_socket] = self.handle_trades_receiver
        self.callback_dict[self.trades_receiver_monitor] = partial(async_event_monitoring, 
                                                                   callback=partial(self.dealer_router_event_monitor, type=SocketPurpose.TRADES_RECEIVER))
    
    def merge_trades_df_with_trading_params(self, trades_df, parent_id):
        for key, value in self.trading_params_dict[parent_id].items():
            trades_df[key] = value
        
        return trades_df
    
    async def handle_trades_receiver(self):
        
        try:
            ident_, zmq_msg = await self.trades_receiver_socket.recv_multipart(copy=False)

            # Wont be used since we are not using signal broker router.
            if len(zmq_msg) and (not isinstance(zmq_msg, zmq.Frame)) and zmq_msg == f"PONG_{configObject.asset_class.upper()}".encode("utf-8"):
                msg_ = f"Received PONG from Signal Broker Router"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)

                ##
                if SocketPurpose.TRADES_RECEIVER not in self.router_status_dict:
                    self.router_status_dict[SocketPurpose.TRADES_RECEIVER] = SocketInfo(ROUTER_STATUS=SocketStatus.ACTIVE, LAST_PING=dt.datetime.utcnow())
                    
                ##
                self.router_status_dict[SocketPurpose.TRADES_RECEIVER].ROUTER_STATUS = SocketStatus.ACTIVE
                self.router_status_dict[SocketPurpose.TRADES_RECEIVER].LAST_PING = dt.datetime.utcnow()
                return
            
            msg_ = f"Received message in handle trades_receiver: {ident_}"
            configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)
            
            ##
            assert isinstance(zmq_msg, zmq.Frame), "zmq_msg should be a zmq.Frame"

            ##
            mv = memoryview(zmq_msg)
            all_trades_df = pickle.loads(mv)

            if not len(all_trades_df):
                # No trades to process
                msg_ = f"No trades to process..."
                configObject.masterlog.get_logger(self.trades_receiver_logger, "error")(msg_)
                return 
            
            ## signal_df
            check_send_ls = []
            for parent_id, tmp_trades_df in all_trades_df.groupby("parent_trading_model"):
                # trades_df = pd.merge(tmp_trades_df, self.trading_params_df, on="parent_trading_model", how="inner")
                trades_df = self.merge_trades_df_with_trading_params(tmp_trades_df, parent_id)

                ## Check for trades and send to execution
                coro = self.check_send_trades(trades_df)
                check_send_ls.append(coro)
            
            ## asyncio.gather
            results = await asyncio.gather(*check_send_ls, return_exceptions=True)
            for i, res in enumerate(results):
                if isinstance(res, Exception):
                    msg_ = f"Error in check_send_trades: {res}"
                    configObject.masterlog.get_logger(self.trades_receiver_logger, "error")(msg_)
                    continue
            
            ## Reply ACK
            await self.trades_receiver_socket.send_multipart([ident_, f"ACK_{configObject.asset_class.upper()}".encode("utf-8")])
            
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Error in handle_trades_receiver: {e} \n {tb_}"
            configObject.masterlog.get_logger(self.trades_receiver_logger, "error")(msg_)
    
    ##
    def get_nav_child_range_dict(self):
        dict_ = {}
        for key in configObject.nav_config:
            start_range, end_range = key.split("_")
            start_range, end_range = int(start_range), int(end_range)
            tmp_dict = {i: key for i in range(start_range, end_range+1)}
            dict_.update(tmp_dict)
        
        ##
        return dict_
    
    ##
    async def manage_nav(self, child_id):
        try:
            key_ = self.child_range_dict.get(child_id)
            
            nav = await get_nav(key_)
            self.nav_dict[key_] = nav
            return nav
        
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Error in manage_nav: {e} \n {tb_}"
            configObject.masterlog.get_logger(self.trades_receiver_logger, "error")(msg_)
            try:
                key_ = self.child_range_dict.get(child_id)
                return self.nav_dict[key_]
            
            except Exception as e:
                tb_ = traceback.format_exc()
                msg_ = f"Error in manage_nav: {e} \n {tb_}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "error")(msg_)
    
    ##
    async def check_send_trades(self, trades_df):        
        ## Update the trading signals as per conditions. Like if a model is stopped in DB, then signal should be 0
        child_trading_model = trades_df["child_trading_model"].iloc[0] # So that we dont send same trades twice
        trades_df = self.update_trading_signals(child_trading_model, trades_df)

        if "exec_type" in trades_df.columns and not check_nan(trades_df["exec_type"].iloc[-1]):
            exec_type = int(trades_df["exec_type"].iloc[-1])
        else:
            ## DM single-asset frames carry no exec_type column; fall back to
            ## `execution_type` merged from child_id_params.
            exec_type = int(trades_df["execution_type"].iloc[-1])
        current_signal = trades_df['signal'].iloc[-1]
        signal_price = trades_df['price'].iloc[-1]

        # now_ts = trades_df["signal_floor_time"].iloc[-1]
        # if self.last_ts is None:
        #     self.last_ts = now_ts

        # if self.last_ts != now_ts:
        #     print("New TS, ", now_ts)
        #     self.last_ts = now_ts
        #     import ipdb; ipdb.set_trace()

        ## Not to be used at the moment
        # if exec_type in [1, 2] and self.child_range_dict is None:
        #     self.child_range_dict = self.get_nav_child_range_dict()
        
        ##    
        if child_trading_model not in self.child_model_last_trading_info_dict:
            self.child_model_last_trading_info_dict[child_trading_model] = ChildModelTradingInfo(last_process_time=dt.datetime(1970,1,1), last_signal_time=dt.datetime(1970,1,1), last_signal=-99)
            
        if exec_type in [1, 2, 3, 4, 6]:
            last_process_time = self.child_model_last_trading_info_dict[child_trading_model].last_process_time
            trades_df = trades_df.loc[trades_df['signal_floor_time'] >= last_process_time]
            
            ##            
            trades_df_diff = trades_df.copy(deep=True)
            trades_df_diff["diff"] = trades_df_diff["signal"].diff().fillna(0)
            trades_df_diff = trades_df_diff.loc[trades_df_diff["diff"] != 0]
        
        if exec_type == 1:
            """Handle Crypto Single Asset trades"""
            await self.handle_exec_type_1(child_trading_model=child_trading_model, trades_df=trades_df, trades_df_diff=trades_df_diff, 
                                          current_signal=current_signal, signal_price=signal_price)
        
        elif exec_type == 2:
            """Handle Crypto Pairs trades"""
            await self.handle_exec_type_2(child_trading_model=child_trading_model, trades_df=trades_df, trades_df_diff=trades_df_diff, 
                                          current_signal=current_signal, signal_price=signal_price)
        
        elif exec_type == 3:
            """Handle Tradefi Single Asset trades"""
            await self.handle_exec_type_3(child_trading_model=child_trading_model, trades_df=trades_df, trades_df_diff=trades_df_diff,
                                        current_signal=current_signal, signal_price=signal_price)

        elif exec_type == 4:
            """Handle Tradefi Pairs trades"""
            await self.handle_exec_type_4(child_trading_model=child_trading_model, trades_df=trades_df, trades_df_diff=trades_df_diff,
                                        current_signal=current_signal, signal_price=signal_price)

        elif exec_type == 5:
            await self.handle_exec_type_5(child_trading_model=child_trading_model, trades_df=trades_df, current_signal=current_signal, 
                                          signal_price=signal_price)

        elif exec_type == 6:
            """Handle Crypto Pairs trades"""
            await self.handle_exec_type_6(child_trading_model=child_trading_model, trades_df=trades_df, trades_df_diff=trades_df_diff, 
                                          current_signal=current_signal, signal_price=signal_price)


        else:
            raise ValueError(f"Invalid Execution Type: {exec_type}")

        
        ##
        self.child_model_last_trading_info_dict[child_trading_model].last_process_time = trades_df.iloc[-1]['signal_floor_time'].to_pydatetime()
    

    def get_tradefi_pairs_quantity(self, child_trading_model, leg1: str, leg2: str, leg1_price: float, leg2_price: float, current_signal: int):
        """
        Get the quantity for the tradefi pairs trades
        """
        w1 = self.child_id_weights[child_trading_model]

        lot_size1 = self.symbol_info[leg1].lot_size
        lot_size2 = self.symbol_info[leg2].lot_size

        ##
        ratio = (lot_size1*leg1_price) / (lot_size2*leg2_price)

        ####
        for i, (low, high, val) in enumerate(configObject.pairs_weight_intervals):
            if (low <= ratio < high) or (i == len(configObject.pairs_weight_intervals) - 1 and ratio == high):
                break
        
        else:
            msg_ = f"NOT ABLE TO FIND WEIGHT FOR {child_trading_model} Leg1: {leg1} Leg2: {leg2} Leg1 Price: {leg1_price} Leg2 Price: {leg2_price} Current Signal: {current_signal}"
            configObject.masterlog.get_logger(self.trades_receiver_logger, "critical")(msg_)
            raise ValueError(msg_)
        
        #####
        leg1_qty, leg2_qty = val
        
        leg1_qty = leg1_qty * w1
        leg2_qty = leg2_qty * w1

        return leg1_qty, leg2_qty

    async def handle_exec_type_5(self, child_trading_model, trades_df, current_signal, signal_price):
        
        publish_info = 0
        if current_signal == 0:
            last_row = trades_df.iloc[-1]
            can_take_new_trade = last_row.can_take_new_trade
            direction_signal_on = None
            qty_sign = None
            if hasattr(last_row, "long_signal_on"):
                qty_sign = 1
                direction_signal_on = last_row.long_signal_on
            
            elif hasattr(last_row, "short_signal_on"):
                qty_sign = -1
                direction_signal_on = last_row.short_signal_on
            
            else:
                msg_ = f"No direction signal on for {child_trading_model}. {last_row.to_string()}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "error")(msg_)
                return
            
            """
            ****** ALL THE POSSIBLE SCENARIOS ******
            can_take_new_trade | direction_signal_on  | Action
            True               | True                 | NO NEW TRADE
            True               | False                | NEW TRADE
            False              | True                 | NO NEW TRADE
            False              | False                | NO NEW TRADE

            """
            if child_trading_model not in self.sent_trades_dict:
                if can_take_new_trade and (not direction_signal_on):
                    ## SEND NEW TRADE
                    qty = self.child_id_weights[child_trading_model] * qty_sign
                    trading_params: TradingParams = self.get_trading_params(trades_df.iloc[-1], expected_qty=qty, legs=1)
                    send_order_info = SendOrderInfo(child_trading_model=child_trading_model, symbol=trading_params.symbol, expected_qty=qty, 
                                                sent_time=dt.datetime.utcnow(), trading_params=trading_params, acked=False)
                    
                    ##
                    msg_ = f"Sending new trade for {child_trading_model}: {trading_params}"
                    configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)

                    self.sent_trades_dict[child_trading_model] = send_order_info
                    await self.forward_trades(MsgType.SIGNAL, trading_params, source="exec_type_5")
            
            else:
                publish_info = 1

        else:
            publish_info = 1
        
        ##
        if publish_info == 1:
            if child_trading_model in self.sent_trades_dict:
                qty = self.child_id_weights[child_trading_model] * qty_sign
                trading_params: TradingParams = self.get_trading_params(trades_df.iloc[-1], expected_qty=qty, legs=1)
                curr_ack = self.sent_trades_dict[child_trading_model].acked
                send_order_info = SendOrderInfo(child_trading_model=child_trading_model, symbol=trading_params.symbol, expected_qty=qty,
                                            sent_time=dt.datetime.utcnow(), trading_params=trading_params, acked=curr_ack)

                ##
                msg_ = f"Publishing QR1/QR2 for existing child_trading_model: {child_trading_model}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)

                self.sent_trades_dict[child_trading_model] = send_order_info
                await self.pub_data(MsgType.SIGNAL, trading_params)


    ##
    async def handle_exec_type_4(self, child_trading_model, trades_df, trades_df_diff, current_signal, signal_price):
        """Handle Tradefi Pairs trades"""
        if current_signal != 0:
            # if len(diff_df) and child_trading_model not in self.sent_trades_dict:
            if self.init_new_trade_check_1_3_4(child_trading_model, trades_df_diff):
                qty1, qty2 = self.get_tradefi_pairs_quantity(child_trading_model, trades_df.iloc[-1]['trading_symbol1'], trades_df.iloc[-1]['trading_symbol2'], 
                                                             trades_df.iloc[-1]['price_l1'], trades_df.iloc[-1]['price_l2'], current_signal)
                
                qty1 = qty1 * np.sign(current_signal)
                qty2 = qty2 * np.sign(current_signal) * -1
                
                trading_params : TradingParamsMleg = self.get_trading_params(trades_df.iloc[-1], expected_qty=qty1, legs=2, expected_qty2=qty2)

                send_order_info = SendOrderInfo(child_trading_model=child_trading_model, symbol=trading_params.symbol1, expected_qty=qty1, 
                                                sent_time=dt.datetime.utcnow(), trading_params=trading_params, acked=False)
                
                ##
                msg_ = f"Sending Pairs trades for {child_trading_model}: {trading_params}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)
                
                self.sent_trades_dict[child_trading_model] = send_order_info
                await self.forward_trades(MsgType.SIGNAL, trading_params, source="exec_type_4")
            
            elif child_trading_model in self.sent_trades_dict:
                ## prev signal sent
                prev_signal = self.sent_trades_dict[child_trading_model].trading_params.signal_df.loc['signal']
                expected_qty1 = self.sent_trades_dict[child_trading_model].trading_params.expected_qty1
                expected_qty2 = self.sent_trades_dict[child_trading_model].trading_params.expected_qty2
                if prev_signal != current_signal:
                    expected_qty1 = self.child_id_weights[child_trading_model] * np.sign(current_signal)
                    expected_qty2 = self.child_id_weights[child_trading_model+1] * np.sign(current_signal) * -1 # "+1" because of pairs. 

                    msg_ = f"Signal changed for {child_trading_model}. Sending new trades. Previous Signal: {prev_signal}, Current Signal: {current_signal}. Expected Qty L1: {expected_qty1} Expected Qty L2: {expected_qty2}"
                    configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)
                
                ###
                trading_params: TradingParamsMleg = self.get_trading_params(trades_df.iloc[-1], expected_qty=expected_qty1, legs=2, expected_qty2=expected_qty2)
                curr_ack = self.sent_trades_dict[child_trading_model].acked
                send_order_info = SendOrderInfo(child_trading_model=child_trading_model, symbol=trading_params.symbol1, expected_qty=expected_qty1,
                                                sent_time=dt.datetime.utcnow(), trading_params=trading_params, acked=curr_ack)

                msg_ = f"Publishing trades for existing child_trading_model: {child_trading_model}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)

                self.sent_trades_dict[child_trading_model] = send_order_info
                await self.pub_data(MsgType.SIGNAL, trading_params)
        
        else:
            if child_trading_model in self.sent_trades_dict:
                msg_ = f"Publishing Square off trades for {child_trading_model}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)
                
                trading_params = self.get_trading_params(trades_df.iloc[-1], expected_qty=0, legs=2, expected_qty2=0)
                self.sent_trades_dict[child_trading_model].trading_params = trading_params
                
                await self.pub_data(MsgType.SIGNAL, trading_params)


    def init_new_trade_check_1_3_4(self, child_model, diff_df):
        """
        To check if new trades should be sent or not for exec_type 1 and 3        
        """
        if (not len(diff_df)) or (child_model in self.sent_trades_dict):
            return False
        
        last_signal = self.child_model_last_trading_info_dict[child_model].last_signal
        last_signal_time = self.child_model_last_trading_info_dict[child_model].last_signal_time

        if int(diff_df.iloc[-1]['signal']) == last_signal and diff_df.iloc[-1]['signal_floor_time'] == last_signal_time:
            msg_ = f"Signal not changed for {child_model}. Not sending trades"
            configObject.masterlog.get_logger(self.trades_receiver_logger, "error")(msg_)

            return False
        
        self.child_model_last_trading_info_dict[child_model].last_signal = diff_df.iloc[-1]['signal']
        self.child_model_last_trading_info_dict[child_model].last_signal_time = diff_df.iloc[-1]['signal_floor_time']
        return True


    ##
    async def handle_exec_type_3(self, child_trading_model, trades_df, trades_df_diff, current_signal, signal_price):
        """
        Handle Tradefi Single Asset trades
        """
        ## check if in trade and signal != existing trade signal
        if current_signal != 0:
            # if len(diff_df) and child_trading_model not in self.sent_trades_dict:
            if self.init_new_trade_check_1_3_4(child_trading_model, trades_df_diff):
                qty = self.child_id_weights[child_trading_model] * np.sign(current_signal)
                trading_params: TradingParams = self.get_trading_params(trades_df.iloc[-1], qty)

                send_order_info = SendOrderInfo(child_trading_model=child_trading_model, symbol=trading_params.symbol, expected_qty=qty, 
                                                sent_time=dt.datetime.utcnow(), trading_params=trading_params, acked=False)
                
                ##
                msg_ = f"Sending trades for {child_trading_model}: {trading_params}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)                
                
                self.sent_trades_dict[child_trading_model] = send_order_info
                await self.forward_trades(MsgType.SIGNAL, trading_params, source="exec_type_3")
                
            elif child_trading_model in self.sent_trades_dict:
                ##
                prev_signal = self.sent_trades_dict[child_trading_model].trading_params.signal_df.loc['signal']
                
                expected_qty = self.sent_trades_dict[child_trading_model].expected_qty
                if prev_signal != current_signal:
                    expected_qty = self.child_id_weights[child_trading_model] * np.sign(current_signal)

                    msg_ = f"Signal changed for {child_trading_model}. Sending new trades. Previous Signal: {prev_signal}, Current Signal: {current_signal}. Expected Qty: {expected_qty}"
                    configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)

                ###
                trading_params = self.get_trading_params(trades_df.iloc[-1], expected_qty)
                curr_ack = self.sent_trades_dict[child_trading_model].acked
                send_order_info = SendOrderInfo(child_trading_model=child_trading_model, symbol=trading_params.symbol, expected_qty=expected_qty,
                                                sent_time=dt.datetime.utcnow(), trading_params=trading_params, acked=curr_ack)
                
                msg_ = f"Publishing trades for existing child_trading_model: {child_trading_model}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)
                                
                self.sent_trades_dict[child_trading_model] = send_order_info
                await self.pub_data(MsgType.SIGNAL, trading_params)                

        else:
            if child_trading_model in self.sent_trades_dict:
                msg_ = f"Publishing Square off trades for {child_trading_model}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)
                
                trading_params = self.get_trading_params(trades_df.iloc[-1], expected_qty=0)
                
                self.sent_trades_dict[child_trading_model].trading_params = trading_params
                
                await self.pub_data(MsgType.SIGNAL, trading_params)
                    
    
    async def execute_all_momentum_trades(self, trades_df):
        nav = await self.manage_nav("momentum")
        
        for indx in range(len(trades_df)):
            row = trades_df.iloc[indx]
            child_trading_model = row["child_trading_model"]
            current_signal = row['signal']

            weight = self.child_id_weights[child_trading_model]
            expected_qty = ((nav * weight) / row['price'])*current_signal
            trading_params: TradingParams = self.get_trading_params(row, expected_qty)
            send_order_info = SendOrderInfo(child_trading_model=child_trading_model, symbol=trading_params.symbol, expected_qty=expected_qty, 
                                            sent_time=dt.datetime.utcnow(), trading_params=trading_params)
            
            
            if child_trading_model not in self.sent_trades_dict:
                if int(current_signal) == 0 or expected_qty == 0:
                    continue
                
                msg_ = f"Sending trades for {child_trading_model}: {trading_params}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)                
                
                self.sent_trades_dict[child_trading_model] = send_order_info
                await self.forward_trades(MsgType.SIGNAL, trading_params, source="exec_type_2")
                
            elif child_trading_model in self.sent_trades_dict:
                msg_ = f"Publishing New Trades for child_trading_model: {child_trading_model}: {trading_params}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)
                
                self.sent_trades_dict[child_trading_model].trading_params = trading_params
                await self.pub_data(MsgType.SIGNAL, trading_params)                                  
        
    
    # async def handle_exec_type_2(self, trades_df):
    async def handle_exec_type_2(self, child_trading_model, trades_df, trades_df_diff, current_signal, signal_price):
        """
        Handle Crypto Pairs trades
        """
        if current_signal != 0:
            if self.init_new_trade_check_1_3_4(child_trading_model, trades_df_diff):
                qty1, qty2 = self.get_crypto_pairs_quantity(child_trading_model=child_trading_model, leg1=trades_df.iloc[-1]['trading_symbol1'], leg2=trades_df.iloc[-1]['trading_symbol2'], leg1_price=trades_df.iloc[-1]['price_l1'], leg2_price=trades_df.iloc[-1]['price_l2'], current_signal=current_signal)

                qty1 = qty1 * np.sign(current_signal)
                qty2 = qty2 * np.sign(current_signal) * -1

                trading_params: TradingParamsMleg = self.get_trading_params(trades_df.iloc[-1], expected_qty=qty1, legs=2, expected_qty2=qty2)

                send_order_info = SendOrderInfo(child_trading_model=child_trading_model, symbol=trading_params.symbol1, expected_qty=qty1, sent_time=dt.datetime.utcnow(), trading_params=trading_params, acked=False)
                
                ##
                msg_ = f"Sending trades for {child_trading_model}: {trading_params}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)

                ##
                self.sent_trades_dict[child_trading_model] = send_order_info
                await self.forward_trades(MsgType.SIGNAL, trading_params, source="exec_type_2")
            
            elif child_trading_model in self.sent_trades_dict:
                prev_signal = self.sent_trades_dict[child_trading_model].trading_params.signal_df.loc['signal']
                expected_qty1 = self.sent_trades_dict[child_trading_model].trading_params.expected_qty1
                expected_qty2 = self.sent_trades_dict[child_trading_model].trading_params.expected_qty2

                if prev_signal != current_signal:
                    qty1, qty2 = self.get_crypto_pairs_quantity(child_trading_model=child_trading_model, leg1=trades_df.iloc[-1]['trading_symbol1'], leg2=trades_df.iloc[-1]['trading_symbol2'], leg1_price=trades_df.iloc[-1]['price_l1'], leg2_price=trades_df.iloc[-1]['price_l2'], current_signal=current_signal)
                    
                    expected_qty1 = qty1 * np.sign(current_signal)
                    expected_qty2 = qty2 * np.sign(current_signal) * -1

                    msg_ = f"Signal changed for {child_trading_model}. Sending new trades. Previous Signal: {prev_signal}, Current Signal: {current_signal}. Expected Qty L1: {expected_qty1} Expected Qty L2: {expected_qty2}"
                    configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)
                
                ##
                trading_params: TradingParamsMleg = self.get_trading_params(trades_df.iloc[-1], expected_qty=expected_qty1, legs=2, expected_qty2=expected_qty2)
                curr_ack = self.sent_trades_dict[child_trading_model].acked
                send_order_info = SendOrderInfo(child_trading_model=child_trading_model, symbol=trading_params.symbol1, expected_qty=expected_qty1,
                                                sent_time=dt.datetime.utcnow(), trading_params=trading_params, acked=curr_ack)
                
                msg_ = f"Publishing trades for existing child_trading_model: {child_trading_model}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)

                self.sent_trades_dict[child_trading_model] = send_order_info
                await self.pub_data(MsgType.SIGNAL, trading_params)
        
        else:
            if child_trading_model in self.sent_trades_dict:
                msg_ = f"Publishing Square off trades for {child_trading_model}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)
                
                trading_params = self.get_trading_params(trades_df.iloc[-1], expected_qty=0, legs=2, expected_qty2=0)
                self.sent_trades_dict[child_trading_model].trading_params = trading_params
                
                await self.pub_data(MsgType.SIGNAL, trading_params)


    async def handle_exec_type_6(self, child_trading_model, trades_df, trades_df_diff, current_signal, signal_price):
        """
        Handle Crypto Pairs trades. Similar to exec_type_2, but we take init actions given current singal and not signal diff
        """

        init_process_status = self.child_model_init_action_dict.get(child_trading_model, 0)
        self.child_model_init_action_dict[child_trading_model] = 1
        if current_signal != 0:

            if init_process_status == 0:
                qty1, qty2 = self.get_crypto_pairs_quantity(child_trading_model=child_trading_model, leg1=trades_df.iloc[-1]['trading_symbol1'], leg2=trades_df.iloc[-1]['trading_symbol2'], leg1_price=trades_df.iloc[-1]['price_l1'], leg2_price=trades_df.iloc[-1]['price_l2'], current_signal=current_signal)

                qty1 = qty1 * np.sign(current_signal)
                qty2 = qty2 * np.sign(current_signal)*-1

                trading_params: TradingParamsMleg = self.get_trading_params(trades_df.iloc[-1], expected_qty=qty1, legs=2, expected_qty2=qty2, is_init=True)

                send_order_info = SendOrderInfo(child_trading_model=child_trading_model, symbol=trading_params.symbol1, expected_qty=qty1, sent_time=dt.datetime.utcnow(), trading_params=trading_params, acked=False)
                
                ##
                msg_ = f"Sending trades for {child_trading_model}: {trading_params}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)

                ##
                self.sent_trades_dict[child_trading_model] = send_order_info
                await self.forward_trades(MsgType.SIGNAL, trading_params, source="exec_type_6")

            elif self.init_new_trade_check_1_3_4(child_trading_model, trades_df_diff):
                qty1, qty2 = self.get_crypto_pairs_quantity(child_trading_model=child_trading_model, leg1=trades_df.iloc[-1]['trading_symbol1'], leg2=trades_df.iloc[-1]['trading_symbol2'], leg1_price=trades_df.iloc[-1]['price_l1'], leg2_price=trades_df.iloc[-1]['price_l2'], current_signal=current_signal)

                qty1 = qty1 * np.sign(current_signal)
                qty2 = qty2 * np.sign(current_signal) * -1

                trading_params: TradingParamsMleg = self.get_trading_params(trades_df.iloc[-1], expected_qty=qty1, legs=2, expected_qty2=qty2)

                send_order_info = SendOrderInfo(child_trading_model=child_trading_model, symbol=trading_params.symbol1, expected_qty=qty1, sent_time=dt.datetime.utcnow(), trading_params=trading_params, acked=False)
                
                ##
                msg_ = f"Sending trades for {child_trading_model}: {trading_params}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)

                ##
                self.sent_trades_dict[child_trading_model] = send_order_info
                await self.forward_trades(MsgType.SIGNAL, trading_params, source="exec_type_6")
            
            elif child_trading_model in self.sent_trades_dict:
                prev_signal = self.sent_trades_dict[child_trading_model].trading_params.signal_df.loc['signal']
                expected_qty1 = self.sent_trades_dict[child_trading_model].trading_params.expected_qty1
                expected_qty2 = self.sent_trades_dict[child_trading_model].trading_params.expected_qty2

                if prev_signal != current_signal:
                    qty1, qty2 = self.get_crypto_pairs_quantity(child_trading_model=child_trading_model, leg1=trades_df.iloc[-1]['trading_symbol1'], leg2=trades_df.iloc[-1]['trading_symbol2'], leg1_price=trades_df.iloc[-1]['price_l1'], leg2_price=trades_df.iloc[-1]['price_l2'], current_signal=current_signal)

                    expected_qty1 = qty1 * np.sign(current_signal)
                    expected_qty2 = qty2 * np.sign(current_signal) * -1

                    msg_ = f"Signal changed for {child_trading_model}. Sending new trades. Previous Signal: {prev_signal}, Current Signal: {current_signal}. Expected Qty L1: {expected_qty1} Expected Qty L2: {expected_qty2}"
                    configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)
                
                ##
                trading_params: TradingParamsMleg = self.get_trading_params(trades_df.iloc[-1], expected_qty=expected_qty1, legs=2, expected_qty2=expected_qty2)
                curr_ack = self.sent_trades_dict[child_trading_model].acked
                send_order_info = SendOrderInfo(child_trading_model=child_trading_model, symbol=trading_params.symbol1, expected_qty=expected_qty1,
                                                sent_time=dt.datetime.utcnow(), trading_params=trading_params, acked=curr_ack)
                
                msg_ = f"Publishing trades for existing child_trading_model: {child_trading_model}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)

                self.sent_trades_dict[child_trading_model] = send_order_info
                await self.pub_data(MsgType.SIGNAL, trading_params)
        
        else:
            if child_trading_model in self.sent_trades_dict:
                msg_ = f"Publishing Square off trades for {child_trading_model}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)
                
                trading_params = self.get_trading_params(trades_df.iloc[-1], expected_qty=0, legs=2, expected_qty2=0)
                self.sent_trades_dict[child_trading_model].trading_params = trading_params
                
                await self.pub_data(MsgType.SIGNAL, trading_params)

    ##
    def get_gmv(self):
        try:
            curr_datetime = dt.datetime.now()
            curr_date = curr_datetime.date()
            if (self.last_gmv_update_date is None) or (curr_date != self.last_gmv_update_date and configObject.use_compounding):
                self.gmv = query_gmv(curr_datetime)
                self.last_gmv_update_date = curr_date
                msg_ = f"GMV updated successfully: {self.gmv}"
                configObject.masterlog.get_logger("get_gmv", "info")(msg_)

            return self.gmv
        
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = f"Error in get_gmv: {e} \n {tb}"
            configObject.masterlog.get_logger("get_gmv", "error")(msg_)
            raise Exception(f"Error in get_gmv: {e} \n {tb}")

    def get_trade_dollar_qty(self, child_trading_model):
        ## TEMP FIX: model_weight table is empty; default weight to 1 for now.
        ## TODO(permanent): populate model_weight via the weights pipeline and remove this default + cap.
        weight = self.child_id_weights.get(child_trading_model, 1)
        return min(weight * self.get_gmv(), MAX_TRADE_NOTIONAL_USDT)

    def get_crypto_pairs_quantity(self, child_trading_model, leg1: str, leg2: str, leg1_price: float, leg2_price: float, current_signal: int):

        ##
        dollar_qty = self.get_trade_dollar_qty(child_trading_model)
        asset1_qty_increment = self.symbol_info[leg1].min_qty_inc
        asset2_qty_increment = self.symbol_info[leg2].min_qty_inc
        asset1_min_size = self.symbol_info[leg1].min_order_size
        asset2_min_size = self.symbol_info[leg2].min_order_size
        qty1, qty2 = get_asset1_asset2_quantities_crypto(dollar_qty, asset1_price=leg1_price, asset2_price=leg2_price, asset1_qty_increment=asset1_qty_increment, asset2_qty_increment=asset2_qty_increment, asset1_min_size=asset1_min_size, asset2_min_size=asset2_min_size)

        return qty1, qty2

    async def get_expected_qty(self, child_trading_model, signal_price, current_signal, symbol):
        ## GMV-based sizing, consistent with get_crypto_pairs_quantity (exec_type 2).
        ## The old NAV path (manage_nav/nav_config) is not wired up for crypto.
        dollar_qty = self.get_trade_dollar_qty(child_trading_model)
        min_size = self.symbol_info[symbol].min_order_size
        qty_inc = self.symbol_info[symbol].min_qty_inc
        qty, _ = get_executed_qty_crypto(dollar_qty, signal_price, min_size, qty_inc, floor_qty=True)
        qty = _snap_to_increment(qty, qty_inc)

        expected_qty = qty * np.sign(current_signal)
        return expected_qty

    async def handle_exec_type_1(self, child_trading_model, trades_df, trades_df_diff, current_signal, signal_price):
        """
        Handle Crypto Single Asset trades
        """
        ## check if in trade and signal != existing trade signal
        if current_signal != 0:
            # if len(trades_df_diff) and child_trading_model not in self.sent_trades_dict:
            if self.init_new_trade_check_1_3_4(child_trading_model, trades_df_diff):
                ###
                last_row = trades_df.iloc[-1]
                symbol = last_row['security_symbol'] if last_row['use_table_symbol'] else last_row['trading_symbol1']
                expected_qty = await self.get_expected_qty(child_trading_model, signal_price, current_signal, symbol)

                trading_params: TradingParams = self.get_trading_params(trades_df.iloc[-1], expected_qty)
                send_order_info = SendOrderInfo(child_trading_model=child_trading_model, symbol=trading_params.symbol, expected_qty=expected_qty, 
                                                sent_time=dt.datetime.utcnow(), trading_params=trading_params, acked=False)
                
                ##
                msg_ = f"Sending trades for {child_trading_model}: {trading_params}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)                
                
                self.sent_trades_dict[child_trading_model] = send_order_info
                await self.forward_trades(MsgType.SIGNAL, trading_params, source="exec_type_1")
            
            elif child_trading_model in self.sent_trades_dict:
                ##
                prev_signal = self.sent_trades_dict[child_trading_model].trading_params.signal_df.loc['signal']

                expected_qty = self.sent_trades_dict[child_trading_model].expected_qty
                if prev_signal != current_signal:
                    last_row = trades_df.iloc[-1]
                    symbol = last_row['security_symbol'] if last_row['use_table_symbol'] else last_row['trading_symbol1']
                    expected_qty = await self.get_expected_qty(child_trading_model, signal_price, current_signal, symbol)

                    msg_ = f"Signal changed for {child_trading_model}. Sending new trades. Previous Signal: {prev_signal}, Current Signal: {current_signal}. Expected Qty: {expected_qty}"
                    configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)

                ###
                trading_params = self.get_trading_params(trades_df.iloc[-1], expected_qty)
                curr_ack = self.sent_trades_dict[child_trading_model].acked
                send_order_info = SendOrderInfo(child_trading_model=child_trading_model, symbol=trading_params.symbol, expected_qty=expected_qty,
                                                sent_time=dt.datetime.utcnow(), trading_params=trading_params, acked=curr_ack)
                
                msg_ = f"Publishing trades for existing child_trading_model: {child_trading_model}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)
                                
                self.sent_trades_dict[child_trading_model] = send_order_info
                await self.pub_data(MsgType.SIGNAL, trading_params)

        else:
            if child_trading_model in self.sent_trades_dict:
                msg_ = f"Publishing Square off trades for {child_trading_model}"
                configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)
                
                trading_params = self.get_trading_params(trades_df.iloc[-1], expected_qty=0)
                
                self.sent_trades_dict[child_trading_model].trading_params = trading_params
                
                await self.pub_data(MsgType.SIGNAL, trading_params)

                    
        

    def get_trading_params(self, trades_df: pd.Series, expected_qty, legs=1, expected_qty2=None, is_init=False):
        assert legs in [1, 2], f"Invalid legs: {legs}"
        ##
        if legs == 1:
            symbol = trades_df['security_symbol'] if trades_df['use_table_symbol'] else trades_df['trading_symbol']
            symbol_info = self.symbol_info[symbol]
            
            child_trading_model = trades_df["child_trading_model"]
        
        elif legs == 2:
            symbol1 = trades_df['security_symbol1'] if trades_df['use_table_symbol'] else trades_df['trading_symbol1']
            symbol2 = trades_df['security_symbol2'] if trades_df['use_table_symbol'] else trades_df['trading_symbol2']
            symbol_info1 = self.symbol_info[symbol1]
            symbol_info2 = self.symbol_info[symbol2]
            
            child_trading_model1 = trades_df["child_trading_model"]
            child_trading_model2 = child_trading_model1 + 1

        ##
        init_exec_id_ = trades_df['init_algo_regular_hours']
        if is_init:
            parent_id = trades_df['parent_trading_model']
            id_key = ""
            for key in self.init_exec_keys:
                id_key += "{}_".format(str(self.submodel_parameters[parent_id][key]))

            id_key = id_key[:-1]
            init_exec_id_ = self.init_exec_params[id_key]

        init_exec_params = self.execution_params[init_exec_id_]
        exit_exec_params = self.execution_params[trades_df['exit_execution_algo']]
        off_hours_exec_params = self.execution_params[init_exec_id_]

        pft_take = trades_df["pft_take"]
        pft_take_exec_params = None
        if not check_nan(pft_take):
            pft_take_exec_params = self.execution_params[trades_df['pft_take_execution_algo']]
            
        ##
        stop_loss = trades_df["stop_loss"]
        stop_loss_exec_params = None
        if not check_nan(stop_loss):
            stop_loss_exec_params = self.execution_params[trades_df['stop_loss_execution_algo']]
        
        ##
        second_entry_exec_params = None
        if not check_nan(trades_df['init_2nd_entry_execution_algo']):
            second_entry_exec_params = self.execution_params[trades_df['init_2nd_entry_execution_algo']] if not is_init else self.execution_params[init_exec_id_]
        
        ##
        if legs == 1:
            trading_params = TradingParams(symbol=symbol, expected_qty=expected_qty, child_trading_model=child_trading_model, signal_df=trades_df, init_exec_params=init_exec_params, 
                                        pft_exec_params=pft_take_exec_params, sl_exec_params=stop_loss_exec_params, exit_exec_params=exit_exec_params, second_entry_exec_params=second_entry_exec_params, off_hours_exec_params=off_hours_exec_params,
                                        contract_info=symbol_info)

        elif legs == 2:
            trading_params = TradingParamsMleg(symbol1=symbol1, symbol2=symbol2, expected_qty1=expected_qty, expected_qty2=expected_qty2, child_trading_model1=child_trading_model1, child_trading_model2=child_trading_model2, 
                                               signal_df=trades_df, init_exec_params=init_exec_params, pft_exec_params=pft_take_exec_params, sl_exec_params=stop_loss_exec_params, 
                                               exit_exec_params=exit_exec_params, second_entry_exec_params=second_entry_exec_params, off_hours_exec_params=off_hours_exec_params, 
                                               contract_info1=symbol_info1, contract_info2=symbol_info2)
        
        return trading_params
    
    
    def update_trading_signals(self, child_trading_model, trades_df):
        """
        Updates the signal with `child_trading_model` state in the database
        """
        
        state = self.child_id_info[child_trading_model].state
        if state == StrategyStatus.STOP:
            trades_df.loc[:, 'signal'] = 0

        ###
        return trades_df
    
    
    async def pub_db_signals(self):
        pass
        # await self.trades_receiver_socket.send_multipart([b'GET_DB_SIGNALS'])
        # msg_ = f"Sent GET_DB_SIGNALS to Signal Broker Router"
        # configObject.masterlog.get_logger(self.trades_receiver_logger, "info")(msg_)
    
    

