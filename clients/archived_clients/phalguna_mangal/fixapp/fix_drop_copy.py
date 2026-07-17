

import sys
import time
import quickfix as fix
import traceback
import os
from os.path import dirname, abspath
from queue import Queue
import threading
import datetime as dt
import time
import json
import psycopg2

import faulthandler
faulthandler.enable()


file_path = dirname(abspath(__file__))
while True:
    if file_path.endswith("execution_engine"):
        break
    
    file_path = dirname(file_path)

##
sys.path.append(file_path)

from config import configObject
from clients.phalguna_mangal.fixapp.base_app import BaseFixApplication
from clients.phalguna_mangal.fixapp.fix_utils import process_fix_message
from shared_codes.utils.config_utils import connect_postgre

import warnings
warnings.filterwarnings("ignore")



class DropCopyApplication(BaseFixApplication):
    def __init__(self):
        super().__init__()
        self.redis_tx_log = "redis_drop_copy"
        self.msg_queue = Queue()

        t1 = threading.Thread(target=self.db_dump_data, args=())
        t1.daemon = True
        t1.start()
        
    def parse_fix_message(self, fix_message):
        try:
            msgType = fix.MsgType()
            fix_message.getHeader().getField(msgType)
            
            if msgType.getValue() == fix.MsgType_News:
                return

            if msgType.getValue() not in [fix.MsgType_ExecutionReport]:
                return
            
            fix_message = process_fix_message(fix_message)
            if not fix_message:
                return
            
            ## Check if clOrdID is present
            if not fix_message.isSetField(fix.ClOrdID().getField()):
                return
            
            ###
            self.dump_fix_message(fix_message, 0, "fix_drop_copy")

            ##
            message_dict = self.get_message_dict(fix_message)
            message_dict["raw_fix_message"] = fix_message.toString().replace(chr(1), "|")
            db_symbol = self.get_symbol_fix_message(fix_message)

            self.msg_queue.put((message_dict, db_symbol, 0))
            
        except Exception as e:
            msg_ = "Error parsing fix message: {}".format(fix_message.toString().replace(chr(1), "|"))
            msg_ += "\n {}".format(traceback.format_exc())
            
            configObject.masterlog.get_logger("fix_drop_copy", "critical")(msg_)

    def get_child_model(self, message_dict):
        try:
            text_A = message_dict["TextA"]
            child_model = text_A.split("-")[1]
            return child_model
        except Exception as e:
            msg_ = f"Error Getting Child Model \n {message_dict}"
            configObject.masterlog.get_logger("fix_drop_copy", "info")(msg_)
            return -9999
        
    def get_signal_id(self, message_dict):
        try:
            text_A = message_dict["TextA"]
            signal_id = text_A.split("-")[0]
            return int(signal_id)
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Error getting signal id: {tb_}\n\n{str(message_dict)}"
            configObject.masterlog.get_logger("fix_drop_copy", "warning")(msg_)
            return -9999

    def get_side(self, message_dict):
        try:
            side = message_dict['Side']
            if side in ["BUY", "SELL_PLUS"]:
                return "buy"
        
            elif side in ["SELL", "SELL_SHORT", "BUY_MINUS"]:
                return "sell"

            else:
                msg_ = "Unknown side: {}".format(side)
                configObject.masterlog.get_logger("fix_drop_copy", "warning")(msg_)
        
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Error getting side: {tb_}\n\n{str(message_dict)}"
            configObject.masterlog.get_logger("fix_drop_copy", "info")(msg_)
            return "err"


    def get_total_quantity(self, message_dict):
        try:
            side = self.get_side(message_dict)
            side_mult = 1 if side == "buy" else -1
            total_quantity = int(message_dict['OrderQty']) * side_mult
            return total_quantity
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Error getting total quantity: {tb_}\n\n{str(message_dict)}"
            configObject.masterlog.get_logger("fix_drop_copy", "info")(msg_)
            return -9999
    
    def get_executed_quantity(self, message_dict):
        try:
            side = self.get_side(message_dict)
            side_mult = 1 if side == "buy" else -1
            executed_quantity = int(message_dict.get("LastShares", 0)) * side_mult
            return executed_quantity

        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Error getting executed quantity: {tb_}\n\n{str(message_dict)}"
            configObject.masterlog.get_logger("fix_drop_copy", "info")(msg_)
            return 0
        
    def get_avg_price(self, message_dict):
        try:
            avg_price = float(message_dict["AvgPx"])
            return avg_price
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Error getting avg price: {tb_}\n\n{str(message_dict)}"
            configObject.masterlog.get_logger("fix_drop_copy", "info")(msg_)
            return 0
    

    def get_remaining_quantity(self, message_dict):
        try:
            side = self.get_side(message_dict)
            side_mult = 1 if side == "buy" else -1
            remaining_quantity = int(message_dict["LeavesQty"]) * side_mult
            return remaining_quantity
        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = "Error getting remaining quantity: {}\n\n{}".format(tb_, str(message_dict))
            configObject.masterlog.get_logger("fix_drop_copy", "info")(msg_)

    def db_dump_data(self):
        conn, cursor = connect_postgre(db_user='execution_engine', direct_conn=True)

        while 1:
            try:
                while not self.msg_queue.empty():
                    data_tup = self.msg_queue.get()
                    message_dict, db_symbol, retry_cnt = data_tup

                    if conn.closed:
                        conn, cursor = connect_postgre(db_user='execution_engine', direct_conn=True)

                    if retry_cnt > 5:
                        msg_ = "Failed to dump fix message: {}".format(message_dict["raw_fix_message"])
                        configObject.masterlog.get_logger("fix_drop_copy", "warning")(msg_)

                        msg_ = "Failed to dump message_dict"
                        configObject.masterlog.get_logger("fix_drop_copy", "warning")(msg_)
                        continue

                    ##
                    sent_time = message_dict.get('SendingTime', dt.datetime.now().strftime("%Y%m%d-%H:%M:%S.%f"))
                    sent_time = dt.datetime.strptime(sent_time, "%Y%m%d-%H:%M:%S.%f").astimezone(dt.timezone.utc)

                    ##
                    order_id = message_dict.get('ORDER_ID', '')
                    redis_order_id = order_id
                    if order_id != '':
                        redis_order_id = self.get_order_id_mapping(order_id)
                    
                    exec_purpose1 = self.get_order_exec_purpose(order_id)
                    exec_purpose2 = self.get_order_exec_purpose(redis_order_id)
                    exec_purpose = max(exec_purpose1, exec_purpose2)

                    ##
                    price = message_dict.get('Price', 0)

                    dump_dict = {}
                    dump_dict['timestamp'] = sent_time
                    dump_dict['child_trading_model'] = self.get_child_model(message_dict)
                    dump_dict['symbol'] = db_symbol
                    dump_dict['total_quantity'] = self.get_total_quantity(message_dict)
                    dump_dict['executed_quantity'] = self.get_executed_quantity(message_dict)
                    dump_dict['price'] = price
                    dump_dict['avg_price'] = self.get_avg_price(message_dict)
                    dump_dict['remaining_quantity'] = self.get_remaining_quantity(message_dict)
                    dump_dict['side'] = self.get_side(message_dict)
                    dump_dict['signal_id'] = self.get_signal_id(message_dict)
                    dump_dict['order_id'] = message_dict.get('ORDER_ID', '')
                    dump_dict['error_message'] = message_dict.get('Text', '')
                    dump_dict['raw_dict'] = json.dumps(message_dict)
                    dump_dict['order_state'] = message_dict.get('order_status_state', '').lower()
                    dump_dict["exec_purpose"] = exec_purpose

                    query = """
                                INSERT INTO execution_logs (timestamp, child_trading_model, symbol, total_quantity, executed_quantity, price, avg_price, remaining_quantity, side, signal_id, order_state, order_id, error_message, raw_dict, exec_purpose)
                                VALUES (%(timestamp)s, %(child_trading_model)s, %(symbol)s, %(total_quantity)s, %(executed_quantity)s, %(price)s, %(avg_price)s, %(remaining_quantity)s, %(side)s, %(signal_id)s, %(order_state)s, %(order_id)s, %(error_message)s, %(raw_dict)s, %(exec_purpose)s)
                                ;
                            """

                    ##
                    cursor.execute(query, dump_dict)
                    conn.commit()

                    ##
                    if redis_order_id != order_id:
                        dump_dict['order_id'] = redis_order_id
                        cursor.execute(query, dump_dict)
                        conn.commit()

                    msg_ = f"Dumped data for order_id: Order id: {order_id}, redis_order_id: {redis_order_id}"
                    configObject.masterlog.get_logger("fix_drop_copy", "info")(msg_)

                ##
                if self.msg_queue.empty():
                    time.sleep(0.05)
                    
            except (psycopg2.OperationalError, psycopg2.InterfaceError) as e:
                try:
                    msg_ = "Error in db_dump_data: {}".format(e)
                    configObject.masterlog.get_logger("fix_drop_copy", "error")(msg_)
                    time.sleep(5)
                    conn, cursor = connect_postgre(db_user='execution_engine', direct_conn=True)

                    ##
                    self.msg_queue.put((message_dict, db_symbol, retry_cnt+1))
                    continue
                
                except Exception as e:
                    tb_ = traceback.format_exc()
                    msg_ = "Error in db_dump_data: {}\n{}".format(e, tb_)
                    configObject.masterlog.get_logger("fix_drop_copy", "warning")(msg_)

            except Exception as e:
                msg_ = f"{message_dict}"
                configObject.masterlog.get_logger("fix_drop_copy", "info")(msg_)

                self.msg_queue.put((message_dict, db_symbol, retry_cnt+1))
                
                tb_ = traceback.format_exc()
                msg_ = "Error processing fix message: {}".format(tb_)
                configObject.masterlog.get_logger("fix_drop_copy", "warning")(msg_)
                
                time.sleep(5)
                try:
                    if not conn.closed:
                        conn.rollback()

                    ## Reconnect
                    conn, cursor = connect_postgre(db_user='execution_engine', direct_conn=True)
                    
                except Exception as e:
                    pass

    def onLogon(self, sessionID):        
        print("\n\n\n", "-"*50, "\nLogged on to DROP COPY\n\n")
        
        ##
        msg_ = f"Drop Copy FIX SESSION: {sessionID} Logged IN"
        configObject.masterlog.get_logger("fix_drop_copy", "warning")(msg_)
        self.is_connected = True
    
    def toAdmin(self, message, sessionID):
        msgType = fix.MsgType()
        message.getHeader().getField(msgType)
        if msgType.getValue() == fix.MsgType_Logon:
            print("Sending Logon message")
            password = str(os.environ.get("FIX_DROP_COPY"))
            message.setField(fix.Password(password))
            message.setField(fix.ResetSeqNumFlag(True))  # Reset sequence numbers

    def snd_logout(self):
        msg_ = "Sending Logout message DROP COPY."
        configObject.masterlog.get_logger("fix_drop_copy", "info")(msg_)

        logout_msg = fix.Message()
        logout_msg.getHeader().setField(fix.MsgType(fix.MsgType_Logout))
        fix.Session.sendToTarget(logout_msg, self.sessionID)
        
    
    def onLogout(self, sessionID):
        print("\n\n\n", "-"*50, "\nLogged out from FIX. EXITING\n\n")
        
        msg_ = f"Drop Copy FIX SESSION: {sessionID} Logged OUT"
        configObject.masterlog.get_logger("fix_drop_copy", "critical")(msg_)

        # import sys; sys.exit(0)
        import time; time.sleep(2)
        print("SENDING LOGON MESSAGE")
        new_msg = fix.Message()
        new_msg.getHeader().setField(fix.MsgType(fix.MsgType_Logon))
        fix.Session.sendToTarget(new_msg, sessionID)
   
   
if __name__ == "__main__":
    # Load the configuration file
    settings = fix.SessionSettings(configObject.fix_cfg_dc)
    storeFactory = fix.FileStoreFactory(settings)
    logFactory = fix.FileLogFactory(settings)
    app = DropCopyApplication()

    # Start the initiator with the provided settings
    initiator = fix.SocketInitiator(app, storeFactory, settings, logFactory)
    initiator.start()
    print("DROP COPY FIX CLIENT STARTED")

    while 1:
        time.sleep(1)