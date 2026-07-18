

import threading
import time
import queue
import traceback
import datetime as dt

from config import configObject
from shared_codes.utils.config_utils import connect_postgre
from .base import Base
from .db_write_types import WriteTypeDB, DustOrderInfo, ExecReportGroupingInfo
from .trading_utils import ClientOrderInfoMleg, SideEnum
from utils.zmq_server_schema import OrderInfoMleg
from utils.sync_utils import dump_dust_orders, timeout

class DBWriter(Base):
    def __init__(self):
        super().__init__()
        self.db_conn, self.db_cursor = None, None
        self.check_connect_db()
        self.db_writer_event = threading.Event()

    def check_connect_db(self, force=False):
        if self.db_conn is None or self.db_cursor is None or force:
            self.db_conn, self.db_cursor = connect_postgre(db_user='execution_engine')
        
        if self.db_conn.closed or self.db_cursor.closed:
            self.db_conn, self.db_cursor = connect_postgre(db_user='execution_engine')
    

    def run_db_writer(self):
        while not self.db_writer_event.is_set():
            try:
                ## Make is non blocking
                try:
                    write_type, *data, retry_count = self.db_dump_queue.get(block=False)
                except queue.Empty:
                    time.sleep(0.5)
                    continue

                ##
                if retry_count >= 2:
                    msg_ = f"Dropping queue item after {retry_count} retries: {write_type}, payload={data}"
                    configObject.masterlog.get_logger("db_writer", "error")(msg_)
                    continue

                ##
                if write_type == WriteTypeDB.CHILD_PARENT:
                    self.write_child_parent(*data)
                elif write_type == WriteTypeDB.TRADE_LOG:
                    self.write_trade_log(*data)
                elif write_type == WriteTypeDB.EXEC_REPORT_GROUPING:
                    self.write_exec_report_grouping(*data)
                elif write_type == WriteTypeDB.DUST_ORDER:
                    if isinstance(data, list) or isinstance(data, tuple):
                        data = data[0]

                    data : DustOrderInfo
                    dump_dust_orders(id=data.id, symbol=data.symbol, side=data.side, sent_qty=data.sent_qty, executed_qty=data.executed_qty, price=data.price, source=data.source)
        
            except Exception as e:
                tb_ = traceback.format_exc()
                msg_ = f"Error in running db writer: {tb_}"
                configObject.masterlog.get_logger("db_writer", "critical")(msg_)
                time.sleep(0.5)
                self.check_connect_db(force=True)
                new_retry_count = retry_count + 1
                payload = (write_type, *data, new_retry_count)
                self.db_dump_queue.put(payload)
                continue
        
        ##
        msg_ = "DB writer thread closed"
        configObject.masterlog.get_logger("db_writer", "info")(msg_)
    
    ##
    @timeout(2, on_timeout="raise")
    def write_child_parent(self, child_order_id, parent_order_id, child_order_info):
        self.check_connect_db()

        child_order_info : ClientOrderInfoMleg

        # If order info is missing, skip persist to avoid NOT NULL violations
        if child_order_info is None:
            msg_ = f"child_order_info is None for child_order_id={child_order_id}, parent_order_id={parent_order_id}"
            configObject.masterlog.get_logger("db_writer", "error")(msg_)

            ##
            symbol1, symbol2 = None, None
            qty1, qty2 = None, None
            side1, side2 = None, None
        
        else:
            symbol1 = child_order_info.symbol1
            qty1 = float(child_order_info.qty1)
            side1 = self.get_side_name(child_order_info.side1)

            symbol2 = child_order_info.symbol2
            qty2 = float(child_order_info.qty2)
            side2 = self.get_side_name(child_order_info.side2)

        try:
            current_ts = dt.datetime.utcnow()

            query = """
                INSERT INTO child_parent_mapping (
                    timestamp, child_order_id, parent_order_id,
                    symbol1, quantity1, side1,
                    symbol2, quantity2, side2
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (child_order_id, parent_order_id)
                DO UPDATE SET
                    timestamp = EXCLUDED.timestamp,
                    symbol1 = EXCLUDED.symbol1,
                    quantity1 = EXCLUDED.quantity1,
                    side1 = EXCLUDED.side1,
                    symbol2 = EXCLUDED.symbol2,
                    quantity2 = EXCLUDED.quantity2,
                    side2 = EXCLUDED.side2
            """

            self.db_cursor.execute(query, (current_ts, child_order_id, parent_order_id, symbol1, qty1, side1, symbol2, qty2, side2))
            self.db_conn.commit()

        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Error in writing child parent mapping: {tb_}"
            configObject.masterlog.get_logger("db_writer", "critical")(msg_)
            raise e

    def get_side_name(self, side: SideEnum):
        if side == SideEnum.BUY:
            return "buy"
        elif side == SideEnum.SELL:
            return "sell"
        else:
            raise ValueError(f"Invalid side: {side}")

    @timeout(2, on_timeout="raise")
    def write_trade_log(self, data: OrderInfoMleg):

        self.check_connect_db()
        try:
            timestamp = data.updated_time
            order_state = data.trd_obj_status.name.lower()
            order_id = data.order_id
            exec_type = data.exec_type.name.lower()
            sent_qty1 = float(data.sent_qty1)
            sent_qty2 = float(data.sent_qty2)
            executed_qty1 = float(data.executed_qty1)
            executed_qty2 = float(data.executed_qty2)
            avg_price1 = float(data.avg_price1)
            avg_price2 = float(data.avg_price2)
            remaining_qty1 = float(data.remaining_qty1)
            remaining_qty2 = float(data.remaining_qty2)
            side1 = self.get_side_name(data.side1)
            fees1 = float(data.fees1)
            fees2 = float(data.fees2)

            query = """
                INSERT INTO execution_logs_crypto (
                    timestamp, order_state, order_id, exec_type,
                    sent_quantity1, sent_quantity2,
                    executed_quantity1, executed_quantity2,
                    avg_price1, avg_price2,
                    remaining_quantity1, remaining_quantity2,
                    side1, fees1, fees2
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (timestamp, order_id)
                DO UPDATE SET
                    order_state = EXCLUDED.order_state,
                    exec_type = EXCLUDED.exec_type,
                    sent_quantity1 = EXCLUDED.sent_quantity1,
                    sent_quantity2 = EXCLUDED.sent_quantity2,
                    executed_quantity1 = EXCLUDED.executed_quantity1,
                    executed_quantity2 = EXCLUDED.executed_quantity2,
                    avg_price1 = EXCLUDED.avg_price1,
                    avg_price2 = EXCLUDED.avg_price2,
                    remaining_quantity1 = EXCLUDED.remaining_quantity1,
                    remaining_quantity2 = EXCLUDED.remaining_quantity2,
                    side1 = EXCLUDED.side1,
                    fees1 = EXCLUDED.fees1,
                    fees2 = EXCLUDED.fees2
            """

            self.db_cursor.execute(query, (timestamp, order_state, order_id, exec_type, sent_qty1, sent_qty2, executed_qty1, executed_qty2, avg_price1, avg_price2, remaining_qty1, remaining_qty2, side1, fees1, fees2))
            self.db_conn.commit()

        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Error in writing trade log: {tb_}"
            configObject.masterlog.get_logger("db_writer", "critical")(msg_)
            raise e

    ##
    @timeout(2, on_timeout="raise")
    def write_exec_report_grouping(self, data: ExecReportGroupingInfo):
        self.check_connect_db()

        try:
            timestamp = dt.datetime.utcnow()
            signal_time = data.signal_time
            child_trading_model = int(data.child_trading_model)
            security_symbol = data.security_symbol
            avg_exec_price = float(data.avg_exec_price)
            signal_id = int(data.signal_id)
            side = data.side
            sent_quantity = float(data.sent_quantity)
            executed_quantity = float(data.executed_quantity)
            order_type = data.order_type
            exec_purpose = data.exec_purpose
            order_ids = data.order_ids
            trading_fee = float(data.trading_fee) if data.trading_fee is not None else None
            order_tag = data.order_tag

            query = """
                INSERT INTO execution_report_grouping (
                    timestamp, signal_time, child_trading_model, security_symbol,
                    avg_exec_price, signal_id, side, sent_quantity, executed_quantity,
                    order_type, exec_purpose, order_ids, trading_fee, order_tag
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (signal_time, order_tag, security_symbol)
                DO UPDATE SET
                    timestamp = EXCLUDED.timestamp,
                    child_trading_model = EXCLUDED.child_trading_model,
                    avg_exec_price = EXCLUDED.avg_exec_price,
                    signal_id = EXCLUDED.signal_id,
                    side = EXCLUDED.side,
                    sent_quantity = EXCLUDED.sent_quantity,
                    executed_quantity = EXCLUDED.executed_quantity,
                    order_type = EXCLUDED.order_type,
                    exec_purpose = EXCLUDED.exec_purpose,
                    order_ids = EXCLUDED.order_ids,
                    trading_fee = EXCLUDED.trading_fee
            """

            self.db_cursor.execute(query, (timestamp, signal_time, child_trading_model, security_symbol, avg_exec_price, signal_id, side, sent_quantity, executed_quantity, order_type, exec_purpose, order_ids, trading_fee, order_tag))
            self.db_conn.commit()

        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = f"Error in writing exec report grouping: {tb_}"
            configObject.masterlog.get_logger("db_writer", "critical")(msg_)
            raise e