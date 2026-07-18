
import threading
from collections import namedtuple
import datetime as dt
import os
from queue import Queue

from config import configObject
from utils.zmq_server_schema import OrderInfoMleg, SideEnum, OrderStatusState, OrderExecType, TradeObjectStatus
from .db_write_types import WriteTypeDB

PairOrderInfo = namedtuple("PairOrderInfo", ["sent_qty1", "sent_qty2", "side1", "side2", "executed_qty1", "executed_qty2", "avg_price1", "avg_price2", "remaining_qty1", "remaining_qty2", "fee1", "fee2"])

class Base:
    def __init__(self):
        self.ORDERS_DICT = {}
        self.ws_lock = threading.Lock()
        self.db_dump_queue = Queue()

    def get_headers(self):
        token = os.getenv("TREADFI_API_KEY")
        return  {
                "Authorization": f"Token {token}",
            }

    def get_ws_order_info(self, order_id: str) -> OrderInfoMleg:
        with self.ws_lock:
            if order_id in self.ORDERS_DICT:
                return self.ORDERS_DICT[order_id]
            else:
                return None

    def get_child_order_info(self, data_message) -> PairOrderInfo:
        """Get child order info"""
        pairs = data_message["pairs"]
        num_legs = len(pairs.split(","))

        ##
        parent_order_id = data_message["custom_order_id"]
        parent_order_info = self.load_raw_parent_order_info(parent_order_id)
        if parent_order_info is None:
            msg_ = f"No parent order info registered for {parent_order_id}"
            configObject.masterlog.get_logger("treadfi_ws", "info")(msg_)
            return None

        ## Single-leg (sleg) parent: registered with num_legs=1 / no symbol2. The venue
        ## sends one child order; map it onto leg-1 and zero leg-2 (side2 mirrors side1
        ## because PairOrderInfo has no optional fields and only side1 is persisted).
        if parent_order_info.get("num_legs") == 1 or parent_order_info.get("symbol2") in (None, ""):
            if len(data_message["child_orders"]) < 1:
                msg_ = f"Not enough child orders: {len(data_message['child_orders'])} < 1"
                configObject.masterlog.get_logger("treadfi_ws", "info")(msg_)
                return None

            leg1_info = data_message["child_orders"][0]
            return PairOrderInfo(
                sent_qty1=self.get_float_from_str(leg1_info["target_order_qty"]), sent_qty2=0.0,
                side1=self.get_side(leg1_info["side"]), side2=self.get_side(leg1_info["side"]),
                executed_qty1=self.get_float_from_str(leg1_info["target_executed_qty"]), executed_qty2=0.0,
                avg_price1=self.get_float_from_str(leg1_info["average_executed_price"]), avg_price2=0.0,
                remaining_qty1=self.get_float_from_str(leg1_info["target_remaining_qty"]), remaining_qty2=0.0,
                fee1=self.get_float_from_str(leg1_info["total_fee"]), fee2=0.0)

        first_symbol, second_symbol = parent_order_info["symbol1"], parent_order_info["symbol2"]
        first_oems_symbol, second_oems_symbol = self.SYMBOL_INFO_DICT[first_symbol]["oems_symbol"], self.SYMBOL_INFO_DICT[second_symbol]["oems_symbol"]

        # parsed_first_leg_symbol, parsed_second_leg_symbol = pairs.split(",")

        # assert parsed_first_leg_symbol in [first_oems_symbol, second_oems_symbol], f"Parsed first leg symbol: {parsed_first_leg_symbol} not in [first_oems_symbol: {first_oems_symbol}, second_oems_symbol: {second_oems_symbol}]"
        # assert parsed_second_leg_symbol in [first_oems_symbol, second_oems_symbol], f"Parsed second leg symbol: {parsed_second_leg_symbol} not in [first_oems_symbol: {first_oems_symbol}, second_oems_symbol: {second_oems_symbol}]"

        if len(data_message["child_orders"]) < num_legs:
            msg_ = f"Not enough child orders: {len(data_message['child_orders'])} < {num_legs}"
            configObject.masterlog.get_logger("treadfi_ws", "info")(msg_)
            return None
        
        ## data message symbol1
        parsed_first_leg_symbol = data_message["child_orders"][0]["pair"]
        parsed_second_leg_symbol = data_message["child_orders"][1]["pair"]

        leg1_info = data_message["child_orders"][0] if parsed_first_leg_symbol == first_oems_symbol else data_message["child_orders"][1]
        leg2_info = data_message["child_orders"][1] if parsed_second_leg_symbol == second_oems_symbol else data_message["child_orders"][0]

        sent_qty1 = self.get_float_from_str(leg1_info["target_order_qty"])
        sent_qty2 = self.get_float_from_str(leg2_info["target_order_qty"])

        side1 = self.get_side(leg1_info["side"])
        side2 = self.get_side(leg2_info["side"])

        executed_qty1 = self.get_float_from_str(leg1_info["target_executed_qty"])
        executed_qty2 = self.get_float_from_str(leg2_info["target_executed_qty"])

        avg_price1 = self.get_float_from_str(leg1_info["average_executed_price"])
        avg_price2 = self.get_float_from_str(leg2_info["average_executed_price"])

        remaining_qty1 = self.get_float_from_str(leg1_info["target_remaining_qty"])
        remaining_qty2 = self.get_float_from_str(leg2_info["target_remaining_qty"])

        fee1 = self.get_float_from_str(leg1_info["total_fee"])
        fee2 = self.get_float_from_str(leg2_info["total_fee"])

        ##
        return PairOrderInfo(sent_qty1=sent_qty1, sent_qty2=sent_qty2, side1=side1, side2=side2, executed_qty1=executed_qty1, executed_qty2=executed_qty2, avg_price1=avg_price1, avg_price2=avg_price2, 
                            remaining_qty1=remaining_qty1, remaining_qty2=remaining_qty2, fee1=fee1, fee2=fee2)

    
    ##
    def get_side(self, side: str) -> SideEnum:
        if side.lower() == "buy":
            return SideEnum.BUY
        elif side.lower() == "sell":
            return SideEnum.SELL
        else:
            msg_ = f"Invalid side: {side}"
            configObject.masterlog.get_logger("treadfi_ws", "error")(msg_)
            return None

    def get_float_from_str(self, value):
        if value is None:
            return 0.0
        return float(value)

    def get_updated_at(self, updated_at):
        updated_at = dt.datetime.fromisoformat(updated_at)
        if updated_at.tzinfo is not None:
            updated_at = updated_at.replace(tzinfo=None)
        return updated_at

    ##
    def update_order_info(self, order_id: str, order_info: PairOrderInfo, state: OrderStatusState, exec_type: OrderExecType, updated_at: dt.datetime, status: int) -> OrderInfoMleg:
        """
        1 = Ack/Open (From Websocket)
        2 = Filled/Closed (From Websocket/Rest)
        """

        ####
        if state == OrderStatusState.CLOSED:
            trd_obj_state = TradeObjectStatus.CLOSED
        
        elif state == OrderStatusState.CANCELLED:
            trd_obj_state = TradeObjectStatus.CANCELLED
        
        elif state == OrderStatusState.ERROR:
            trd_obj_state = TradeObjectStatus.ERROR
        
        elif state == OrderStatusState.OPEN:
            trd_obj_state = TradeObjectStatus.OPEN
        
        else:
            msg_ = f"Invalid state: {state}"
            configObject.masterlog.get_logger("treadfi_ws", "error")(msg_)
            return None
        
        ###
        order_info_mleg = OrderInfoMleg(
            order_id=order_id,
            trd_obj_status=trd_obj_state,
            raw_order_status=state,
            exec_type=exec_type,
            updated_time=updated_at,
            sent_qty1=order_info.sent_qty1,
            sent_qty2=order_info.sent_qty2,
            executed_qty1=order_info.executed_qty1,
            executed_qty2=order_info.executed_qty2,
            avg_price1=order_info.avg_price1,
            avg_price2=order_info.avg_price2,
            remaining_qty1=order_info.remaining_qty1,
            remaining_qty2=order_info.remaining_qty2,
            side1=order_info.side1,
            fees1=order_info.fee1,
            fees2=order_info.fee2,
            raw_data={}
        )

        with self.ws_lock:
            self.ORDERS_DICT[order_id] = order_info_mleg
        
        ##
        self.db_dump_queue.put((WriteTypeDB.TRADE_LOG, order_info_mleg, 0)) # 0 is the retry count
        
        ##
        self.dump_lv_order(order_id=order_id, status=status)

    ##
    def get_state(self, status: str):
        """
        Args:
            status: str

        Returns:
            state: OrderStatusState
            exec_type: OrderExecType
            redis_status: int
        """
        if status.lower() == "active":
            return OrderStatusState.OPEN, OrderExecType.NEW, 1
        elif status.lower() == "complete":
            return OrderStatusState.CLOSED, OrderExecType.CLOSED, 2
        elif status.lower() == "canceled":
            return OrderStatusState.CANCELLED, OrderExecType.CANCELLED, 2
        elif status.lower() == "finisher":
            return OrderStatusState.OPEN, OrderExecType.NEW, 1
        elif status.lower() == "scheduled":
            return OrderStatusState.OPEN, OrderExecType.NEW, 1
        elif status.lower() == "paused":
            return OrderStatusState.OPEN, OrderExecType.NEW, 1
        elif status.lower() in ["submitted", "submit"]:
            return OrderStatusState.OPEN, OrderExecType.NEW, 1
        else:
            msg_ = f"Invalid status: {status}"
            configObject.masterlog.get_logger("treadfi_ws", "error")(msg_)
            return None, None, 2
