
import quickfix as fix
import random
import string
import xmltodict
import configparser
import psutil

from config import configObject
from utils.zmq_server_schema import OrderStatusState, SideEnum, TradeObjectStatus, OrderExecType, CancelStallOrderRequestMsg, ZmqServerReqMsgType
from utils.zmq_server_schema import CancellationScope, CancellationType

def round_decimal(num_str):
    integer_part, decimal_part = num_str.split('.')
    return len(decimal_part.rstrip('0'))

def generate_secret_key(length=5):
    characters = string.ascii_letters + string.digits  # Includes uppercase, lowercase letters, and digits
    secret_key = ''.join(random.choices(characters, k=length))
    return secret_key
##
def process_fix_message(fix_message: fix.Message):

    if fix_message.isSetField(16112):
        num_groups = int(fix_message.getField(16112))

        ##
        for i in range(1, num_groups+1):
            no_links_group = fix.Group(16112, 16113)
            fix_message.getGroup(i, no_links_group)

            ##
            link_id = fix.StringField(16113)
            link_type = fix.CharField(16114)

            ##
            if no_links_group.isSetField(link_id):
                no_links_group.getField(link_id)
            
            if no_links_group.isSetField(link_type):
                no_links_group.getField(link_type)
            
            ##
            link_type_value = link_type.getValue()
            link_id_value = link_id.getValue()

            if link_type_value == "P":
                return None

    if fix_message.isSetField(957):
            num_groups = int(fix_message.getField(957))
            if num_groups < 3:
                return None
            
            ##
            strategy_group = fix.Group(fix.NoStrategyParameters().getField(), fix.StrategyParameterName().getField())
            for i in range(1, num_groups+1):
                fix_message.getGroup(i, strategy_group)
                
                # Extract fields from the group
                strategy_name = strategy_group.getField(fix.StrategyParameterName().getField())
                strategy_type = strategy_group.getField(fix.StrategyParameterType().getField())
                if strategy_group.isSetField(fix.StrategyParameterValue().getField()):
                    strategy_value = strategy_group.getField(fix.StrategyParameterValue().getField())

                    if strategy_value in ["TT_TWAP", "TT_Time_Duration"]:
                        return fix_message

    elif (not fix_message.isSetField(fix.ClOrdID().getField())):
        return None
    
    else:
        return fix_message
    

def xml_to_dict(file_path):
    with open(file_path, 'r') as file:
        xml_string = file.read()
                
    data_dict = xmltodict.parse(xml_string)

    tag_name_mapping = {}
    tag_value_mapping = {}
    for tag_dict in data_dict['fix']['fields']['field']:
        tag_name_mapping[tag_dict['@number']] = tag_dict['@name']
        
        if 'value' in tag_dict:
            tag_value_mapping[tag_dict['@number']] = {}
            for value_dict in tag_dict['value']:
                try:
                    tag_value_mapping[tag_dict['@number']][value_dict['@enum']] = value_dict['@description']
                except:
                    continue    
    ##
    return tag_name_mapping, tag_value_mapping


def check_exec_type_cancelled(exec_type):
    if exec_type in ["CANCELED", "CANCELLED_BY_STP", "ORDER_CANCELLED_DUE_TO_COD_MECHANISM", "ORDER_CANCELLED_DUE_TO_POTENTIAL_TRADE_OUTSIDE_FSP_LIMITS", "ORDER_CANCELLED_DUE_TO_MARKET_MAKER_PROTECTION", \
                        "ORDER_CANCELLED_BY_CLEARING_RISK_MANAGER", "ORDER_CANCELLED_DUE_TO_TRADE_PRICE_VALIDATION", "ELIMINATED_BY_CORPORATE_EVENT", "CANCELLED_BY_MEMBER_RISK_MANAGER", \
                        "ORDER_CANCELLED_BY_MARKET_OPERATIONS", "CANCELLED_DUE_TO_KILL_COMMAND", "REMAINING_QUANTITY_KILLED", "BEGINNING_OF_PAKO_PERIOD"]:
        return True
            

def get_exec_type_enum(exec_type):
    if check_exec_type_cancelled(exec_type):
        return OrderExecType.CANCELLED

    if exec_type in ["REJECTED"]:
        return OrderExecType.REJECTED

    elif exec_type in ["EXPIRED", "DONE_FOR_DAY"]:
        return OrderExecType.EXPIRED
    
    elif exec_type == "NEW":
        return OrderExecType.NEW
    
    elif exec_type == "PARTIALLY_FILLED":
        return OrderExecType.PARTIALLY_FILLED
    
    elif exec_type == "FILLED":
        return OrderExecType.FILLED

    elif exec_type == "REPLACED":
        return OrderExecType.REPLACE

    elif exec_type == "PENDING_CANCEL":
        return OrderExecType.PENDING_CANCEL
    
    elif exec_type == "STOPPED":
        return OrderExecType.STOPPED
    
    elif exec_type == "REJECTED":
        return OrderExecType.REJECTED

    elif exec_type == "PENDING_NEW":
        return OrderExecType.PENDING_NEW
    
    elif exec_type == "CALCULATED":
        return OrderExecType.CLOSED
    
    elif exec_type == "EXPIRED":
        return OrderExecType.EXPIRED
    
    elif exec_type == "PENDING_REPLACE":
        return OrderExecType.PENDING_REPLACE
    
    elif exec_type == "TRADE":
        return OrderExecType.TRADE
    
    elif exec_type == "TRADE_CANCEL":
        return OrderExecType.TRADE_CANCEL
    
    elif exec_type == "ORDER_STATUS":
        return OrderExecType.ORDER_STATUS

    else:
        return OrderExecType.UNKNOWN
    

def get_order_status_state(ord_status, exec_type, return_enum=False):
    order_status_state = None
    if ord_status in ['NEW', "PARTIALLY_FILLED", "REPLACED", "PENDING_CANCEL", "PENDING_NEW", "PENDING_REPLACE"]:
        order_status_state = "open"
        trd_obj_state = TradeObjectStatus.OPEN
        raw_order_state = OrderStatusState.OPEN

    
    elif ord_status in ['FILLED']:
        order_status_state = "closed"
        trd_obj_state = TradeObjectStatus.CLOSED
        raw_order_state = OrderStatusState.CLOSED
    
    elif ord_status in ['CANCELED', 'EXPIRED', "DONE_FOR_DAY", "STOPPED", "SUSPENDED", "TRADE_CANCEL"]:
        order_status_state = "cancelled"
        trd_obj_state = TradeObjectStatus.CANCELLED
        raw_order_state = OrderStatusState.CANCELLED
    
    elif ord_status in ['REJECTED', 'ERROR']:
        order_status_state = "error"
        trd_obj_state = TradeObjectStatus.ERROR
        raw_order_state = OrderStatusState.ERROR

    else:
        configObject.masterlog.get_logger("get_order_status_state", "critical")("Unknown order status: {}".format(ord_status))

    if order_status_state == "open" or order_status_state is None:
        if exec_type in ["EXPIRED", "CANCELLED_BY_STP", "ORDER_CANCELLED_DUE_TO_COD_MECHANISM", "ORDER_CANCELLED_DUE_TO_POTENTIAL_TRADE_OUTSIDE_FSP_LIMITS", "ORDER_CANCELLED_DUE_TO_MARKET_MAKER_PROTECTION", \
                        "ORDER_CANCELLED_BY_CLEARING_RISK_MANAGER", "ORDER_CANCELLED_DUE_TO_TRADE_PRICE_VALIDATION", "ELIMINATED_BY_CORPORATE_EVENT", "CANCELLED_BY_MEMBER_RISK_MANAGER", \
                        "ORDER_CANCELLED_BY_MARKET_OPERATIONS", "CANCELLED_DUE_TO_KILL_COMMAND", "REMAINING_QUANTITY_KILLED", "BEGINNING_OF_PAKO_PERIOD"]:
            
            order_status_state = "cancelled"
            trd_obj_state = TradeObjectStatus.CANCELLED
            raw_order_state = OrderStatusState.CANCELLED

        elif exec_type in ["REJECTED"]:
            order_status_state = "error"
            trd_obj_state = TradeObjectStatus.ERROR
            raw_order_state = OrderStatusState.ERROR

    ##
    if return_enum:
        exec_type_enum = get_exec_type_enum(exec_type)
        return trd_obj_state, raw_order_state, exec_type_enum
    
    return order_status_state


def fix_config_default_check(config: configparser.ConfigParser):
    ##
    dd1 = "/home/ubuntu/execution_engine/clients/phalguna_mangal/fixapp/TT-FIX44.xml"
    dd2 = "/data/execution_engine/clients/phalguna_mangal/fixapp/TT-FIX44.xml"

    assert config['FilelogPath'] == "./logs", "FileLogPath should be set to ./logs"
    assert config['FileStorePath'] == "./store", "FileStorePath should be set to ./store"
    assert config['StartTime'] == "20:30:00", "StartTime should be set to 20:30:00"
    assert config['StartDay'] == "Sun", "StartDay should be set to Sun"
    assert config['EndTime'] == "23:50:00", "EndTime should be set to 22:00:00"
    assert config['EndDay'] == "Fri", "EndDay should be set to Fri"
    assert config['UseDataDictionary'] == "Y", "UseDataDictionary should be set to Y"
    assert (config['DataDictionary'] == dd1) or (config['DataDictionary'] == dd2), "DataDictionary should be set to ./clients/phalguna_mangal/fixapp/TT-FIX44.xml"
    assert config['HeartBtInt'] == "30", "HeartBtInt should be set to 30"
    assert config['ConnectionType'] == "initiator", "ConnectionType should be set to initiator"
    assert config['ReconnectInterval'] == "2", "ReconnectInterval should be set to 2"
    assert config['BeginString'] == "FIX.4.4", "BeginString should be set to FIX.4.4"
    assert config['resetSeqNumFlag'] == "Y", "resetSeqNumFlag should be set to Y"

def order_routing_session_check(session: configparser.ConfigParser, branch):
    ##
    if branch in ["uat", "dev"]:
        assert session['SenderCompID'] == "SSaurabh_Order_Routing_2", "SenderCompID should be set to SSaurabh_Order_Routing_2"
        assert session['TargetCompID'] == "SSaurabh_Order_Routing_2", "TargetCompID should be set to SSaurabh_Order_Routing_2"
        # assert session['SocketConnectHost'] == "fixorderrouting-ext-uat-cert.trade.tt", "SocketConnectHost should be set to fixorderrouting-ext-uat-cert.trade.tt"
        # assert session['SocketConnectPort'] == "11502", "SocketConnectPort should be set to 11502"
        assert session['SocketConnectHost'] == "127.0.0.1", "SocketConnectHost should be set to 127.0.0.1"
        assert session['SocketConnectPort'] == "11702", "SocketConnectPort should be set to 11702"
            
    else:
        assert session['SenderCompID'] == "SSaurabh_Order_Routing", "SenderCompID should be set to SSaurabh_Order_Routing"
        assert session['TargetCompID'] == "SSaurabh_Order_Routing", "TargetCompID should be set to SSaurabh_Order_Routing"
        assert session['SocketConnectHost'] == "127.0.0.1", "SocketConnectHost should be set to 127.0.0.1"
        assert session['SocketConnectPort'] == "11702", "SocketConnectPort should be set to 11702"

def drop_copy_session_check(session: configparser.ConfigParser, branch):
    if branch in ["uat", "dev"]:
        assert session['SenderCompID'] == "SSaurabh_Drop_Copy", "SenderCompID should be set to SSaurabh_Drop_Copy"
        assert session['TargetCompID'] == "SSaurabh_Drop_Copy", "TargetCompID should be set to SSaurabh_Drop_Copy"
        assert session['SocketConnectHost'] == "127.0.0.1", "SocketConnectHost should be set to 127.0.0.1"
        assert session['SocketConnectPort'] == "11701", "SocketConnectPort should be set to 11701"
    
    else:
        assert session['SenderCompID'] == "SSaurabh_Drop_Copy", "SenderCompID should be set to SSaurabh_Drop_Copy"
        assert session['TargetCompID'] == "SSaurabh_Drop_Copy", "TargetCompID should be set to SSaurabh_Drop_Copy"
        assert session['SocketConnectHost'] == "127.0.0.1", "SocketConnectHost should be set to 127.0.0.1"
        assert session['SocketConnectPort'] == "11701", "SocketConnectPort should be set to 11701"

def recovery_session_check(session: configparser.ConfigParser, branch):

    if branch in ["uat", "dev"]:
        assert session['SenderCompID'] == "SSaurabh_Drop_Copy", "SenderCompID should be set to SSaurabh_Drop_Copy"
        assert session['TargetCompID'] == "SSaurabh_Drop_Copy", "TargetCompID should be set to SSaurabh_Drop_Copy"
        assert session['SocketConnectHost'] == "127.0.0.1", "SocketConnectHost should be set to fixrecovery-ext-uat-cert.trade.tt"
        assert session['SocketConnectPort'] == "11705", "SocketConnectPort should be set to 11505"
    
    else:
        assert session['SenderCompID'] == "SSaurabh_Drop_Copy", "SenderCompID should be set to SSaurabh_Drop_Copy"
        assert session['TargetCompID'] == "SSaurabh_Drop_Copy", "TargetCompID should be set to SSaurabh_Drop_Copy"
        assert session['SocketConnectHost'] == "127.0.0.1", "SocketConnectHost should be set to 127.0.0.1"
        assert session['SocketConnectPort'] == "11705", "SocketConnectPort should be set to 11705"
    

def fix_config_checks(config_name, config_path, branch):
    fix_config = configparser.ConfigParser()
    fix_config.read(config_path)

    if config_name == "order_routing":
        default_setting = fix_config['DEFAULT']
        session_setting = fix_config['SESSION']

        fix_config_default_check(default_setting)
        order_routing_session_check(session_setting, branch)
    
    elif config_name == "drop_copy":
        default_setting = fix_config['DEFAULT']
        session_setting = fix_config['SESSION']

        fix_config_default_check(default_setting)
        drop_copy_session_check(session_setting, branch)
    
    elif config_name == "recovery":
        session_setting = fix_config['SESSION']

        recovery_session_check(session_setting, branch)

    else:
        raise ValueError(f"Invalid config name: {config_name}")



##
def is_script_running(script_name):

    """Check if a script with the given name is running."""
    for process in psutil.process_iter(['pid', 'name', 'cmdline']):
        try:
            # 'cmdline' gives the full command-line arguments used to start the process
            if process.info['cmdline'] is None:
                continue

            if (len(process.info['cmdline']) > 1) and script_name in process.info['cmdline'][1]:
                return True

        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
            raise ValueError(f"Error while checking if the script is running: {script_name}")
    #
    raise ValueError(f"Script {script_name} is not running")


def build_stall_order_request(source, cancellation_scope: CancellationScope, cancellation_type: CancellationType, child_trading_model=None, order_id=None, underlying_symbol=None):
    msg = CancelStallOrderRequestMsg(source=source, 
                                     req_type=ZmqServerReqMsgType.CANCEL_STALL_ORDER,
                                     cancellation_scope=cancellation_scope,
                                     cancellation_type=cancellation_type,
                                     child_trading_model=child_trading_model,
                                     order_id=order_id,
                                     underlying=underlying_symbol
                                     )
    ##
    return msg
