
import sys
import time
import quickfix as fix
import redis
import traceback
import json
import re
from collections import defaultdict

from config import configObject
from shared_codes.utils.config_utils import get_current_branch
from .fix_utils import fix_config_checks, xml_to_dict, get_order_status_state

class BaseFixApplication(fix.Application):
    def __init__(self):
        super().__init__()
        self.config_checks()
        self.connect_redis()
        self.tag_name_mapping, self.tag_value_mapping = xml_to_dict(configObject.fix_xml)
        
    def config_checks(self):
        ## CHECK ALL THE FIX CONFIGS
        CURR_BRANCH = get_current_branch()

        # # checking the fix configs
        if CURR_BRANCH in ["master", "main"]:
            print("Checking ORDER ROUTING CONFIG")
            fix_config_checks("order_routing", configObject.fix_cfg_or, CURR_BRANCH)

            print("Checking Drop Copy CONFIG")
            fix_config_checks("drop_copy", configObject.fix_cfg_dc, CURR_BRANCH)

            print("Checking Recovery CONFIG")
            fix_config_checks("recovery", configObject.fix_cfg_recovery, CURR_BRANCH)

        print("All FIX Configs are correct")    
            
    
    def connect_redis(self):
        self.redis_client = redis.Redis(host='localhost', port=6379, db=0, socket_timeout=5, retry_on_timeout=True, socket_keepalive=True, decode_responses=True)
    
    # Function to check connection status and reconnect if necessary
    def check_and_reconnect(self):
        try:
            # Check connection with ping
            if self.redis_client.ping():
                configObject.masterlog.get_logger(self.redis_tx_log, "info")("Connected to Redis.")
                return True
        except (redis.ConnectionError, redis.TimeoutError) as e:
            configObject.masterlog.get_logger(self.redis_tx_log, "error")(f"Connection failed: {e}")
        
        # Attempt to reconnect
        configObject.masterlog.get_logger(self.redis_tx_log, "info")("Attempting to reconnect to Redis...")
        try:
            self.redis_client = self.connect_redis()
            if self.redis_client.ping():
                configObject.masterlog.get_logger(self.redis_tx_log, "info")("Reconnected successfully.")
                return self.redis_client
        except Exception as e:
            configObject.masterlog.get_logger(self.redis_tx_log, "critical")(f"Reconnection failed: {e}")

        return None
    
    def dump_order_exec_purpose(self, order_id, exec_purpose):
        try:
            hset_key = f"order_exec_purpose:{order_id}"
            msg_ = f"Storing order_exec_purpose: {order_id} : {exec_purpose}"
            configObject.masterlog.get_logger("fix", "info")(msg_)

            ##
            self.redis_client.set(name=hset_key, value=exec_purpose, ex=2592000) # 30 days 60 * 60 * 24 * 30

        except Exception as e:
            self.redis_client = self.check_and_reconnect()
            msg_ = "Error dumping order exec purpose: {}".format(order_id)
            msg_ += "\n {}".format(traceback.format_exc())
            configObject.masterlog.get_logger("fix", "critical")(msg_)

    def get_order_exec_purpose(self, order_id):
        try:
            hset_key = f"order_exec_purpose:{order_id}"
            exec_purpose = self.redis_client.get(hset_key)
            if exec_purpose is None:
                msg_ = "Order exec purpose not found in Redis"
                configObject.masterlog.get_logger("fix", "info")(msg_)
                return ""
            else:
                if isinstance(exec_purpose, bytes):
                    exec_purpose = exec_purpose.decode('utf-8')

                return exec_purpose
            
        except Exception as e:
            msg_ = "Error getting order exec purpose: {}".format(order_id)
            msg_ += "\n {}".format(traceback.format_exc())
            configObject.masterlog.get_logger("fix", "critical")(msg_)
            return ""            

    def dump_modify_order_key(self, key, value):
        try:
            hset_key = f"order_map:{key}"
            
            msg_ = f"Storing order_map: {key} : {value}"
            configObject.masterlog.get_logger("fix", "info")(msg_)

            ##
            self.redis_client.set(name=hset_key, value=value, ex=2592000) # 30 days 60 * 60 * 24 * 30

        except Exception as e:
            self.redis_client = self.check_and_reconnect()
            msg_ = "Error dumping modify order key: {}".format(value)
            msg_ += "\n {}".format(traceback.format_exc())
            configObject.masterlog.get_logger("fix", "critical")(msg_)
    
    ####
    def load_open_orders_mapping(self):
        cursor = 0
        pattern = "order_map:*"
        
        mapping_dict = {}
        while True:
            cursor, keys = self.redis_client.scan(cursor=cursor, match=pattern, count=1000)
            if keys:
                pipeline = self.redis_client.pipeline()
                for k in keys:
                    pipeline.get(k)
                ##
                values = pipeline.execute()
                for k, v in zip(keys, values):
                    if v is not None:
                        k = k.decode('utf-8') if isinstance(k, bytes) else k
                        v = v.decode('utf-8') if isinstance(v, bytes) else v

                        ##
                        dict_key = k.split(":", 1)[1]
                        if dict_key in mapping_dict: # Sanity check
                            msg_ = f"Duplicate key found: {dict_key} -> {mapping_dict[dict_key]} and {v}"
                            configObject.masterlog.get_logger("fix", "error")(msg_)
                        
                        ###
                        mapping_dict[dict_key] = v

            if cursor == 0:
                break
        
        ##
        mapping_json = json.dumps(mapping_dict, indent=4)
        msg_ = f"Loaded\n: {mapping_json} \nfrom Redis"
        configObject.masterlog.get_logger("fix", "info")(msg_)

        return mapping_dict

    def get_order_id_mapping(self, order_id):
        try:
            hset_key = f"order_map:{order_id}"
            order_id_mapping = self.redis_client.get(hset_key)
            if order_id_mapping is None:
                msg_ = "Order ID mapping not found in Redis"
                configObject.masterlog.get_logger("fix", "info")(msg_)
                return order_id
            else:
                if isinstance(order_id_mapping, bytes):
                    order_id_mapping = order_id_mapping.decode('utf-8')

                return order_id_mapping
            
        except Exception as e:
            msg_ = "Error getting order ID mapping: {}".format(order_id)
            msg_ += "\n {}".format(traceback.format_exc())
            configObject.masterlog.get_logger("fix", "critical")(msg_)
            return order_id

    def dump_fix_message(self, fix_message, retry_cnt, logger_name):
        if retry_cnt > 5:
            msg_ = "Failed to dump fix message: {}".format(fix_message)
            configObject.masterlog.get_logger(logger_name, "critical")(msg_)
            return
        
        try:
            fix_str = fix_message.toString()
            order_id_fix = fix_message.getField(fix.ClOrdID().getField())
            order_id = self.get_order_id_mapping(order_id_fix)

            ## Store data with 1 month expiry
            print("\n\nFIX Order ID: ", order_id_fix, "Redis Order ID: ", order_id)
            print("Storing order_id: ", order_id, fix_str.replace(chr(1), "|"))

            mapp = {"fix_message": fix_str.replace(chr(1), "|")}
            ## Storing both order_id and order_id_fix
            hset_key_order_id = f"open_order:{order_id}"
            self.redis_client.hset(hset_key_order_id, mapping=mapp)
            self.redis_client.expire(hset_key_order_id, 1209600) # 14 days 60 * 60 * 24 * 14 

            if order_id_fix != order_id:
                hset_key_order_id_fix = f"open_order:{order_id_fix}"
                self.redis_client.hset(hset_key_order_id_fix, mapping=mapp)
                self.redis_client.expire(hset_key_order_id_fix, 1209600) # 14 days 60 * 60 * 24 * 14

            return 1
        
        except Exception as e:
            msg_ = "Error dumping fix message: {}".format(fix_message)
            msg_ += "\n {}".format(traceback.format_exc())
            
            configObject.masterlog.get_logger(logger_name, "critical")(msg_)
            
            time.sleep(5)
            return self.dump_fix_message(fix_message, retry_cnt+1)
    
    def parse_fix_message(self, fix_message):
        raise NotImplementedError("parse_fix_message method not implemented")
    
    def onCreate(self, sessionID):
        self.sessionID = sessionID

    def onLogon(self, sessionID):        
        raise NotImplementedError("onLogon method not implemented")

    def onLogout(self, sessionID):
        raise NotImplementedError("onLogout method not implemented")
        # msg_ = "Logged out of FIX"
        # configObject.masterlog.get_logger("fix", "info")(msg_)
        # self.is_connected = False
    
    def toAdmin(self, message, sessionID):
        raise NotImplementedError("toAdmin method not implemented")
    
    def fromAdmin(self, message, sessionID):
        pass
    
    def toApp(self, message, sessionID):
        self.parse_fix_message(message)
        pass
    
    def fromApp(self, message, sessionID):
        self.parse_fix_message(message)


    def get_order_id(self, message_dict: dict):

        ##
        if "OrigClOrdID" in message_dict:
            return message_dict["OrigClOrdID"]

        return message_dict["ClOrdID"]
        ##

    def get_message_dict(self, fix_message: fix.Message):
        message_dict = {}
        parsed_message = fix_message.toString().split(chr(1))
        for field in parsed_message:
            field = field.split('=', 1)
            
            if len(field) == 2:
                try:
                    message_dict[self.tag_name_mapping[field[0]]] = self.tag_value_mapping[field[0]][field[1]] if field[0] in self.tag_value_mapping else field[1]
                
                except:
                    msg_ = "INVALID FIX KEY:TAG RECEVIVED: {}".format((field[0], field[1]))
                    msg_ += " \t RAW MESSAGE: {}".format(parsed_message)
                    configObject.masterlog.get_logger("fix", "critical")(msg_)  

        
        ## Get the order status state
        ord_status, exec_type = message_dict['OrdStatus'], message_dict['ExecType']
        order_status_state = get_order_status_state(ord_status, exec_type)
        message_dict["order_status_state"] = order_status_state

        if not order_status_state:
            configObject.masterlog.get_logger("order_status_state", "critical")("Unknown order status")        

        ##
        message_dict["ORDER_ID"] = self.get_order_id(message_dict)
        message_dict["SYMBOL"] = self.get_symbol_fix_message(fix_message)
        return message_dict
    
    ###
    def get_symbol_mapping_fix_string(self, fix_message: fix.Message):
        """
        To be explored later. `MAPPING_PRIORITY` is getting distorted so can't be used at the moment.
        """
        fix_message_str = fix_message.toString().replace(chr(1), "|")

        # Split into tag/value pairs
        pairs = [pair.split('=') for pair in fix_message_str.strip('|').split('|') if '=' in pair]

        # Convert to dict of lists to collect repeated tags
        tag_map = defaultdict(list)
        for tag, val in pairs:
            tag_map[tag].append(val)

        # Extract the number of entries in the repeating group (tag 454)
        count = int(tag_map['454'][0])

        # Get the lists for tags 455 (values) and 456 (keys)
        values = tag_map['455'][:count]
        keys = tag_map['456'][:count]

        # Build the dictionary by zipping keys and values
        result = dict(zip(keys, values))
        return result


    def get_symbol_fix_message(self, fix_message: fix.Message):
        MAPPING_PRIORITY = [98, 5, 97, -99]
        try:
            raw_symbol = fix_message.getField(fix.Symbol().getField())
            SYMBOL_MAPPING = {-99: raw_symbol}
            if fix_message.isSetField(454):
                num_groups = int(fix_message.getField(454))

                symbol_group = fix.Group(fix.NoSecurityAltID().getField(), fix.SecurityAltID().getField())
                for i in range(1, num_groups+1):
                    fix_message.getGroup(i, symbol_group)

                    security_alt_id = symbol_group.getField(fix.SecurityAltID().getField())
                    security_alt_id_source = symbol_group.getField(fix.SecurityAltIDSource().getField())
                    SYMBOL_MAPPING[security_alt_id_source] = security_alt_id

        except Exception as e:
            # dict_ = self.get_symbol_mapping_fix_string(fix_message)
            # SYMBOL_MAPPING.update(dict_)
            msg_ = f"{fix_message.toString().replace(chr(1), '|')}"
            configObject.masterlog.get_logger("fix_drop_copy", "info")(msg_)

            tb_ = traceback.format_exc()
            msg_ = "Error getting symbol: {}".format(tb_)
            configObject.masterlog.get_logger("fix_drop_copy", "error")(msg_)

        
        try:
            ## mapping priority
            for priority in MAPPING_PRIORITY:
                if priority in SYMBOL_MAPPING:
                    return SYMBOL_MAPPING[priority]
                
                elif str(priority) in SYMBOL_MAPPING:
                    return SYMBOL_MAPPING[str(priority)]
            
            ###
            return "NA"

        except Exception as e:
            tb_ = traceback.format_exc()
            msg_ = "Error getting symbol: {}".format(tb_)
            configObject.masterlog.get_logger("fix_drop_copy", "error")(msg_)
            return "NA"



