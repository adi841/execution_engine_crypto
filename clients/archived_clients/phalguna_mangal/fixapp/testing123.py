import sys
import time
import quickfix as fix
import xmltodict
import signal
import logging



def setup_logger(filename='log.log', logger_name="log_testing", level=logging.DEBUG):

    logger = logging.getLogger(logger_name)
    logger.setLevel(level)

    # formatter = logging.Formatter("%(asctime)s: %(message)s", datefmt="%Y-%m-%d %I:%M:%S %p")
    formatter = logging.Formatter("%(asctime)s, %(levelname)-8s [%(filename)s:%(lineno)d] %(message)s", datefmt="%Y-%m-%d %I:%M:%S %p")

    ## Settting File handler formatter to create log file
    file_handler = logging.FileHandler(filename, mode="w")
    file_handler.setLevel(level)
    file_handler.setFormatter(formatter)

    ## Settting Stream handler formatter to print logs
    stream_handler = logging.StreamHandler(sys.stdout) # sys.stdout
    stream_handler.setLevel(level)
    stream_handler.setFormatter(formatter)

    ## Adding handler to logger
    logger.addHandler(file_handler)
    logger.addHandler(stream_handler)

    return logging.getLogger(logger_name)


maserlog = setup_logger()


class HeartbeatApplication(fix.Application):

    def __init__(self):
        super().__init__()
        self.xml_dict = self.xml_to_dict()    
        signal.signal(signal.SIGINT, self.handle_logout)

    
    
    def handle_logout(self, signum, frame):
       
        maserlog.critical("Logging out. CTRL + C was pressed")
        
        if self.sessionID:
            logout_message = fix.Message()
            logout_message.getHeader().setField(fix.MsgType(fix.MsgType_Logout))
            fix.Session.sendToTarget(logout_message, self.sessionID)        
        
        ##
        time.sleep(2)
        sys.exit(0)
    
    def xml_to_dict(self, file_path="FIX44.xml"):
        with open(file_path, 'r') as file:
            xml_string = file.read()
                    
        data_dict = xmltodict.parse(xml_string)

        self.tag_name_mapping = {}
        self.tag_value_mapping = {}
        for tag_dict in data_dict['fix']['fields']['field']:
            
            self.tag_name_mapping[tag_dict['@number']] = tag_dict['@name']
            
            if 'value' in tag_dict:
                self.tag_value_mapping[tag_dict['@number']] = {}
                for value_dict in tag_dict['value']:
                    self.tag_value_mapping[tag_dict['@number']][value_dict['@enum']] = value_dict['@description']
            
    def parse_fix_message(self, fix_message):
        
        ##
        message_dict = {}
        for field in fix_message.toString().split(chr(1)):
            field = field.split('=', 1)
            
            if len(field) == 2:
                try:
                    message_dict[self.tag_name_mapping[field[0]]] = self.tag_value_mapping[field[0]][field[1]] if field[0] in self.tag_value_mapping else field[1]
                
                except:
                    import ipdb; ipdb.set_trace()
                    a = 1
                
        maserlog.info(f"Message dict: {message_dict}")
        
    def onCreate(self, sessionID):
        self.sessionID = sessionID
        maserlog.info(f"Session created: {sessionID}")

    def onLogon(self, sessionID):
        maserlog.info("Logon requested...")
        maserlog.info(f"Logged on: {sessionID}")

    def onLogout(self, sessionID):
        maserlog.info(f"Logged out: {sessionID}")

    def toAdmin(self, message, sessionID):
        maserlog.info(f"Sending admin message: {message}")

    def fromAdmin(self, message, sessionID):
        maserlog.info(f"Received admin message: {message}")

    def toApp(self, message, sessionID):
        maserlog.info(f"Sending app message: {message.toString().replace(chr(1), '|')}")

    def fromApp(self, message, sessionID):
        maserlog.info(f"Received app message: {message.toString().replace(chr(1), '|')}")
        self.parse_fix_message(message)


    def sendHeartbeat(self):
        heartbeat = fix.Message()
        heartbeat.getHeader().setField(fix.MsgType(fix.MsgType_Heartbeat))
        fix.Session.sendToTarget(heartbeat, self.sessionID)


    def get_header(self):

        ##
        new_order = fix.Message()
        new_order.getHeader().setField(fix.MsgType(fix.MsgType_NewOrderSingle))

        new_order.setField(fix.Account('simulator'))
        new_order.setField(fix.ClOrdID("OrderID_1561231774"))  # Unique order ID
        # new_order.setField(fix.ClOrdID("OrderID_" + str(int(time.time())))) # Unique order ID
        new_order.setField(fix.TargetStrategy(1001))
        new_order.setField(fix.TimeInForce('1'))
        # new_order.setField(fix.StringField(8102, 'aggressive'))
        new_order.setField(fix.Symbol('ETH-USDT.PERP')) # Stock symbol
        new_order.setField(fix.StringField(38, '20.87')) # Order Quantity
        new_order.setField(fix.TransactTime()) # Timestamp of the order
        new_order.setField(fix.StringField(8100, 'sim_binancefutures'))
        new_order.setField(fix.ExDestination('coinroutes'))
        return new_order
    
    
    #####
    def sweep_order(self):
        
        new_order = self.get_header()
        
        new_order.setField(fix.StringField(8000, 'sweep'))
        new_order.setField(fix.Side(fix.Side_BUY)) # Side (Buy or Sell)
        new_order.setField(fix.OrdType('1'))
    
        fix.Session.sendToTarget(new_order, self.sessionID)

    
    def smart_stop(self):
        
        new_order = self.get_header()

        new_order.setField(fix.StringField(8000, 'smart_stop'))
        new_order.setField(fix.Side(fix.Side_BUY)) # Side (Buy or Sell)
        new_order.setField(fix.OrdType('2'))
        new_order.setField(fix.StringField(99, "2000"))

        
        fix.Session.sendToTarget(new_order, self.sessionID)

    ####
    def twap_schedule(self):

        ##
        new_order = self.get_header()


        new_order.setField(fix.StringField(8000, 'twap'))
        new_order.setField(fix.Side(fix.Side_SELL)) # Side (Buy or Sell)
        new_order.setField(fix.OrdType('1'))
        new_order.setField(fix.Price(0.0631))

        new_order.setField(fix.StringField(8132, "60"))
        new_order.setField(fix.StringField(8133, "1200"))
        
        ## POST ONLY
        new_order.setField(fix.BoolField(8122, True))
        
        fix.Session.sendToTarget(new_order, self.sessionID)
    
    
    def sendSmartPost(self):
        
        ##
        new_order = self.get_header()

        new_order.setField(fix.StringField(8000, 'smart_post'))
        new_order.setField(fix.Side(fix.Side_SELL)) # Side (Buy or Sell)
        new_order.setField(fix.OrdType('1'))
        new_order.setField(fix.BoolField(8122, True))

        # new_order.setField(fix.Price(1500))

        fix.Session.sendToTarget(new_order, self.sessionID)
        
        
        pass
    

    def sendOrder(self, type_=None):
        new_order = fix.Message()
        new_order.getHeader().setField(fix.MsgType(fix.MsgType_NewOrderSingle))

        new_order.setField(fix.Account('simulator'))
        new_order.setField(fix.ClOrdID("OrderID-" + str(int(time.time())))) # Unique order ID
        new_order.setField(fix.OrdType('2'))
        new_order.setField(fix.TargetStrategy(1001))

        new_order.setField(fix.Price(1800))

        new_order.setField(fix.TimeInForce('1'))
        new_order.setField(fix.StringField(8000, 'smart_post'))
        # new_order.setField(fix.StringField(8102, 'aggressive'))

        new_order.setField(fix.Symbol('ETH-USDT.PERP')) # Stock symbol
        new_order.setField(fix.Side(fix.Side_BUY)) # Side (Buy or Sell)
        new_order.setField(fix.StringField(38, '1.87')) # Order Quantity
        new_order.setField(fix.TransactTime()) # Timestamp of the order
        # new_order.setField(fix.StringField(8132, "60"))
        # new_order.setField(fix.StringField(8133, "160"))

        # new_order.setField(fix.ExDestination('sim_binancefutures')) # Handling Instructions (1 = Automated execution order, private, no broker intervention)
        new_order.setField(fix.StringField(8100, 'sim_binancefutures'))
        new_order.setField(fix.ExDestination('coinroutes')) # Handling Instructions (1 = Automated execution order, private, no broker intervention)

        fix.Session.sendToTarget(new_order, self.sessionID)

    def send_order_schedule_post():
        pass

    
    def cancel_order(self):
        
        ##
        new_order = fix.Message()
        new_order.getHeader().setField(fix.MsgType(fix.MsgType_OrderCancelRequest))
        
        new_order.setField(fix.Account('simulator'))
        new_order.setField(fix.ClOrdID("OrderID_1561231774"))
        
        new_order.setField(fix.ExDestination('coinroutes')) # Handling Instructions (1 = Automated execution order, private, no broker intervention)

        fix.Session.sendToTarget(new_order, self.sessionID)
        

if __name__ == "__main__":
    # Load the configuration file
    settings = fix.SessionSettings("fix_engine.cfg")
    storeFactory = fix.FileStoreFactory(settings)
    logFactory = fix.FileLogFactory(settings)
    app = HeartbeatApplication()

    # Start the initiator with the provided settings
    initiator = fix.SocketInitiator(app, storeFactory, settings, logFactory)
    initiator.start()
    
    time.sleep(5)

    # Keep the script running to maintain the connection
    # app.sendSmartPost()
    app.twap_schedule()
    # app.smart_stop()
    # app.sweep_order()
    time.sleep(30)
    app.cancel_order()
    while True:
        time.sleep(15)  

# "OrderID_1561231774"
