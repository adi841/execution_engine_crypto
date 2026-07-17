

import sys
import time
import quickfix as fix
import signal
import asyncio
import traceback
import redis
from collections import OrderedDict
import datetime as dt
import os
from os.path import dirname, abspath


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

import warnings
warnings.filterwarnings("ignore")


class RecoveryApplication(BaseFixApplication):
    def __init__(self):
        super().__init__()
        self.redis_tx_log = "fix_recovery"
    
    def parse_fix_message(self, fix_message):
        try:
            msgType = fix.MsgType()
            fix_message.getHeader().getField(msgType)
            
            if msgType.getValue() == fix.MsgType_News:
                print(fix_message.toString())
                return

            if msgType.getValue() not in [fix.MsgType_ExecutionReport]:
                return
            
            fix_message = process_fix_message(fix_message)
            if not fix_message:
                return
            
            ## Check if clOrdID is present
            if not fix_message.isSetField(fix.ClOrdID().getField()):
                return

            self.dump_fix_message(fix_message, 0, "fix_recovery")
            
        except Exception as e:
            msg_ = "Error parsing fix message: {}".format(fix_message.toString().replace(chr(1), "|"))
            msg_ += "\n {}".format(traceback.format_exc())
            
            configObject.masterlog.get_logger("fix", "critical")(msg_)


    def onLogon(self, sessionID):        
        print("\n\n\n", "-"*50, "\nLogged on to FIX\n\n")
        
        ##
        msg_ = "Logged on to FIX"
        configObject.masterlog.get_logger("fix", "info")(msg_)
        self.is_connected = True
    
    def toAdmin(self, message, sessionID):
        msgType = fix.MsgType()
        message.getHeader().getField(msgType)
        if msgType.getValue() == fix.MsgType_Logon:
            password = str(os.environ.get("FIX_RECOVERY"))
            message.setField(fix.Password(password))
            message.setField(fix.ResetSeqNumFlag(True))  # Reset sequence numbers

    
    def onLogout(self, sessionID):
        print("\n\n\n", "-"*50, "\nLogged out from FIX. EXITING\n\n")
        import sys; sys.exit(0)
   
    ####
    def reocvery_msg(self, start_dt, end_dt):
        start_ts = start_dt.strftime("%Y%m%d-%H:%M:%S")
        end_ts = end_dt.strftime("%Y%m%d-%H:%M:%S")

        ## Send a recovery request to the exchange
        recovery_request = fix.Message()
        recovery_request.getHeader().setField(fix.MsgType("U2"))
        recovery_request.setField(fix.StringField(916, start_ts))
        recovery_request.setField(fix.StringField(917, end_ts))

        fix.Session.sendToTarget(recovery_request, self.sessionID)


if __name__ == "__main__":
    import argparse

    #
    parser = argparse.ArgumentParser(description='FIX Recovery')
    parser.add_argument('--start_datetime', type=str, help='UTC. Start date for recovery')
    parser.add_argument('--end_datetime', type=str, help='UTC. End date for recovery')
    args = parser.parse_args()

    start_dt = dt.datetime.strptime(args.start_datetime, "%Y-%m-%d %H:%M:%S")
    end_dt = dt.datetime.strptime(args.end_datetime, "%Y-%m-%d %H:%M:%S")

    # Load the configuration file
    settings = fix.SessionSettings(configObject.fix_cfg_recovery)
    storeFactory = fix.FileStoreFactory(settings)
    logFactory = fix.FileLogFactory(settings)
    app = RecoveryApplication()

    # Start the initiator with the provided settings
    initiator = fix.SocketInitiator(app, storeFactory, settings, logFactory)
    initiator.start()

    print("Wait for recovery to complete")    
    time.sleep(10)
    import ipdb; ipdb.set_trace()
    app.reocvery_msg(start_dt, end_dt)

    time.sleep(900)
    app.handle_shutdown(None, None)


# 