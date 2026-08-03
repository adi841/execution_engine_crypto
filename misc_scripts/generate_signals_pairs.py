
import pandas as pd
import datetime as dt
from collections import deque
import pickle
import zmq


import sys
sys.path.append(".")

from shared_codes.utils.dataclass_utils import StrategyType


###
# update child_id_params set security_symbol = 'MES' where child_trading_model = 600001;
# update child_id_params set security_symbol = 'ZC' where child_trading_model = 600002;
# update child_id_params set security_symbol = 'ZW' where child_trading_model = 600003;
# update child_id_params set security_symbol = 'CL' where child_trading_model = 600004;
# update child_id_params set security_symbol = 'NG' where child_trading_model = 600005;
# update child_id_params set security_symbol = '6E' where child_trading_model = 600006;
# update child_id_params set security_symbol = '6J' where child_trading_model in (600001, 600008, 600009, 600010, 600010, 600011);

mapping_dict = {
                80000001:{"child_model": 800001, "symbol1": "MNQU5", "symbol2": "MESU25", "price":3.635, "price_l1": 22970.0, "price_l2": 6319.0},
                }

########
broker_ip = "ipc:///tmp/trades_receiver"
identity = "testing_" + dt.datetime.utcnow().strftime("%Y%m%d%H%M%S")
context = zmq.Context()
socket = context.socket(zmq.DEALER)
socket.setsockopt(zmq.IDENTITY, identity.encode("utf-8"))
socket.setsockopt(zmq.RCVTIMEO, 2*1000)
socket.setsockopt(zmq.SNDTIMEO, 2*1000)
socket.connect(broker_ip)

# st_ = dt.datetime.utcnow() - dt.timedelta(days=1)
st_ = dt.datetime.utcnow() + dt.timedelta(minutes=10)
db_signal_dict = {x:{} for x in mapping_dict}
d_ml = 5
for i in range(50):
    curr_signal = int(input("Enter signal: "))
    
    if int(curr_signal) != 0:
        sl_ = float(input("Enter stop loss: "))
    else:
        sl_ = 0.005

    ##
    tp_ = None
    sl_ = None
    # if int(curr_signal) != 0:
    #     tp_ = float(input("Enter take profit: "))
    # else:
    #     tp_ = 0.01
    
    is_pb_sl = 0
    for parent_stratId, info_dict in mapping_dict.items():

        sym1 = info_dict["symbol1"]
        sym2 = info_dict["symbol2"]
        close = info_dict["price"]
        price_l1 = info_dict["price_l1"]
        price_l2 = info_dict["price_l2"]
        print("Symbol: ", sym1, sym2, close)

        curr_time = st_ + dt.timedelta(minutes=i)
        
        db_signal_dict[parent_stratId].setdefault("signal_time", deque(maxlen=d_ml)).append(dt.datetime.utcnow())
        db_signal_dict[parent_stratId].setdefault("signal_floor_time", deque(maxlen=d_ml)).append(curr_time)
        db_signal_dict[parent_stratId].setdefault("parent_trading_model", deque(maxlen=d_ml)).append(parent_stratId)
        db_signal_dict[parent_stratId].setdefault("signal_id", deque(maxlen=d_ml)).append(int(curr_time.timestamp()))
        db_signal_dict[parent_stratId].setdefault("signal", deque(maxlen=d_ml)).append(curr_signal)
        db_signal_dict[parent_stratId].setdefault("price", deque(maxlen=d_ml)).append(close)
        db_signal_dict[parent_stratId].setdefault("price_l1", deque(maxlen=d_ml)).append(price_l1)
        db_signal_dict[parent_stratId].setdefault("price_l2", deque(maxlen=d_ml)).append(price_l2)
        
        db_signal_dict[parent_stratId].setdefault("pft_take", deque(maxlen=d_ml)).append(tp_)
        db_signal_dict[parent_stratId].setdefault("stop_loss", deque(maxlen=d_ml)).append(sl_)
        db_signal_dict[parent_stratId].setdefault("strategy_type", deque(maxlen=d_ml)).append(StrategyType.REVERSAL)
        db_signal_dict[parent_stratId].setdefault("exec_type", deque(maxlen=d_ml)).append(4)
        db_signal_dict[parent_stratId].setdefault("trading_symbol1", deque(maxlen=d_ml)).append(sym1)
        db_signal_dict[parent_stratId].setdefault("trading_symbol2", deque(maxlen=d_ml)).append(sym2)
        db_signal_dict[parent_stratId].setdefault("is_pb_sl", deque(maxlen=d_ml)).append(is_pb_sl)
        
        
        se_signal = int(input("Enter second entry signal: "))
        db_signal_dict[parent_stratId].setdefault("second_entry_signal", deque(maxlen=d_ml)).append(se_signal)

        db_signal_dict[parent_stratId].setdefault("second_entry_perc_away", deque(maxlen=d_ml)).append(None) # How much away to put limit price after 1st entry w.r.t. to signal price
        db_signal_dict[parent_stratId].setdefault("second_entry_sl", deque(maxlen=d_ml)).append(None) # How much away to put limit price after 1st entry w.r.t. to signal price

        # # Additional params for reversal
        # if int(curr_signal) != 0:
        #     second_entry_perc_away = float(input("Enter second entry perc away: "))
        #     second_entry_sl = float(input("Enter second entry sl: "))
        # else:
        #     pft_take = 3.66
        #     second_entry_perc_away = 0.02
        #     second_entry_sl = 0.06

        # # db_signal_dict[parent_stratId].setdefault("pft_take", deque(maxlen=d_ml)).append(None)
        # db_signal_dict[parent_stratId].setdefault("second_entry_perc_away", deque(maxlen=d_ml)).append(second_entry_perc_away) # How much away to put limit price after 1st entry w.r.t. to signal price
        # db_signal_dict[parent_stratId].setdefault("second_entry_sl", deque(maxlen=d_ml)).append(second_entry_sl) # How much away to put limit price after 1st entry w.r.t. to signal price


    ##
    if len(db_signal_dict[parent_stratId]['is_pb_sl']) < 5:
        continue
    
    
    msg_ = f"Sending data to broker"
    print(msg_)
    # import ipdb; ipdb.set_trace()
    for parent_stratId in db_signal_dict:
        df = pd.DataFrame(db_signal_dict[parent_stratId])
        df = df.sort_values(by=["signal_time"], ascending=[True])
        socket.send(pickle.dumps(df))
        
        # Wait for the acknowledgement
        msg_dealer = socket.recv()

        msg_ = f"Received message from broker: {msg_dealer}"
        print(msg_)

