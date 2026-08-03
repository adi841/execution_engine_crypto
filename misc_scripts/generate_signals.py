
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
                # 60000001:{"child_model": 600001, "symbol": "6JH5", "close": 0.0066155},
                # 60000007:{"child_model": 600007, "symbol": "6JH5", "close": 0.0066155},
                # 60000008:{"child_model": 600008, "symbol": "6JH5", "close": 0.0066155},
                # 60000009:{"child_model": 600009, "symbol": "6JH5", "close": 0.0066155},
                # 60000010:{"child_model": 600010, "symbol": "6JH5", "close": 0.0066155},
                # 60000011:{"child_model": 600011, "symbol": "6JH5", "close": 0.0066155},
                70000001:{"child_model": 700001, "symbol": "MESM5", "close": 5920.0},
                # 60000099:{"child_model": 600099, "symbol": "CLJ5", "close": 73.45},
                }



# np.float64(0.0126003)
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
st_ = dt.datetime.utcnow()
db_signal_dict = {x:{} for x in mapping_dict}
d_ml = 5
for i in range(50):
    curr_signal = int(input("Enter signal: "))
    # sl_ = float(input("Enter stop loss: "))
    sl_ = 0.0
    is_pb_sl = 0
    pft_take = 0.0
    if curr_signal != 0:
        pft_take = float(input("Enter pft_take: "))
        sl_ = float(input("Enter stop loss: "))

    # tp_ = sl_*1
    for parent_stratId, info_dict in mapping_dict.items():

        sym = info_dict["symbol"]
        close = info_dict["close"]
        print("Symbol: ", sym)

        curr_time = st_ + dt.timedelta(minutes=i)
        
        ## THings to change for breakout, reversal
        # 1. pft_take to float value (critical line) in reversal
        # 2. strategy_type: reversal
        # 3. second_entry_perc_away: 0.02

        db_signal_dict[parent_stratId].setdefault("signal_time", deque(maxlen=d_ml)).append(dt.datetime.utcnow())
        db_signal_dict[parent_stratId].setdefault("signal_floor_time", deque(maxlen=d_ml)).append(curr_time)
        db_signal_dict[parent_stratId].setdefault("parent_trading_model", deque(maxlen=d_ml)).append(parent_stratId)
        db_signal_dict[parent_stratId].setdefault("signal_id", deque(maxlen=d_ml)).append(int(curr_time.timestamp()))
        db_signal_dict[parent_stratId].setdefault("signal", deque(maxlen=d_ml)).append(curr_signal)
        db_signal_dict[parent_stratId].setdefault("price", deque(maxlen=d_ml)).append(close)
        db_signal_dict[parent_stratId].setdefault("pft_take", deque(maxlen=d_ml)).append(pft_take)
        db_signal_dict[parent_stratId].setdefault("stop_loss", deque(maxlen=d_ml)).append(sl_)
        db_signal_dict[parent_stratId].setdefault("exec_type", deque(maxlen=d_ml)).append(3)
        db_signal_dict[parent_stratId].setdefault("trading_symbol", deque(maxlen=d_ml)).append(sym) # MESH5
        db_signal_dict[parent_stratId].setdefault("is_pb_sl", deque(maxlen=d_ml)).append(is_pb_sl)
        db_signal_dict[parent_stratId].setdefault("strategy_type", deque(maxlen=d_ml)).append(StrategyType.REVERSAL)

        pft_take = input("Enter profit take: ")
        pft_take = float(pft_take) if pft_take else None
        if int(curr_signal) != 0:
            second_entry_perc_away = float(input("Enter second entry perc away: "))
            second_entry_sl = float(input("Enter second entry sl: "))
        else:
            pft_take = 3400
            second_entry_perc_away = 0.02
            second_entry_sl = 0.06

        # db_signal_dict[parent_stratId].setdefault("pft_take", deque(maxlen=d_ml)).append(None)
        db_signal_dict[parent_stratId].setdefault("second_entry_perc_away", deque(maxlen=d_ml)).append(second_entry_perc_away) # How much away to put limit price after 1st entry w.r.t. to signal price
        db_signal_dict[parent_stratId].setdefault("second_entry_sl", deque(maxlen=d_ml)).append(second_entry_sl) # How much away to put limit price after 1st entry w.r.t. to signal price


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

