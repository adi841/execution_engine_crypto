
import sys; sys.path.append("..")

from data.databento.dbn_shm_utils import DbnShmDataHandler, DbnInstStatusHandler, BidAskSnapshot, InstAtrSnapshotHandler, ATR_CALC
from config import configObject
import time
import numpy as np

"""
We have set timeout limit in shm as 2 millis, after that it just returns the latest snapshot irrespective the version matching.

Objective:
    1. To test how many times we have to retry from shm in case we get bid/ask as 0. 

Conclusion:
    1. We saw that with 10e6 sims, total number of retries where < 10 across 4 symbols.
    Dataset:
        1. BBO1s (BBO 1 second)
        2. OHLCV (1 second)
"""

dbn_ba_shm_reader = DbnShmDataHandler(name=configObject.shm_l2_trade_parameters["name"], num_instruments=configObject.shm_l2_trade_parameters["num_instruments"], 
                        num_levels=configObject.shm_l2_trade_parameters["num_levels"], create=0, force_create=0, 
                        config_object=configObject, logger_name="shm_ba_data_reader", track=0)

def get_ba(symbol):
    ba_snapshot = dbn_ba_shm_reader.get_bid_ask_snapshot(symbol)
    bid_price_0 = ba_snapshot.bids[0][0]*(10**configObject.shm_l2_trade_price_exponent)
    ask_price_0 = ba_snapshot.asks[0][0]*(10**configObject.shm_l2_trade_price_exponent)
    return bid_price_0, ask_price_0

symbol_ls = ["MGCM5", "MNQM5", "NQM5", "GCM5"]
length_ = int(1e6)
counter_ = 0
count_mult = 0
retry_ls = np.zeros(length_, dtype=np.float64)
for cn in range(0, 10_000_000):
    # time.sleep(0.01)
    max_retry = 0
    for symbol in symbol_ls:
        ltp_info = dbn_ba_shm_reader.get_ltp_snapshot(symbol)
        price = ltp_info.ltp_price*(10**configObject.shm_l2_trade_price_exponent)
        ltp_ts = ltp_info.row_timestamp

        ipdb_ = False        
        for i in range(0, 10):
            bid_price_0, ask_price_0 = get_ba(symbol)
            if bid_price_0 == 0 or ask_price_0 == 0:
                print(i)
                continue
            
            break
        
        
        max_retry = max(max_retry, i)
    
    ##
    indx = cn % length_
    retry_ls[indx] = max_retry
    
    ##
    if cn % 1_000_000 == 0:
        max_retry = np.max(retry_ls)
        perc_999 = np.percentile(retry_ls, 99.9)
        perc_99 = np.percentile(retry_ls, 99)
        print(cn, max_retry, perc_999, perc_99)




