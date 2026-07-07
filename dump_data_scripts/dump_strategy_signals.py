
import datetime as dt
import pytz
import time
import pandas as pd
import numpy as np

import json
import time
import psycopg2
from psycopg2 import sql


from os.path import dirname, abspath
import sys

file_path = dirname(abspath(__file__))
while True:
    if file_path.endswith("project_alpha"):
        break
    
    file_path = dirname(file_path)

sys.path.append(file_path)

from config import configObject

TZ_MAPPING = {"IST": "Asia/Kolkata", "UTC": "UTC"}

def get_data():
    with open('price_dict.json', 'r') as f:
        data = json.load(f)
    
    return data['ETH-USDT.PERP']

##
conn = psycopg2.connect(user=configObject.tsdb_user, password=configObject.tsdb_password, host=configObject.tsdb_host, port=configObject.tsdb_port, database=configObject.tsdb_database)
cursor = conn.cursor()

## STATIC DB VALUES
client_num = 0
# trading_model = 1341324
entry_max_time = 300
num_order_split = 5
entry_max_mvnt = 0.01
capital = 10000
pft_take_0 = 0.01 # np.nan
pft_take_1 = 0.02
pft_take_2 = 0.03
pft_take_max_mvnt = 0.005
pft_take_max_time = 180
stop_loss = 0.05
stop_loss_max_mvnt = 0.005
stop_loss_max_time = 180
cr_contract = "ETH-USDT.PERP"

# states = [0, 1, -1]         
states = [0, 0, 0]*400
states.extend([1, 1, 1, 1, 1, 1, 1, 1])
states = [1, 1, 1]     
prob_ls = [0.2, 0.4, 0.4]
while True:

    price = float(get_data())
    coin = 'ETH'
    trading_model = 100001
    # for trading_model in [x for x in range(1, 1001)]:

    next_state_iter = np.random.choice([x for x in range(len(states))]) #
    signal = states[next_state_iter]
    signal = int(input(f"Please give signal for model {trading_model}: "))
    
    print("Signal: ", signal)
    
    signal_id = int(time.time_ns())        
    local_tz = time.tzname[0]

    ## create tz aware datetime
    signal_time = dt.datetime.now(pytz.timezone(TZ_MAPPING[local_tz]))
    signal_floor_time = dt.datetime.now(pytz.timezone(TZ_MAPPING[local_tz]))

    ## Convertig to UTC
    signal_time = signal_time.astimezone(pytz.utc)

    signal_floor_time = signal_floor_time.astimezone(pytz.utc)
    signal_floor_time = signal_floor_time.replace(second=0, microsecond=0)
    
    ##    
    data = {'signal_time': signal_time,
            'signal_floor_time': signal_floor_time,
            'client_num': str(client_num),
            'signal_id': signal_id,
            "trading_model": trading_model,
            "signal": signal,
            "destination": "CR",
            "security_symbol": cr_contract,
            "entry_max_time": entry_max_time,
            "num_order_split": num_order_split,
            "entry_max_mvnt": entry_max_mvnt,
            "price": price,
            "pft_take_0": pft_take_0,
            "pft_take_1": pft_take_1,
            "pft_take_2": pft_take_2,
            "pft_take_max_mvnt": pft_take_max_mvnt,
            "pft_take_max_time": pft_take_max_time,
            "stop_loss": stop_loss,
            "stop_loss_max_mvnt": stop_loss_max_mvnt,
            "stop_loss_max_time": stop_loss_max_time, 
            "strategy_type": "b_l"}

    insert = sql.SQL("INSERT INTO trading_db ({}) VALUES ({})").format(
    sql.SQL(',').join(map(sql.Identifier, data.keys())),
    sql.SQL(',').join(map(sql.Placeholder, data.keys())))

    # Execute the SQL query
    cursor.execute(insert, data)
    conn.commit()

    ####
    print("Inserted")
    time.sleep(1)





