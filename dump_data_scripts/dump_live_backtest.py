
import multiprocessing
import subprocess
import datetime as dt
import psycopg2
from psycopg2 import sql
from os.path import dirname, abspath
import sys
import time
import json
import pandas as pd
import psycopg2
import psycopg2.extras as psycopg2_e
import random


##
MODEL_RNG = [500, 505]
COIN = 'BTCUSDT'
COIN_CR = 'BTC-USDT.PERP'

BUY_DICT_1 = {500: 3, 501: 3, 502: 4, 503: 4, 504: 5}
SELL_DICT_1 = {500: 10, 501: 15, 502: 12, 503: 13, 504: 17}

BUY_DICT_2 = {500: 15, 501: 16, 502: 15, 503: 20, 504: 18}
SELL_DICT_2 = {500: 20, 501: 22, 502: 30, 503: 31, 504: 29}

file_path = dirname(abspath(__file__))
while True:
    if file_path.endswith("project_alpha"):
        break
    
    file_path = dirname(file_path)

sys.path.append(file_path)

from config import configObject

def get_data():
    with open('price_dict.json', 'r') as f:
        data = json.load(f)
    
    return data

##
def run_data_json():    
    cmd_ = "python /home/suman/project_alpha/coinRoutes/cr_websocket_data.py"
    subprocess.call(cmd_, shell=True)

##
def dump_strat_state():

    conn = psycopg2.connect(user=configObject.tsdb_user, password=configObject.tsdb_password, host=configObject.tsdb_host, port=configObject.tsdb_port, database=configObject.tsdb_database)
    cursor = conn.cursor()

    ##
    signal_time = dt.datetime.utcnow()
    for i in range(MODEL_RNG[0], MODEL_RNG[1]):
        print(i)
        data = {'timestamp': signal_time,
                'trading_model': i,
                'current_state': "start",
                'reason': None,
                "load_obj_db": False
                }


        ##
        fields = sql.SQL(',').join(map(sql.Identifier, data.keys()))
        values = sql.SQL(',').join(map(sql.Placeholder, data.keys()))

        # Create the SQL command
        insert_sql = sql.SQL("""
            INSERT INTO strategy_state ({}) 
            VALUES ({}) 
            ON CONFLICT (trading_model, timestamp) 
            DO UPDATE SET 
            current_state = EXCLUDED.current_state, 
            reason = EXCLUDED.reason, 
            load_obj_db = EXCLUDED.load_obj_db;
        """).format(fields, values)

        insert_query = """
            INSERT INTO submodel_parameters (trading_model, model_parameters) VALUES (%s, %s)
            ON CONFLICT (trading_model) DO UPDATE SET model_parameters = excluded.model_parameters;
            """

        DUMP_DICT = {"coin": COIN}
        DUMP_DICT.update({"is_live": 1})
        cursor.execute(insert_query, (i, json.dumps(DUMP_DICT)))

        # Execute the SQL query
        cursor.execute(insert_sql, data)

        ## Adding model weight
        data = {'timestamp': signal_time,
                'trading_model': i,
                'weight_mantissa': 1,
                'weight_exponent': -2
                }
        
        ##
        fields = sql.SQL(',').join(map(sql.Identifier, data.keys()))
        values = sql.SQL(',').join(map(sql.Placeholder, data.keys()))

        ##
        insert_query =  sql.SQL("""
            INSERT INTO model_weight ({}) 
            VALUES ({});
        """).format(fields, values)
        
        # Execute the SQL query
        cursor.execute(insert_query, data)

        
        
    ##
    conn.commit()
    
    ##
    print("Inserted")
    time.sleep(2)
    
    ##
    cursor.close()
    conn.close()
    
    
##
def get_nav(ts, cursor):
    
    ##
    query_ = f"""
            SELECT *
            FROM nav_table
            WHERE timestamp < '{ts}'
            ORDER BY timestamp DESC
            LIMIT 1;
    """    
    cursor.execute(query_)    
    data = cursor.fetchall()
    
    return data[-1]


##
PREV_SIGNAL_DICT = {x: 0 for x in range(MODEL_RNG[0], MODEL_RNG[1])}
CURR_QTY_DICT = {x: None for x in range(MODEL_RNG[0], MODEL_RNG[1])}
def dump_backtest_signal(counter):

    global PREV_SIGNAL_DICT, CURR_QTY_DICT
    
    ##
    conn = psycopg2.connect(user=configObject.tsdb_user, password=configObject.tsdb_password, host=configObject.tsdb_host, port=configObject.tsdb_port, database=configObject.tsdb_database)
    cursor = conn.cursor()
    
    price_dict = get_data()
    
    for model in range(MODEL_RNG[0], MODEL_RNG[1]):
        
        ##
        price = float(price_dict[COIN_CR])
        
        ##
        signal = 0
        if counter > BUY_DICT_1[model]:
            signal = 1
        
        if counter > SELL_DICT_1[model]:
            signal = 0
        
        if counter > BUY_DICT_2[model]:
            signal = 1
        
        if counter > SELL_DICT_2[model]:
            signal = 0
        
        qty = 0
        if signal != PREV_SIGNAL_DICT[model]:
            ##
            if signal == 0:
                qty = CURR_QTY_DICT[model]
                CURR_QTY_DICT[model] = None
                
            else:
                qty = 25000 / price
                CURR_QTY_DICT[model] = qty
            
        ##
        PREV_SIGNAL_DICT[model] = signal

        ##
        print(model, signal, qty, counter)

        ##
        data = {"signal_floor_time": dt.datetime.utcnow().replace(second=0, microsecond=0),
                "trading_model": model,
                "signal": signal,
                "closing_price": price,
                "quantity": qty,
                "slippage": 0.0005}

        print("dumping backtest signal", data)
        ##
        insert = sql.SQL("INSERT INTO backtest_signal ({}) VALUES ({})").format(
        sql.SQL(',').join(map(sql.Identifier, data.keys())),
        sql.SQL(',').join(map(sql.Placeholder, data.keys())))

        # Execute the SQL query
        cursor.execute(insert, data)
    
    
    ##
    conn.commit()
    
    ##
    cursor.close()
    conn.close()
            

#####
def dump_signal_live(counter):

    ##
    conn = psycopg2.connect(user=configObject.tsdb_user, password=configObject.tsdb_password, host=configObject.tsdb_host, port=configObject.tsdb_port, database=configObject.tsdb_database)
    cursor = conn.cursor()
    
    price_dict = get_data()

    ##
    for model in range(MODEL_RNG[0], MODEL_RNG[1]):
        
        pb_list = [random.uniform(0.004, 0.025) for _ in range(3)]
        pb_list = [round(x, 3) for x in pb_list]
        pb_list = sorted(pb_list)
        
        sl_ = random.uniform(0.007, 0.025)
        
        
        ##
        client_num = 0
        entry_max_time = 300
        num_order_split = 5
        entry_max_mvnt = 0.01
        pft_take_0 = pb_list[0] # np.nan
        pft_take_1 = pb_list[1]
        pft_take_2 = pb_list[2]
        pft_take_max_mvnt = 0.003
        pft_take_max_time = 180
        stop_loss = sl_
        stop_loss_max_mvnt = 0.005
        stop_loss_max_time = 180
        cr_contract = COIN_CR
        
        price = float(price_dict[cr_contract])
        
        ##
        signal = 0
        if counter > BUY_DICT_1[model]:
            signal = 1
        
        if counter > SELL_DICT_1[model]:
            signal = 0
        
        if counter > BUY_DICT_2[model]:
            signal = 1
        
        if counter > SELL_DICT_2[model]:
            signal = 0


        ##
        signal_time = dt.datetime.utcnow()
        signal_floor_time = signal_time.replace(second=0, microsecond=0)

        signal_id = int(time.time_ns())        


        data = {'signal_time': signal_time,
                'signal_floor_time': signal_floor_time,
                'client_num': str(client_num),
                'signal_id': signal_id,
                "trading_model": model,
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
                "strategy_type": "b_s"}

        insert = sql.SQL("INSERT INTO trading_db ({}) VALUES ({})").format(
        sql.SQL(',').join(map(sql.Identifier, data.keys())),
        sql.SQL(',').join(map(sql.Placeholder, data.keys())))

        # Execute the SQL query
        cursor.execute(insert, data)
    
    
    ##
    conn.commit()
    
    ##
    cursor.close()
    conn.close()
    
##
def dump_data():
    
    curr_time = dt.datetime.utcnow().replace(second=0, microsecond=0)
    
    counter = 0
    while True:
        if curr_time != dt.datetime.utcnow().replace(second=0, microsecond=0):
            counter += 1
            
            print("Counter: ", counter)
            
            ##
            dump_signal_live(counter)
            dump_backtest_signal(counter)
            print("Counter: ", counter, " Inserted")
            
            
            time.sleep(10)
            
            curr_time = dt.datetime.utcnow().replace(second=0, microsecond=0)
    
        #
        time.sleep(0.1)


##
def check_state():
    
    while True:
        time.sleep(60)
        
        ##
        conn = psycopg2.connect(user=configObject.tsdb_user, password=configObject.tsdb_password, host=configObject.tsdb_host, port=configObject.tsdb_port, database=configObject.tsdb_database)
        cursor = conn.cursor(cursor_factory=psycopg2_e.RealDictCursor)
        
        ##
        strat_tup = tuple([x for x in range(MODEL_RNG[0], MODEL_RNG[1])])
        
        query_ = f"""
        WITH RankedRows AS (
            SELECT 
                timestamp,
                trading_model,
                current_state,
                execution_state,
                ROW_NUMBER() OVER(PARTITION BY trading_model ORDER BY timestamp DESC) as rn
            FROM 
                strategy_state
            WHERE 
                trading_model in {strat_tup}
        )
        SELECT 
            timestamp,
            trading_model,
            current_state,
            execution_state
        FROM 
            RankedRows
        WHERE 
            rn = 1;
        """
        
        ##
        POS_MAP = {
            "init": 1,
            "open (pending)": 1,
            "open": 1,
            "closed": 1,
            "tp_sl_executed": 0,
            "completed": 0,
            "cancelled": 0,
            "error": 0
        }    
        
        
        cursor.execute(query_)
        result_df = pd.DataFrame(cursor.fetchall())
        
        if result_df.size:
            result_df['execution_state'] = result_df['execution_state'].fillna("completed") # assuming that the last state is completed if nan
            result_df['execution_state'] = result_df['execution_state'].map(POS_MAP)

        curr_time = dt.datetime.utcnow()
        for strat_id in strat_tup:
            
            if result_df.size:
                row_ = result_df.loc[result_df['trading_model'] == strat_id, :]
                pos_row = row_['execution_state']
                state = row_['current_state']
                ts_ = row_['timestamp'].iloc[0].tz_localize(None).to_pydatetime()
                if pos_row.size:
                    curr_pos = pos_row.values[0]
                    
                    if curr_pos and (curr_time - ts_).total_seconds() > 120:
                        msg_ = f"Position open and table 'strategy_state' is not updated for {strat_id}. Last update: {ts_}"
                        configObject.masterlog.get_logger("signal_gen", "critical")(msg_)
                    




if __name__ == '__main__':
    ##
    p1 = multiprocessing.Process(target=run_data_json)
    p1.start()

    ##
    dump_strat_state()
     
    ##
    time.sleep(2)
    
    p2 = multiprocessing.Process(target=dump_data)
    p2.start()
      
    
    p3 = multiprocessing.Process(target=check_state)
    p3.start()
      
    ##
    time.sleep(2)
    dump_data()



