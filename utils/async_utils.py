
import pandas as pd
import numpy as np
import math
import copy
from aiocache import cached, SimpleMemoryCache
from tenacity import retry, stop_after_attempt, wait_fixed
import datetime as dt
import traceback
import requests
import json

from config import configObject
from shared_codes.utils.dataclass_utils import ChildTradingModel, SymbolInfo, StrategyStatus, OHLCV
from shared_codes.utils.misc_utils import check_nan

@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
def get_nav_magha_som(type_):
    
    ##
    msg_ = f"Getting NAV for {type_}"
    configObject.masterlog.get_logger("get_nav_magha_som", "info")(msg_)
    
    url = configObject.nav_config[type_]['url']
    data = configObject.nav_config[type_]['data']

    headers_dict = {}
    for temp_dict in configObject.nav_config[type_]['headers']:
        headers_dict.update(temp_dict)

    try:        
        response = requests.post(url, json=data, headers=headers_dict)

        if response.status_code == 200:
            return float(response.json()['nav_val']) * configObject.nav_config[type_]['leverage']
    
    except Exception as e:
        tb = traceback.format_exc()
        msg_ = f"Error in get_live_stats: {e} \n {tb}"
        configObject.masterlog.get_logger("get_live_stats", "error")(msg_)
        raise Exception(f"Error in get_live_stats: {e} \n {tb}")



@cached(ttl=600, cache=SimpleMemoryCache)
async def get_nav(type_):
    try:
        
        assert type_ in configObject.nav_config.keys(), f"Invalid type_: {type_}"
        ##
        if configObject.run_destination == 'magha_som_execution':
            if configObject.run_mode in ['UAT', 'DEV']:
                return 2_000_000
            
            elif configObject.run_mode == 'PROD':
                return get_nav_magha_som(type_)        
        
        else:
            raise Exception("Invalid run destination")
    
    except Exception as e:
        tb_ = traceback.format_exc()
        msg_ = f"Error in get_nav: {e} \n {tb_}"
        configObject.masterlog.get_logger("get_nav", "error")(msg_)
        raise Exception(msg_)

        
    

@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
async def get_db_ohlcv(db_manager):
    
    # Get latest data
    query_ = """
            SELECT DISTINCT ON (symbol)
                start_time, end_time, symbol, open, high, low, close, volume
            FROM
                ohlcv_data
            WHERE
                start_time > (current_timestamp AT TIME ZONE 'UTC') - INTERVAL '120 minutes'
            ORDER BY
                symbol, start_time DESC;

        """

    conn = await db_manager.get_conn()    
    rows = await conn.fetch(query_)
    
    await db_manager.put_conn(conn)

    try:
        data_dict = {}
        for dict_ in rows:
            data_dict[dict_.get('symbol')] = OHLCV(start_time=dict_.get('start_time'), end_time=dict_.get('end_time'), symbol=dict_.get('symbol'), open=dict_.get('open'), 
                                                   high=dict_.get('high'), low=dict_.get('low'), close=dict_.get('close'), volume=dict_.get('volume'))
        
        return data_dict
    
    except Exception as e:
        msg_ = f"Error in update_price_dict: {e}"
        configObject.masterlog.get_logger("update_price_dict", "error")(msg_)
        return {}


@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
async def get_last_price(symbol, dt_time, db_manager):

    query_ = f"""
    select price from tick_data where symbol = '{symbol}' and timestamp < '{dt_time}' order by timestamp desc limit 1;
    """
    
    conn = await db_manager.get_conn()
    rows = await conn.fetch(query_)
    
    await db_manager.put_conn(conn)
    return rows[0]['price']
    
    

@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
async def get_strategy_last_state(trading_model_num, db_manager):
    
    ##
    conn = await db_manager.get_conn()

    row_val = await conn.fetch(f"SELECT current_state,execution_state FROM strategy_state WHERE trading_model = {trading_model_num} ORDER BY timestamp DESC LIMIT 1;")

    await db_manager.put_conn(conn)
    return row_val[0]['current_state'], row_val[0]['execution_state']


@cached(ttl=10)
async def get_col_names(table_name, db_manager):
    
    conn = await db_manager.get_conn()
    
    rows = await conn.fetch(f"SELECT column_name FROM information_schema.columns WHERE table_name = '{table_name}'")
    col_names = [x['column_name'] for x in rows]
    
    await db_manager.put_conn(conn)
    return col_names


@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
async def signal_query(trading_model_num, db_manager):

    ## Col Names
    colnames = await get_col_names('trading_db', db_manager)

    trading_model_num_back = copy.deepcopy(trading_model_num)
    trading_model_num_back.append(-9999999)
    trading_model_tup = tuple(trading_model_num_back)
    
    # query_ = f"""
    # SELECT t1.* FROM trading_db AS t1 WHERE t1.trading_model IN {trading_model_tup} AND signal_time > (current_timestamp AT TIME ZONE 'UTC') - INTERVAL '1 days' 
    # AND t1.signal_time = (SELECT MAX(t2.signal_time) FROM trading_db AS t2 WHERE t2.trading_model = t1.trading_model);
    # """

    query_ = f"""
    WITH ranked_trades AS (
        SELECT *,
        ROW_NUMBER() OVER(PARTITION BY trading_model ORDER BY signal_time DESC) as rn
        FROM trading_db 
        WHERE trading_model IN {trading_model_tup} 
        AND signal_time > (current_timestamp AT TIME ZONE 'UTC') - INTERVAL '1 days'
    )
    SELECT * FROM ranked_trades WHERE rn <= 2;
    """

    conn = await db_manager.get_conn()
    rows = await conn.fetch(query_)
    
    await db_manager.put_conn(conn)

    df = pd.DataFrame(rows)

    ##
    last_column = df.columns[-1]
    df = df.drop(last_column, axis=1)

    ##
    df.columns = colnames
    df['signal_time'] = df['signal_time'].dt.tz_localize(None)
    df['signal_floor_time'] = df['signal_floor_time'].dt.tz_localize(None)
    df = df.sort_values(by=['signal_time'], ascending=True)
    
    ##
    df_count = df.groupby('trading_model').count()['router_server_id']
    df_count = df_count[df_count <= 1]
    
    ##
    df = df[~(df['trading_model'].isin(df_count.index))]
    
    if df_count.size:
        for index in df_count.index:
            msg_ = "Rows less than 1. {}".format(index)
            configObject.masterlog.get_logger(index, "critical")(msg_)
    
    return df

##
@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
async def write_strat_state(model_num, exec_state, last_state, db_manager):
    
    ##
    load_obj_bool = True
    if exec_state in ["tp_sl_executed", "completed", "cancelled", "error"]:
        load_obj_bool = False
    
    data_dict = {}
    
    data_dict['timestamp'] = dt.datetime.utcnow().replace(microsecond=0, second=0)
    data_dict['trading_model'] = int(model_num)
    data_dict['load_obj_db'] = load_obj_bool
    data_dict['execution_state'] = exec_state
    data_dict['current_state'] = last_state

    conflict_target = ['trading_model', 'timestamp']
    update_columns = ['execution_state', 'current_state', 'load_obj_db']
        
    await db_manager.upsert_dict("strategy_state", data_dict, conflict_target, update_columns)

##
def convert_data(input_data):
    # Try to convert to int
    try:
        return int(input_data)
    except ValueError:
        pass

    # Try to convert to float
    try:
        return float(input_data)
    except ValueError:
        pass

    # Try to convert to bool
    # In Python, only 'True' and 'False' (case sensitive) are converted to corresponding boolean values
    if input_data.lower() == 'true':
        return True
    elif input_data.lower() == 'false':
        return False

    # Default to string if no other conversions are successful
    return input_data


@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
async def get_childID_info(db_manager):
    """
    Gets the the following information:
        1. parentID: child_trading_model
        2. child_trading_model: state (start/stop)
    """
    try:
        conn = await db_manager.get_conn()
        child_id_data = await conn.fetch(f"SELECT * FROM child_id_info where client_id = {configObject.client_id};")

        child_id_mapping = {}
        for row in child_id_data:
            parent_tm = row['parent_trading_model']
            child_tm = row['child_trading_model']
            client_id = row['client_id']
            state = StrategyStatus.START if row['current_state'] == 'start' else StrategyStatus.STOP
            
            child_id_mapping[child_tm] = ChildTradingModel(parent_trading_model=parent_tm, child_trading_model=child_tm, client_id=client_id, state=state)
        
        ##
        await db_manager.put_conn(conn)
        return child_id_mapping
    
    except Exception as e:
        tb_ = traceback.format_exc()
        msg_ = f"Error in get_childID_info: {e} \n {tb_}"
        configObject.masterlog.get_logger("get_childID_info", "error")(msg_)
        raise Exception(msg_)

@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
async def get_trade_params(db_manager, child_id_list):
    
    try:
        conn = await db_manager.get_conn()
        rows = await conn.fetch("SELECT * FROM child_id_params where child_trading_model in ({})".format(",".join([str(x) for x in child_id_list])))
        
        await db_manager.put_conn(conn)

        ##
        cols_ = [x for x in rows[0].keys()]
        df_ = pd.DataFrame(rows, columns=cols_)
        df_ = df_.set_index('parent_trading_model')
        tmp_dict = {}
        for tup in df_.itertuples():
            tmp_dict[tup.Index] = tup._asdict()
            tmp_dict[tup.Index].pop("Index", None)

        # assert df_.shape[0] == len(child_id_list), "Trade params not found for all child trading models."
        return df_, tmp_dict

    except Exception as e:
        tb_ = traceback.format_exc()
        msg_ = f"Error in get_trade_params: {e} \n {tb_}"
        configObject.masterlog.get_logger("get_trade_params", "error")(msg_)
        raise Exception(msg_)
    

@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
async def get_all_exec_params(db_manager):
    try:
        conn = await db_manager.get_conn()
        rows = await conn.fetch(f"SELECT * FROM execution_params where client_id = {configObject.client_id};")
        
        await db_manager.put_conn(conn)
        
        exec_params_dict = {} # {id: {param1: val1, param2: val2}}
        for row in rows:
            exec_params_dict.setdefault(row['id'], {})[row['parameter_name']] = convert_data(row['parameter_value'])
        
        ##
        return exec_params_dict
    
    except Exception as e:
        tb_ = traceback.format_exc()
        msg_ = f"Error in get_all_exec_params: {e} \n {tb_}"
        configObject.masterlog.get_logger("get_all_exec_params", "error")(msg_)
        raise Exception(msg_)
    
##
@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
async def get_symbol_info(db_manager):
    
    try:
        query_ = """SELECT * FROM symbol_info;"""
        
        conn = await db_manager.get_conn()
        rows = await conn.fetch(query_)
        
        await db_manager.put_conn(conn)

        symbol_info_dict = {}
        for row in rows:
            symbol_info_dict[row['symbol']] = SymbolInfo(id_ = row["id"], symbol=row['symbol'], lot_size=row['lot_size'], tick_size=row['tick_size'], min_order_size=row['min_order_size'], \
                                                        min_qty_inc=row['min_qty_inc'], underlying=row['underlying'], expiry_date=row['expiry_date'])
        
        ##
        return symbol_info_dict

    except Exception as e:
        tb_ = traceback.format_exc()
        msg_ = f"Error in get_symbol_info: {e} \n {tb_}"
        configObject.masterlog.get_logger("get_symbol_info", "error")(msg_)
        raise Exception(msg_)


@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
async def get_childID_weights(db_manager, child_id_list):
    try:
        query_ = """
                WITH RankedData AS (
                    SELECT *, ROW_NUMBER() OVER(PARTITION BY child_trading_model ORDER BY timestamp DESC) as rn
                    FROM model_weight
                    WHERE timestamp < CURRENT_TIMESTAMP AT TIME ZONE 'UTC'  
                        AND child_trading_model in ({})
                    )
                    SELECT * FROM RankedData WHERE rn <= 1;
                """.format(",".join([str(x) for x in child_id_list]))
        
        
        conn = await db_manager.get_conn()
        data = await conn.fetch(query_)
        
        await db_manager.put_conn(conn)
        
        child_id_weights = {}
        for row in data:
            if not check_nan(row['weight_mantissa']): 
                weight = row['weight_mantissa'] * (10 ** row['weight_exponent'])
                weight = round(weight, abs(row['weight_exponent']))

                child_id_weights[row['child_trading_model']] = weight
            
            else:
                # assert row['quantity'] is not None, "Quantity is None"
                nan_c = check_nan(row['quantity'])
                if isinstance(row['quantity'], int) or isinstance(row['quantity'], float):
                        child_id_weights[row['child_trading_model']] = row['quantity']

                else:
                    assert not nan_c, "Quantity is None"

        ##
        return child_id_weights

    except Exception as e:
        tb_ = traceback.format_exc()
        msg_ = f"Error in get_childID_weights: {e} \n {tb_}"
        configObject.masterlog.get_logger("get_childID_weights", "error")(msg_)
        raise Exception(msg_)


async def async_dump_dust_orders(id, symbol, side, sent_qty, executed_qty, price, source):
    try:
        data_dict = {"id": str(id), "symbol": symbol, "side": side, "sent_quantity": sent_qty, "executed_quantity": executed_qty, "price": price, "source": source}
        data_dict['timestamp'] = dt.datetime.utcnow()
        
        conflict_target = ["id", "symbol", "timestamp"]
        update_columns = ['side', 'sent_quantity', 'executed_quantity', 'price', 'source']
        await configObject.db_manager.upsert_dict("dust_orders", data_dict, conflict_target, update_columns)
    except Exception as e:
        tb_ = traceback.format_exc()
        msg_ = f"Error in async_dump_dust_orders: {e} \n {tb_}"
        configObject.masterlog.get_logger("async_dump_dust_orders", "error")(msg_)
        raise Exception(msg_)



@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
async def get_submodel_parameters(db_manager):
    try:
        query_ = """
                SELECT * FROM submodel_parameters;
                """
                        
        conn = await db_manager.get_conn()
        data = await conn.fetch(query_)
        
        await db_manager.put_conn(conn)
        
        submodel_parameters = {}
        for row in data:
            submodel_parameters[row['parent_trading_model']] = json.loads(row['model_parameters'])

        ##
        return submodel_parameters

    except Exception as e:
        tb_ = traceback.format_exc()
        msg_ = f"Error in get_submodel_parameters: {e} \n {tb_}"
        configObject.masterlog.get_logger("get_submodel_parameters", "error")(msg_)
        raise Exception(msg_)
