
import pandas as pd
from tenacity import retry, stop_after_attempt, wait_fixed
import traceback
import datetime as dt
import requests
from requests.auth import HTTPBasicAuth
import hjson
import signal
import threading
from functools import wraps, lru_cache

from config import configObject
from shared_codes.utils.config_utils import connect_postgre, get_s3_config

def safe_run(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        except Exception as e:
            tb = traceback.format_exc()
            msg_ = f"Error in {func.__name__}:\n{tb}" + f"\n {str(e)}"

            logger_file_name = func.__name__
            configObject.masterlog.get_logger(logger_file_name, 'error')(msg_)

    return wrapper

class FunctionTimeout(TimeoutError):
    pass

def timeout(seconds=30, *, on_timeout="raise"):
    """
    Enforce a wall-clock timeout on a function call.

    Args:
        seconds (int): max seconds to run.
        on_timeout:
            - "raise" -> raise FunctionTimeout
            - "none"  -> return None
            - callable -> called as on_timeout(exc, *args, **kwargs) to produce a return value

    Notes:
        - Uses SIGALRM on Unix when called from the main thread.
        - Falls back to a thread-wait (cannot kill the underlying work) if signals aren't usable.
    """
    if on_timeout not in ("raise", "none") and not callable(on_timeout):
        raise ValueError("on_timeout must be 'raise', 'none', or a callable")

    def _handle_timeout(signum, frame):
        raise FunctionTimeout(f"Function exceeded {seconds}s")

    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            use_signal = (hasattr(signal, "SIGALRM")
                          and threading.current_thread() is threading.main_thread())

            if use_signal:
                # Save previous alarm/handler so we don't clobber existing code using alarms
                prev_handler = signal.getsignal(signal.SIGALRM)
                remaining = signal.alarm(0)  # cancel any existing alarm, get remaining secs
                try:
                    signal.signal(signal.SIGALRM, _handle_timeout)
                    signal.alarm(seconds)
                    try:
                        return func(*args, **kwargs)
                    finally:
                        signal.alarm(0)  # cancel our alarm
                except FunctionTimeout as exc:
                    if on_timeout == "raise":
                        raise
                    elif on_timeout == "none":
                        return None
                    else:  # custom handler
                        return on_timeout(exc, *args, **kwargs)
                finally:
                    # Restore previous handler and previous alarm if there was one
                    signal.signal(signal.SIGALRM, prev_handler)
                    if remaining:
                        signal.alarm(remaining)
            else:
                # Fallback: thread wait (cannot forcibly stop the function)
                from concurrent.futures import ThreadPoolExecutor, TimeoutError as _TO
                with ThreadPoolExecutor(max_workers=1) as ex:
                    fut = ex.submit(func, *args, **kwargs)
                    try:
                        return fut.result(timeout=seconds)
                    except _TO:
                        # We can't kill the running work in this fallback.
                        exc = FunctionTimeout(f"Function exceeded {seconds}s (fallback)")
                        if on_timeout == "raise":
                            raise exc
                        elif on_timeout == "none":
                            return None
                        else:
                            return on_timeout(exc, *args, **kwargs)
        return wrapper
    return decorator


@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
def get_live_stats(request_type):
    
    ##
    get_url = lambda x: f"http://66.42.37.23:5558/{x}" 
    
    
    ##
    headers = {
        "Content-Type": "application/json"
    }
    data = {
        "trader": "suman1",
        "security": "*"
    }
    
    try:        
        url = get_url(request_type)
        response = requests.post(url, json=data, headers=headers)

        if response.status_code == 200 and request_type == "unrealized":
            return sum([float(x['calculated']) for x in response.json()])
        
        elif response.status_code == 200 and request_type == "get_trader_nav":
            return float(response.json()['nav_val'])
    
    except Exception as e:
        tb = traceback.format_exc()
        msg_ = f"Error in get_live_stats: {e} \n {tb}"
        configObject.masterlog.get_logger("main", "error")(msg_)
        raise Exception(f"Error in get_live_stats: {e} \n {tb}")


def get_sym_leverage(cr_symbol):
    
    # cr_binance_mapping
    url = 'http://66.42.37.23:5558/binance_pos_data'

    # Authentication details
    auth_details = HTTPBasicAuth('suman_binance', 'K33p1tS1mp!e')

    # Headers
    headers = {
        'Content-Type': 'application/json'
    }

    # Data payload
    data = {
        'trader': 'suman1'
    }

    # Making the POST request
    response = requests.post(url, auth=auth_details, json=data, headers=headers)

    ##
    res_ls = response.json()
    
    for ls_ in res_ls:
        if ls_['symbol'] == configObject.cr_binance_mapping[cr_symbol]:
            return float(ls_['leverage'])
        
    

@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
def get_capital(cr_symbol):
    
    try:        
        if configObject.run_mode == 'UAT' and configObject.run_destination == 'magha_som_execution':
            return 2500000
        
        elif configObject.run_mode == 'PROD' and configObject.run_destination == 'magha_som_execution':
            nav = get_live_stats("get_trader_nav")
            return nav*get_sym_leverage(cr_symbol)
            
        else:
            raise Exception("Strategy not found")
    
    except Exception as e:
        tb = traceback.format_exc()
        msg_ = f"Error in get_capital: {e} \n {tb}"
        configObject.masterlog.get_logger("main", "error")(msg_)
        raise Exception(f"Error in get_capital: {e} \n {tb}")
        
    
        
@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
def get_weight(trading_model):
    
    try:        
        conn, cursor = connect_postgre(db_user='execution_engine')
        ts = dt.datetime.utcnow().replace(second=0, microsecond=0)
        
        query_ = f"""
            WITH RankedData AS (
                SELECT *, ROW_NUMBER() OVER(PARTITION BY trading_model ORDER BY timestamp DESC) as rn
                FROM model_weight
                WHERE timestamp < '{ts}' and trading_model = {trading_model}
                )
                SELECT * FROM RankedData WHERE rn <= 1;
            """

        cursor.execute(query_)
        data = cursor.fetchall()
        data = data[0]
        weight = data['weight_mantissa'] * (10 ** data['weight_exponent'])
        weight = round(weight, abs(data['weight_exponent']))
        
        conn.close()
        cursor.close()
        return weight

    except Exception as e:
        tb = traceback.format_exc()
        msg_ = f"Error in get_weight: {e} \n {tb}"
        configObject.masterlog.get_logger("main", "error")(msg_)
        raise Exception(f"Error in get_weight: {e} \n {tb}")
    


@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
def get_exec_param_row(client_id, id_):
    try:
        conn, cursor = connect_postgre(db_user='execution_engine')

        query_ = f"""
        SELECT * FROM execution_params WHERE id = {id_} and client_id = {client_id};
        """        
        cursor.execute(query_)
        data = cursor.fetchall()
        conn.close()
        cursor.close()
        
        param_dict = {}
        for dict_ in data:
            value = convert_data(dict_['parameter_value'])
            
            ##
            param_dict[dict_['parameter_name']] = value
            
        
        return param_dict

    except Exception as e:
        tb = traceback.format_exc()
        msg_ = f"Error in get_exec_param_row: {e} \n {tb}"
        configObject.masterlog.get_logger("main", "critical")(msg_)
        raise Exception(f"Error in get_exec_param_row: {e} \n {tb}")


@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
@safe_run
def get_all_model_status(cursor):
    query_ = f"""
            SELECT s.*
            FROM strategy_state s
            WHERE s.timestamp = (
                SELECT MAX(timestamp)
                FROM strategy_state ss
                WHERE ss.trading_model = s.trading_model
            );
    
    """

    cursor.execute(query_)
    df_state = pd.DataFrame(cursor.fetchall())

    start_model_ls = df_state[df_state['current_state'] == 'start']['trading_model'].tolist()
    stop_model_ls = df_state[df_state['current_state'] == 'stop']['trading_model'].tolist()
    terminate_model_ls = df_state[df_state['current_state'] == 'terminate']['trading_model'].tolist()
    
    return start_model_ls, stop_model_ls, terminate_model_ls, df_state


@lru_cache(maxsize=1)
@safe_run
def get_col_names(table_name):
    conn, cursor = connect_postgre(db_user='execution_engine')
    
    cursor.execute(f"SELECT column_name FROM information_schema.columns WHERE table_name = '{table_name}';")
    rows = cursor.fetchall()
    col_names = [x['column_name'] for x in rows]
    
    return col_names

@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
@safe_run
def all_signal_query(cursor, trading_model_ls):
    
    ## Col Names
    if len(trading_model_ls) == 1:
        trading_model_ls.append(-999)
    
    trading_model_tup = tuple(trading_model_ls)
    
    # query_ = f"""
    # SELECT t1.* FROM trading_db AS t1 WHERE t1.trading_model IN {trading_model_tup} AND signal_time > (current_timestamp AT TIME ZONE 'UTC') - INTERVAL '1 days' 
    # AND t1.signal_time = (SELECT MAX(t2.signal_time) FROM trading_db AS t2 WHERE t2.trading_model = t1.trading_model);
    # """
    
    query_ = f"""
    WITH RankedData AS (
        SELECT *, ROW_NUMBER() OVER(PARTITION BY trading_model ORDER BY signal_time DESC) as rn
        FROM trading_db
        WHERE trading_model IN {trading_model_tup} AND client_id='{configObject.client_id}' AND signal_time > (current_timestamp AT TIME ZONE 'UTC') - INTERVAL '1 days'
    )
    SELECT * FROM RankedData WHERE rn <= 2;
    """

    ##
    cursor.execute(query_)
    df = pd.DataFrame(cursor.fetchall())

    ##
    try:
        last_column = df.columns[-1]
        df = df.drop(last_column, axis=1)
    
    except Exception as e:
        tb = traceback.format_exc()
        configObject.masterlog.get_logger("main", "error")(f"Error in all_signal_query: {e} \n {tb}")
        return pd.DataFrame()
        
    
    ##
    colnames = get_col_names('trading_db')
    
    ##
    df.columns = colnames
    df['signal_time'] = df['signal_time'].dt.tz_localize(None)
    df['signal_floor_time'] = df['signal_floor_time'].dt.tz_localize(None)
    df = df.sort_values(by=['signal_time'], ascending=True)
    
    df_count = df.groupby("trading_model").count()["signal_time"]
    df_count = df_count[df_count > 1]
    
    df_final = pd.DataFrame()
    df_last = pd.DataFrame()
    for indx in df_count.index:
        
        df_ = df[df['trading_model'] == indx]
        
        ##
        df_last = df_last.append(df_.iloc[[-1]])
        
        ## 'signal' maybe None when we are trading quantities
        if df_.iloc[-1]['execution_type'] == 1:
            df_['signal_diff'] = df_['signal'].diff().fillna(0).astype(int)
        
        df_ = df_.iloc[[-1]]
        
        df_final = df_final.append(df_)
    
    ##
    return df_final, df_last

##
@retry(stop=stop_after_attempt(configObject.tenacity_retry_config["max_retry"]), wait=wait_fixed(configObject.tenacity_retry_config["retry_interval"]))
def get_contract_info(symbol):
    
    """
    Get contract info from the `symbol_info` table
    
    Returns:
    --------
    dict
        lot_size, tick_size, min_qty_inc, min_order_size
    """
    
    try:            
        conn, cursor = connect_postgre(db_user='execution_engine')
        
        query_ = f""" SELECT * FROM symbol_info WHERE symbol = '{symbol}'; """
        cursor.execute(query_)
        data = cursor.fetchall()
        
        #
        conn.close()
        
        return data[0]
    
    except Exception as e:
        tb = traceback.format_exc()
        msg_ = f"Error in get_contract_info: {e} \n {tb}"
        configObject.masterlog.get_logger("main", "error")(msg_)
        raise Exception(f"Error in get_contract_info: {e} \n {tb}")


def get_init_exec_params(client_name, asset_class):
    """
    Used when we are taking trades that are in position as soon as we start the system. 
    """
    try:
        get_s3_config.cache_clear()
        data, _ = get_s3_config(f"{client_name}_{asset_class}_execution_params")
        params = hjson.loads(data.decode('utf-8'))
        init_order_params = params['init_order_params']

        ####
        order_param_mapping = init_order_params["trading_pair_param_mapping"]
        exec_keys = init_order_params["key"]

        return order_param_mapping, exec_keys
    
    except Exception as e:
        tb = traceback.format_exc()
        msg_ = f"Error in get_init_exec_params: {e} \n {tb}"
        configObject.masterlog.get_logger("main", "error")(msg_)
        raise Exception(f"Error in get_init_exec_params: {e} \n {tb}")


@timeout(2, on_timeout="raise")
@safe_run
def dump_dust_orders(id, symbol, side, sent_qty, executed_qty, price, source):
    try:
        conn, cursor = connect_postgre(db_user='execution_engine')
        timestamp = dt.datetime.utcnow()
        
        # Construct the upsert query
        query = """
            INSERT INTO dust_orders (id, symbol, side, sent_quantity, executed_quantity, price, source, timestamp)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (id, symbol, timestamp) 
            DO UPDATE SET 
                side = EXCLUDED.side,
                sent_quantity = EXCLUDED.sent_quantity,
                executed_quantity = EXCLUDED.executed_quantity,
                price = EXCLUDED.price,
                source = EXCLUDED.source
        """
        
        cursor.execute(query, (str(id), symbol, side, sent_qty, executed_qty, price, source, timestamp))
        conn.commit()
        conn.close()
        cursor.close()
    
    except Exception as e:
        tb_ = traceback.format_exc()
        msg_ = f"Error in dump_dust_orders: {e} \n {tb_}"
        configObject.masterlog.get_logger("dump_dust_orders", "error")(msg_)

@timeout(2, on_timeout="raise")
@safe_run
def query_gmv(datetime: dt.datetime):
    try:
        conn, cursor = connect_postgre(db_user='execution_engine')
        query_ = f""" SELECT * FROM account_gmv WHERE timestamp <= '{datetime}' ORDER BY timestamp DESC LIMIT 1; """
        cursor.execute(query_)
        data = cursor.fetchall()
        conn.close()
        cursor.close()

        msg_ = f"GMV data: {data}"
        configObject.masterlog.get_logger("get_gmv", "info")(msg_)
        
        return data[0]['total_gmv']

    except Exception as e:
        tb = traceback.format_exc()
        msg_ = f"Error in get_gmv: {e} \n {tb}"
        configObject.masterlog.get_logger("get_gmv", "error")(msg_)
        raise Exception(f"Error in get_gmv: {e} \n {tb}")

