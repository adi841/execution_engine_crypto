
import sys
import hjson
import json
import os
import datetime as dt
import threading
from pathlib import Path

import sys; sys.path.insert(0, '../')

from shared_codes.utils.config_utils import get_s3_config, modelLogger, dump_error_log, get_db_params, get_clientID_info

ASYNCPG_IMPORT = True
try:
    import asyncpg
except ImportError:
    print("asyncpg is not installed. Please install it using 'pip install asyncpg'")
    ASYNCPG_IMPORT = False

class DBManager:
    """
    A class for managing connections to a database and performing basic SQL operations.

    This class uses an asyncpg connection pool for efficient management of database connections.

    Parameters
    ----------
    kwargs : dict
        The arguments to use when creating the connection pool.
    """    
    
    def __init__(self, min_conn, max_conn, max_queries, max_inactive_connection_lifetime, **kwargs):
        """
        Initialize the DBManager object.

        Parameters
        ----------
        kwargs : dict
            The arguments to use when creating the connection pool.
        """        
        self.db_pool = None
        self.min_conn = min_conn
        self.max_conn = max_conn
        self.max_queries = max_queries
        self.max_inactive_connection_lifetime = max_inactive_connection_lifetime
        
        self.kwargs = kwargs

    async def connect(self):
        """
        Create a connection pool.

        This method is called automatically when a connection is needed, so you don't need to call it manually.
        """
        self.db_pool = await asyncpg.create_pool(min_size=self.min_conn, max_size=self.max_conn, statement_cache_size=0, max_queries=self.max_queries, max_inactive_connection_lifetime=self.max_inactive_connection_lifetime, **self.kwargs)
    
    async def get_conn(self):
        """
        Acquire a connection from the pool.

        Returns
        -------
        asyncpg.Connection
            A connection to the database.
        """        
        if self.db_pool is None:
            await self.connect()
        return await self.db_pool.acquire()

    async def put_conn(self, conn):
        """
        Release a connection back to the pool.

        Parameters
        ----------
        conn : asyncpg.Connection
            The connection to release.
        """
        if self.db_pool is not None:
            await self.db_pool.release(conn)

    async def insert_dict(self, table, data_dict):
        """
        Insert a row into a table in the database.

        Parameters
        ----------
        table : str
            The name of the table to insert the row into.
        data_dict : dict
            A dictionary where the keys are column names and the values are the corresponding values for the new row.
        """
        if self.db_pool is None:
            await self.connect()
        
        # create insert query string
        columns = data_dict.keys()
        values = data_dict.values()
        query = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join(['$' + str(i) for i in range(1, len(values)+1)])})"

        conn = await self.get_conn()
        try:
            await conn.execute(query, *values)
        
        except Exception as e:
            import traceback
            print(traceback.format_exc())
            t1 = threading.Thread(target=dump_error_log, args=("insert_dict", "error", e))
            t1.start()
            raise e
        
        finally:
            await self.put_conn(conn)


    async def upsert_dict(self, table, data_dict, conflict_target, update_columns):
        """
        Insert a row into a table in the database, or update it if it already exists.

        Parameters
        ----------
        table : str
            The name of the table to insert the row into or update.
        data_dict : dict
            A dictionary where the keys are column names and the values are the corresponding values for the new row.
        conflict_target : list of str
            The column(s) that uniquely identify a row in the table.
        update_columns : list of str
            The column(s) to update if a row with the same conflict_target already exists in the table.
        """
        if self.db_pool is None:
            await self.connect()

        # create insert query string
        columns = data_dict.keys()
        values = data_dict.values()
        insert_query = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join(['$' + str(i) for i in range(1, len(values)+1)])})"

        conflict_query = f" ON CONFLICT ({', '.join(conflict_target)}) DO UPDATE SET "
        update_query = ', '.join([f"{col} = EXCLUDED.{col}" for col in update_columns])

        final_query = insert_query + conflict_query + update_query

        conn = await self.get_conn()
        try:
            await conn.execute(final_query, *values)
        finally:
            await self.put_conn(conn)


class ConfigObjectClass(object):
    """
    A class for managing configuration settings.

    This class reads a configuration file in Hjson format and exposes the settings as attributes.
    
    Attributes
    ----------
    config : dict
        The complete configuration data from the Hjson file.
    logfile_path : str
        The path to the log file.
    masterlog : modelLogger
        The logger object for this configuration.
    capital_per_trade : float
        The capital per trade.
    use_rest_api : bool
        Whether to use the REST API.
    binance_json_file : str
        The path to the Binance JSON file.
    fix_config : dict
        The FIX configuration data.
    order_config : dict
        The order configuration data.
    tsdb_config : dict
        The TimescaleDB configuration data.
    db_manager : DBManager
        The DBManager object for this configuration.
    redisdb_config : dict
        The RedisDB configuration data.
    zmq_config : dict
        The ZeroMQ configuration data.

    Raises
    ------
    AssertionError
        If the order type is not "twap_order" or "scheduled_post_order".
    """
    def __init__(self):
        
        ##
        self.client_id = os.environ['CLIENT_ID']
        self.client_id_info = get_clientID_info(self.client_id)

        self.run_destination = self.client_id_info['name'] + "_" + self.client_id_info['asset_class'] + "_execution"
        hjson_data, mode = get_s3_config("main_config", self.run_destination)
        self.parent_config = hjson.loads(hjson_data)
        self.execution_config = self.parent_config['execution_config']
    
        self.capital_per_trade = self.execution_config["capital_per_trade"]
        self.qty_eps = self.execution_config["qty_eps"]
        self.client_id = self.execution_config["client_id"] # use to query trades from db. For example, 'megha_som', 'phalguna_mangal'
        self.num_workers = self.execution_config["num_workers"]
        self.max_data_missing = self.execution_config["max_data_missing"]
        self.ratio_round_decimal = self.execution_config["ratio_round_decimal"] # round off ratio to this number of decimal places
        self.error_state_timeout = self.execution_config["error_state_timeout"] # timeout for error state. Submodel trade will be cancelled if it is in error state for this long

        ##
        assert self.client_id == self.execution_config["client_id"], "Client id mismatch: %s" %(self.client_id)

        if self.run_destination in ['magha_som_execution']:
            assert self.client_id == 1, "Wrong client id: %s" %(self.client_id)

            # self.gmv = self.execution_config["gmv"]
            self.use_compounding = self.execution_config["use_compounding"]
            self.leverage = self.execution_config["leverage"]
            self.netting = self.execution_config["netting"]

            self.base_rest_url = self.execution_config["base_rest_url"]
            self.base_ws_url = self.execution_config["base_ws_url"]
            self.reconciliation_config = self.execution_config["reconciliation_config"]
            self.reconcile_interval = self.reconciliation_config["reconciliation_interval"]
            self.reconcile_lookback = self.reconciliation_config["reconciliation_lookback"]

            ##
            self.num_binance_websockets = self.execution_config["num_binance_websockets"]
        
        elif self.run_destination in ['phalguna_mangal_execution']:
            ##
            self.atr_lookback = self.execution_config["atr_lookback"] # lookback period for ATR for exeuction
            self.fix_config = self.execution_config["fix_config"]

            ##
            self.staged_pair_trades_path = Path(self.execution_config['staged_pair_trades_path']) # E.g: ./staged_trades/open_pair_orders.pkl
            self.staged_pair_trades_path.parent.mkdir(parents=True, exist_ok=True)
            self.open_pair_trades_path = Path(self.execution_config['open_pair_trades_path']) # E.g: ./open_pair_trades/open_pair_trades.pkl

            ##
            self.fix_xml = self.fix_config["fix_xml"]
            self.fix_cfg_or = self.fix_config["fix_cfg_or"]
            self.fix_cfg_dc = self.fix_config["fix_cfg_dc"]
            self.fix_cfg_recovery = self.fix_config["fix_cfg_recovery"]
            self.on_behalf_id = self.fix_config["on_behalf_id"]
            self.reset_seq_num = self.fix_config["reset_seq_num"]
            self.fix_conn_timeout = self.fix_config["conn_timeout"]

            ## execution parameters config
            self.execution_parameters = self.execution_config["execution_parameters"]

            assert self.client_id == 2, "Wrong client id: %s" %(self.client_id)
        
        elif self.run_destination in ['chaitra_som_execution']:
            assert self.client_id == 3, "Wrong client id: %s" %(self.client_id)

            self.base_rest_url = self.execution_config["base_rest_url"]
            self.base_ws_url = self.execution_config["base_ws_url"]
            self.reconciliation_config = self.execution_config["reconciliation_config"]
            self.reconcile_interval = self.reconciliation_config["reconciliation_interval"]
            self.reconcile_lookback = self.reconciliation_config["reconciliation_lookback"]

        elif self.run_destination in ['vaisakha_som_execution']:
            assert self.client_id == 4, "Wrong client id: %s" %(self.client_id)

            # self.gmv = self.execution_config["gmv"]
            self.use_compounding = self.execution_config["use_compounding"]
            self.leverage = self.execution_config["leverage"]
            self.netting = self.execution_config["netting"]

            self.base_rest_url = self.execution_config["base_rest_url"]
            self.base_ws_url = self.execution_config["base_ws_url"]
            self.reconciliation_config = self.execution_config["reconciliation_config"]
            self.reconcile_interval = self.reconciliation_config["reconciliation_interval"]
            self.reconcile_lookback = self.reconciliation_config["reconciliation_lookback"]

        else:
            raise ValueError("Wrong run destination: %s" %(self.run_destination))

        # Teancity config
        self.tenacity_retry_config = self.execution_config["tenacity_retry_config"]
        
        ## Request timeout and retry
        self.request_timeout_config = self.execution_config["request_timeout_config"]
        self.max_retry_config = self.execution_config["request_retry_config"]
        
        self.masterlog = modelLogger(run_destination=self.run_destination)

        self.sleep_config = self.execution_config["sleep_config"]
        self.sleep_fast = self.sleep_config["sleep_fast"]
        self.sleep_medium = self.sleep_config["sleep_medium"]
        self.sleep_slow = self.sleep_config["sleep_slow"]
        self.sleep_wait = self.sleep_config["sleep_wait"]
        
        if ASYNCPG_IMPORT:
            db_params = get_db_params()
            self.db_manager = DBManager(min_conn=db_params.min_conn, max_conn=db_params.max_conn, user="execution_engine", password=db_params.password, host=db_params.host, port=db_params.port, database=db_params.database, 
                                        max_inactive_connection_lifetime=db_params.max_inactive_connection_lifetime, max_queries=db_params.max_queries)
        
        ## REDIS CLI
        self.redisdb_config = self.execution_config["db_config"]["redisdb_config"]
        self.redis_host = self.redisdb_config["host"]
        self.redis_port = self.redisdb_config["port"]
        self.redis_dbnum = self.redisdb_config["dbnum"]

        self.zmq_config = self.execution_config["zmq_config"]
        self.zmq_server = self.zmq_config["zmq_server"] # zmq server for sending signals. Dealer will connect to this server
        self.zmq_monitor_interval = self.zmq_config["monitor_interval"]
        self.exec_client_timeout = self.zmq_config["exec_client_timeout"]
        self.zmq_pubsub = self.zmq_config["zmq_pubsub"]

        # self.zmq_server_dict = self.zmq_config["zmq_server_dict"]
        
        ## IPC CONFIG
        hjson_data_ipc, _ = get_s3_config("global_settings", self.run_destination)
        self.global_setting_config = hjson.loads(hjson_data_ipc)
        self.socket_config = self.global_setting_config["socket_config"]
        # self.execution_ipc_config = self.global_setting_config['execution_ipc_config']
        # self.ipc_trades_forwarder = self.execution_ipc_config["trades_forwarder"]
        # self.ipc_data_pubsub = self.execution_ipc_config["data_pubsub"]
        # self.ipc_request_reply = self.execution_ipc_config["request_reply"]
        # self.ipc_push_pull = self.execution_ipc_config["push_pull"]
        # self.instruction_receiver = self.execution_ipc_config["instruction_receiver"]

        self.zmq_exec_server = self.global_setting_config["execution_server"]

        ## DATA SERVER MAX LOOKBACK
        self.data_server_lookback_bars = self.global_setting_config["data_server_config"]["lookback_bars"]
    
        ## Coroutine tasks timeout
        self.coroutine_timeout_config = self.global_setting_config["coroutine_timeout_config"]
        self.socket_recv_timeout = self.coroutine_timeout_config["socket_recv_timeout"]
        self.periodic_task_timeout = self.coroutine_timeout_config["periodic_task_timeout"]

        ## EXECUTION CONFIG
        if self.client_id_info['asset_class'] == 'som':
            self.asset_class = 'som'
        
        elif self.client_id_info['asset_class'] == 'mangal':
            self.asset_class = 'mangal'
            self.pairs_weight_intervals = self.parent_config['pairs_weight_intervals']

        else:
            raise ValueError("Wrong asset class: %s" %(self.client_id_info['asset_class']))
        
        ##
        self.data_config = self.parent_config['data_config']

        ## shm config
        self.shm_config = self.data_config["shm_config"]
        self.shm_inst_status_parameters = self.shm_config["instrument_status"]
        self.shm_l2_trade_parameters = self.shm_config["l2_trade"]
        self.shm_l2_trade_price_exponent = self.shm_l2_trade_parameters["price_exponent"]
        self.shm_inst_atr_parameters = self.shm_config["instrument_atr"]
        self.shm_inst_atr_price_exponent = self.shm_inst_atr_parameters["price_exponent"]
        self.shm_logging_parameters = self.shm_config["logging"]

        ##
        self.data_server = self.execution_config["zmq_data"]
        self.data_socket_timeout = self.execution_config["data_socket_timeout"]
        self.signal_socket_timeout = self.execution_config["signal_socket_timeout"]
        self.signal_ack_timeout = self.execution_config["signal_ack_timeout"]
        self.signal_resend_limit = self.execution_config["signal_resend_limit"]
        
        self.signal_broker_identity = self.client_id_info['execution_dealer_identity'].encode("utf-8")


        ##
        if mode in ['dev', 'uat']:
            self.run_mode = 'UAT'
        
        elif mode in ['prod', 'main']:
            self.run_mode = 'PROD'
        
        
##
configObject = ConfigObjectClass()
