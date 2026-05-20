
import datetime as dt
from config import configObject
import os
import zmq
import time
import pickle
import fcntl
import redis

from config.config_read import configObject
from shared_codes.checks.check_utils import compare_conda_envs, db_writer_check, check_addr_use
from shared_codes.checks.match_checks import zmq_server_checks, binance_ws_checks, worker_socket_checks, main_socket_checks, dbn_live_shm_checks, shm_main_checks
from shared_codes.utils.zmq_utils import get_dealer_socket
from utils.zmq_server_schema import ZmqServerReqMsgType, HeartBeatRequestMsg, HeartBeatResponseMsg
from shared_codes.utils.config_utils import get_clientID_info, check_sync_with_origin
from shared_codes.utils.misc_utils import get_max_open_files_limit

def zmq_exec_server_status():
    ##
    ctx = zmq.Context()
    identity = f"test_{dt.datetime.now().strftime('%Y%m%d%H%M%S')}"
    client, ctx = get_dealer_socket(identity, ctx, configObject.zmq_server)
    
    ###
    ping_msg = HeartBeatRequestMsg(source="base_check", req_type=ZmqServerReqMsgType.HEARTBEAT, sent_time=dt.datetime.now())
    serialized = pickle.dumps(ping_msg)
    client.send_multipart([serialized])

    reply = client.recv_multipart()
    reply_msg : HeartBeatResponseMsg  = pickle.loads(reply[0])
    
    if (dt.datetime.now() - reply_msg.server_start_time) < dt.timedelta(seconds=30):
        raise ValueError("ZMQ Server just restarted. Wait for 30 seconds and try again.")

    client.close()
    
    ##
    ctx.term()
    return 1


def check_data_server():
    '''
    Check if the binance websocket is deployed and have atleast last 5 minutes of data.
    '''
    identity_name = "test_" + str(int(time.time_ns()))
    context = zmq.Context()
    socket, context = get_dealer_socket(identity_name, context, configObject.data_server)

    socket.send(b"PING")

    msg_ = socket.recv()

    socket.close()
    context.term()
    return 1


def check_signal_broker():
    '''
    Check if the binance websocket is deployed and have atleast last 5 minutes of data.
    '''
    
    identity_name = "test_" + str(int(time.time_ns()))
 
    context = zmq.Context()
    socket, context = get_dealer_socket(identity_name, context, configObject.signal_broker_server)

    socket.send(b"PING")

    msg_ = socket.recv()

    socket.close()
    context.term()
    return 1

def get_run_destination(type_):
    client_name, asset_class = get_clientID_info(configObject.client_id)['name'], get_clientID_info(configObject.client_id)['asset_class']
    if type_ == 'zmq_server':
        return f"{client_name}_{asset_class}_execution"

    elif type_ in ['binance_ws', 'dbn_live_shm', 'kaiko_live_data']:
        return f"{asset_class}_data"

    elif type_ in ['main_socket', 'worker_socket']:
        return f"{client_name}_{asset_class}_execution"
    
    elif type_ == 'shm_main':
        run_destination_server = f"{client_name}_{asset_class}_execution"
        run_destination_data = f"{client_name}_{asset_class}_data"
        run_destination_execution = f"{client_name}_{asset_class}_execution"
        return (run_destination_server, run_destination_data, run_destination_execution)

def is_script_running(filename):
    path_ = os.path.join("/tmp", f"{filename}.lock")
    fp = open(path_, 'w')
    try:
        # Try to acquire an exclusive lock without blocking
        fcntl.flock(fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return True

    # Lock acquirable != not running: systemd tmpfiles periodically cleans /tmp, deleting the
    # lock inode out from under a long-running holder (observed 2026-07-21: shm_main alive
    # since June with fd -> "/tmp/shm_main.lock (deleted)", fresh probe file unlocked ->
    # false negative). Fall back to a /proc cmdline scan before declaring it dead.
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as f:
                cmd = f.read().decode(errors="replace").replace("\x00", " ")
            if f"{filename}.py" in cmd and "python" in cmd:
                return True
        except OSError:
            continue
    return False

def is_redis_running():
    redis_client = redis.Redis(host=configObject.redis_host, port=configObject.redis_port, db=configObject.redis_dbnum)
    try:
        redis_client.ping()
        ## Close the connection
        redis_client.close()
        return True
    except:
        return False


def BASE_CHECKS(type_, socket_config_key: int=None):
    
    assert type_ in ["zmq_server", "binance_ws", "main_socket", "worker_socket", "dbn_live_shm", "shm_main", "kaiko_live_data"], f"Invalid type_ provided: {type_}"
    
    print(f"Running checks for {type_}")
    
    all_check_dict = {}

    # Get the current timezone
    current_timezone = dt.datetime.now(dt.timezone.utc).astimezone().tzinfo
    
    # TZ Check
    all_check_dict['tz_check'] = str(current_timezone)
    
    # Git Check
    all_check_dict["git_check"] = check_sync_with_origin()    

    ##
    all_check_dict['db_writer_ping'] = db_writer_check("test_signal_exec")
    
    ## OS 
    env_var = get_run_destination(type_)
    all_check_dict['os_env_var_check'] = env_var
    
    ## COMPARE CONDA ENV
    if type_ == "zmq_server" and configObject.run_destination in ["phalguna_mangal_execution"]:
        repo_env = os.path.join(os.getcwd(), 'py_exec_no_gil.yml')
    else:
        repo_env = os.path.join(os.getcwd(), 'py_exec.yml')

    all_check_dict["conda_dependencies_check"] = compare_conda_envs(repo_env)
    
    ## Current conda env name
    all_check_dict['conda_env_name'] = os.environ['CONDA_DEFAULT_ENV']

    ##
    all_check_dict['logs_folder_check'] = os.path.exists("./logging_files/")
    
    ## Soft file limit check
    soft_fd_limit = get_max_open_files_limit()

    if type_ == "binance_ws":
        all_check_dict['binance_port_inuse'] = check_addr_use(configObject.data_server)
        all_check_dict['soft_fd_check'] = (soft_fd_limit >= 1000)
        binance_ws_checks(all_check_dict)
    
    elif type_ == "dbn_live_shm":
        all_check_dict["dbn_live_shm_status"] = is_script_running("dbn_live_shm")
        all_check_dict["dbn_shm_main_status"] = is_script_running("shm_main")
        all_check_dict['soft_fd_check'] = (soft_fd_limit >= 1000)
        dbn_live_shm_checks(all_check_dict)
    
    elif type_ == "shm_main":
        all_check_dict["shm_main_status"] = is_script_running("shm_main")
        all_check_dict['soft_fd_check'] = (soft_fd_limit >= 1000)
        shm_main_checks(all_check_dict)
    
    elif type_ == "zmq_server":
        all_check_dict['zmq_server_port_inuse'] = check_addr_use(configObject.zmq_server)
        all_check_dict['redis_running'] = is_redis_running()
        all_check_dict["dbn_shm_main_status"] = is_script_running("shm_main")
        all_check_dict['soft_fd_check'] = (soft_fd_limit >= 10)
        zmq_server_checks(all_check_dict)
        
    elif type_ == "worker_socket":
        zmq_server_ping = zmq_exec_server_status()
        all_check_dict['zmq_exec_server_ping'] = zmq_server_ping
        all_check_dict["dbn_shm_main_status"] = is_script_running("shm_main")
        all_check_dict['soft_fd_check'] = (soft_fd_limit >= 5000)
        worker_socket_checks(all_check_dict)
    
    elif type_ == "kaiko_live_data":
        all_check_dict["kaiko_port_inuse"] = check_addr_use(configObject.data_server)
        all_check_dict["dbn_shm_main_status"] = is_script_running("shm_main")
        kaiko_live_data_checks(all_check_dict)
    
    elif type_ == "main_socket":
        all_check_dict['ipc_trades_forwarder'] = check_addr_use(configObject.socket_config[socket_config_key]["trades_forwarder"])
        all_check_dict['ipc_data_pubsub'] = check_addr_use(configObject.socket_config[socket_config_key]["data_pubsub"])
        all_check_dict['ipc_request_reply'] = check_addr_use(configObject.socket_config[socket_config_key]["request_reply"])
        all_check_dict['ipc_push_pull'] = check_addr_use(configObject.socket_config[socket_config_key]["push_pull"])
        all_check_dict['data_server_ping'] = check_data_server()
        all_check_dict['signal_broker_ping'] = 1 # check_signal_broker() # Since signal broker is not being used anymor[e
        all_check_dict["dbn_shm_main_status"] = is_script_running("shm_main")
        all_check_dict['soft_fd_check'] = (soft_fd_limit >= 5000)
        main_socket_checks(all_check_dict)
        
    
    else:
        raise ValueError("Invalid type_")
        
        
if __name__ == "__main__":
    BASE_CHECKS("worker_socket")

