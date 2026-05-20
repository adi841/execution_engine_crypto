
import subprocess
import requests
import okx.Account as Account
import os
import threading
import time
import random

from clients.vaisakha_som.trading_app.base import Base
from config import configObject
from shared_codes.utils.config_utils import connect_postgre


SLEEP_TIME = 10
TREADFI_ACCOUNT_NAME = "OKX_Prod2"
"""
Before running the script, make sure to:
    1. .zshrc has:
        - treadfi_okx_phrase
        - treadfi_okx_api
        - treadfi_okx_secret
        - TREADFI_API_KEY

    2. Adjust the `TREADFI_ACCOUNT_NAME` to the account you want to use
"""

def stop_all_processes():
    subprocess.run(["sudo", "supervisorctl", "stop", "all"], check=True)
    print("All processes stopped")

def kill_zmq_server():
    ## Find and kill ZMQ_SERVER.py python process
    subprocess.run(["sudo", "pkill", "-f", "ZMQ_SERVER.py"], check=True)
    print("ZMQ server killed")

def cancel_all_orders():
    base = Base()
    headers = base.get_headers()
    url = f"{configObject.base_rest_url}/api/cancel_all_orders/"

    print(f"Cancelling all orders: {url}")
    response = requests.post(url, headers=headers, timeout=10)

    print(response.json())
    print(response.status_code)

    if response.status_code in [200, 201, 202]:
        print("All orders cancelled")
    else:
        print("Failed to cancel all orders")
        print(response.text)

def get_current_open_positions_Okx():
    okx_pass_phrase = os.getenv("treadfi_okx_phrase")
    okx_api_key = os.getenv("treadfi_okx_api")
    okx_secret_key = os.getenv("treadfi_okx_secret")
    flag = "0"

    okx_account = Account.AccountAPI(api_key=okx_api_key, api_secret_key=okx_secret_key, passphrase=okx_pass_phrase, use_server_time=True, flag=flag)

    # Build instrument -> ctVal map for SWAP instruments
    try:
        import okx.PublicData as PublicData
        public_data = PublicData.PublicAPI(flag=flag)
        instruments_resp = public_data.get_instruments(instType="SWAP")
        instid_to_ctval = {inst["instId"]: inst.get("ctVal") for inst in instruments_resp.get("data", [])}
    except Exception:
        instid_to_ctval = {}

    ## Get current open positions
    positions = okx_account.get_positions(instType="SWAP")
    open_positions_dict = {}
    from decimal import Decimal, InvalidOperation, getcontext
    getcontext().prec = 28
    for position_dict in positions.get("data", []):
        instrument_name = position_dict.get("instId")
        pos_contracts = position_dict.get("pos")
        if instrument_name is None or pos_contracts in (None, ""):
            continue

        ct_val_str = instid_to_ctval.get(instrument_name)
        coin_pos_str = None
        if ct_val_str not in (None, ""):
            try:
                coin_pos = Decimal(pos_contracts) * Decimal(ct_val_str)
                coin_pos_str_raw = format(coin_pos, "f")
                coin_pos_str = coin_pos_str_raw.rstrip("0").rstrip(".") if "." in coin_pos_str_raw else coin_pos_str_raw
            except InvalidOperation:
                coin_pos_str = None

        open_positions_dict[instrument_name] = coin_pos_str if coin_pos_str is not None else pos_contracts

    ##
    print("Current open positions: ", open_positions_dict)
    return open_positions_dict


def get_symbol_info():
    conn, cursor = connect_postgre("execution_engine")
    query_ = "SELECT * FROM symbol_info;"
    cursor.execute(query_)
    symbol_info = cursor.fetchall()

    symbol_info_dict = {}
    for row in symbol_info:
        symbol_info_dict[row["exchange_symbol"]] = row["additional_info"]["oems_symbol"]
    
    ##
    conn.close(); cursor.close()

    return symbol_info_dict

##
def get_child_orders(open_positions_dict):
    symbol_info_dict = get_symbol_info()
    child_orders = []
    for symbol, pos in open_positions_dict.items():
        child_order = {
            "pair": symbol_info_dict[symbol],
            "side": "sell" if float(pos) > 0 else "buy",
            "base_asset_qty": abs(float(pos)),
        }
        child_orders.append(child_order)
    
    return child_orders


def send_order_treadfi(open_positions_dict):
    ##
    order_suffix = str(time.time_ns())[-5:]
    order_id = f"exit_all_{order_suffix}"
    child_orders = get_child_orders(open_positions_dict)
    payload_order = {
            "duration": 180,
            "engine_passiveness": 0.0,
            "schedule_discretion": 0.02,
            "strategy": "TWAP",
            "accounts": [TREADFI_ACCOUNT_NAME],
            "custom_order_id": order_id,
            "exposure_tolerance": 0.04,
            "alpha_tilt": 0,
            "child_orders": child_orders,
            "strategy_params": {
                "active_limit": True
            }
        }

    
    ##
    base = Base()
    headers = base.get_headers()
    batch_payload = {"multi_orders": [payload_order]}

    response = requests.post(f"{configObject.base_rest_url}/api/batch_multi_order/", json=batch_payload, headers=headers, timeout=120)
    if response.status_code in [200, 201, 202]:
        json_response = response.json()
        errors = json_response.get("errors", [])
        accepted = json_response.get("accepted", [])

        msg_ = f"Raw Response: {json_response} \n Accepted mleg orders: {accepted}"
        print(msg_)

        msg_ = f"Failed to send some mleg orders: {len(errors)}"
        print(msg_)
    
    else:
        msg_ = f"Error sending all mleg orders: {response.status_code}."
        print(msg_)

def main():
    ## stop all processes
    print("Stopping all processes")
    t1 = threading.Thread(target=stop_all_processes)
    t1.start()

    ## kill zmq server
    print("Killing ZMQ server")
    t2 = threading.Thread(target=kill_zmq_server)
    t2.start()
    
    ## cancel all orders
    print("Cancelling all orders")
    t3 = threading.Thread(target=cancel_all_orders)
    t3.start()

    # Get current open positions
    print(f"Sleeping for {SLEEP_TIME} seconds")
    import time; time.sleep(SLEEP_TIME)
    print("Getting current open positions")
    open_positions_dict = get_current_open_positions_Okx()
    print("Current open positions: ", open_positions_dict)

    ##
    send_order_treadfi(open_positions_dict)



if __name__ == "__main__":
    # cancel_all_orders()
    # get_current_open_positions_Okx()

    random_num = random.randint(1000, 9900)
    inp_ = int(input(f"Enter {random_num} to continue: "))
    if inp_ != random_num:
        print("Incorrect number")
        exit()
    else:
        print("Correct number")

    main()

