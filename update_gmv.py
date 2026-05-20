
import os
import traceback
import datetime as dt
from typing import Tuple

import okx.Account as Account

from config import configObject
from shared_codes.utils.config_utils import connect_postgre


def get_usdt_balance() -> float:
    """Fetch total available USDT balance from OKX."""
    flag = "0"
    okx_api_key = os.getenv("treadfi_okx_api")
    okx_secret_key = os.getenv("treadfi_okx_secret")
    okx_pass_phrase = os.getenv("treadfi_okx_phrase")

    okx_account = Account.AccountAPI(api_key=okx_api_key, api_secret_key=okx_secret_key, passphrase=okx_pass_phrase, use_server_time=True, flag=flag)
    account_balance = okx_account.get_account_balance()

    usdt_balance = 0
    for account in account_balance["data"]:
        for detail in account["details"]:
            if "ccy" in detail:
                coin_ = detail["ccy"]
                if coin_ != "USDT":
                    continue

                usdt_balance += round(float(detail["availBal"]), 1)
    
    ##
    return usdt_balance


def load_base_values(cur) -> Tuple[float, float]:
    """Load earliest baseline values from account_gmv (before 2020-01-01)."""
    try:
        cur.execute(
            "SELECT base_gmv, total_gmv FROM account_gmv WHERE timestamp < %s ORDER BY timestamp ASC LIMIT 1",
            ("2020-01-01",),
        )
        row = cur.fetchone()
        if not row:
            raise ValueError("No base GMV record found (timestamp < 2020-01-01).")

        base_gmv = row["base_gmv"]
        baseline_total_gmv = row["total_gmv"]
        return base_gmv, baseline_total_gmv
    except Exception as e:
        tb = traceback.format_exc()
        msg_ = f"Error loading base values from account_gmv: {e} \n {tb}"
        configObject.masterlog.get_logger("account_gmv_init", "error")(msg_)
        raise


def append_gmv_row(cur, base_gmv: float, usdt_balance: float, total_gmv: float) -> None:
    """Insert computed GMV row into account_gmv."""
    try:
        cur.execute(
            "INSERT INTO account_gmv (timestamp, base_gmv, usdt_balance, total_gmv) VALUES (%s, %s, %s, %s)",
            (dt.datetime.now(), base_gmv, usdt_balance, total_gmv),
        )
    except Exception as e:
        tb = traceback.format_exc()
        msg_ = f"Error inserting into account_gmv: {e} \n {tb}"
        configObject.masterlog.get_logger("update_gmv", "error")(msg_)
        raise


def update_gmv(conn, cur) -> None:
    """Compute and store updated GMV."""
    configObject.masterlog.get_logger("update_gmv", "info")("Updating GMV")

    base_gmv, baseline_total_gmv = load_base_values(cur)

    usdt_balance = get_usdt_balance()
    total_gmv = baseline_total_gmv + (usdt_balance * configObject.leverage)

    if total_gmv < baseline_total_gmv:
        total_gmv = baseline_total_gmv
        usdt_balance = 0.0
        configObject.masterlog.get_logger("update_gmv", "warning")("Total GMV is less than base GMV. Setting total GMV to base GMV and usdt balance to 0.0")

    ##
    append_gmv_row(cur, base_gmv, usdt_balance, total_gmv)
    conn.commit()
    configObject.masterlog.get_logger("update_gmv", "info")(f"GMV updated successfully: {base_gmv}, {usdt_balance}, {total_gmv}")


def main() -> None:
    conn, cur = connect_postgre(db_user='execution_engine')
    try:
        update_gmv(conn, cur)
    except Exception as e:
        tb = traceback.format_exc()
        msg_ = f"Error in update_gmv: {e} \n {tb}"
        configObject.masterlog.get_logger("update_gmv", "error")(msg_)
        raise
    finally:
        try:
            cur.close()
        finally:
            conn.close()


if __name__ == "__main__":
    main()

