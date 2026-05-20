
"""
This script will create a shared memory object that will be used across all the processes. 

The shm objects that will be created:
    1. DbnShmDataHandler
        a. LTP
        b. BidAsk
    2. DbnInstStatusHandler

###
sudo dnf update
sudo dnf reinstall openldap openldap-devel
pip install --no-cache-dir --force-reinstall psycopg2-binary==2.9.10
"""

import signal
import sys
import time
from os.path import dirname, abspath
import fcntl
import pathlib

import warnings
warnings.filterwarnings("ignore")

file_path = dirname(abspath(__file__))
file_name = pathlib.Path(abspath(__file__)).name.replace(".py", "")
while True:
    if file_path.endswith("execution_engine_crypto"):
        break

    parent = dirname(file_path)
    if parent == file_path:  # reached filesystem root; stop instead of looping forever
        break

    file_path = parent

sys.path.append(file_path)

from config import configObject
from base_checks import BASE_CHECKS
from data.binance_data.ws_utils import DbnShmDataHandler, DbnInstStatusHandler, InstAtrSnapshotHandler

BASE_CHECKS("shm_main")
class ShmCreator:
    def __init__(self, create: int, force_create: int, track: int):
        """
        Constructor
        
        Parameters
        ----------
        sub_ls: list
            List of symbols to subscribe to
        
        unsub_ls: list
            List of symbols to unsubscribe from
        
        dict_size: int
            Size of dictionary to store data for each symbol
        """
        ##
        self.keep_running = True
        self.dbn_ba_shm_writer = DbnShmDataHandler(name=configObject.shm_l2_trade_parameters["name"], num_instruments=configObject.shm_l2_trade_parameters["num_instruments"], 
                        num_levels=configObject.shm_l2_trade_parameters["num_levels"], create=create, force_create=force_create, 
                        config_object=configObject, logger_name="shm_ba_data_writer", track=track, price_exponent=configObject.shm_l2_trade_price_exponent)

        ##
        self.dbn_inst_status_shm_writer = DbnInstStatusHandler(name=configObject.shm_inst_status_parameters["name"], num_instruments=configObject.shm_inst_status_parameters["num_instruments"],
                                                                create=create, force_create=force_create, config_object=configObject, logger_name="shm_inst_status_writer", track=track)
        
        ##
        # self.inst_atr_shm_writer = InstAtrSnapshotHandler(name=configObject.shm_inst_atr_parameters["name"], num_instruments=configObject.shm_inst_atr_parameters["num_instruments"],
        #                                                 create=create, force_create=force_create, config_object=configObject, logger_name="shm_inst_atr_writer", track=track, price_exponent=configObject.shm_inst_atr_price_exponent)

        ##
        signal.signal(signal.SIGINT, self.handle_exit)
        signal.signal(signal.SIGTERM, self.handle_exit)


    def handle_exit(self, signum, frame):
        # Optionally remove it from the system if you want a graceful shutdown.
        print("\nManager: Received shutdown signal. Cleaning up...")

        configObject.masterlog.close_all_loggers()

        ## Unlink the shared memory objects
        self.dbn_ba_shm_writer._unlink()
        self.dbn_inst_status_shm_writer._unlink()

        print("Manager: Clean up complete. Exiting...")
        self.keep_running = False
        sys.exit(0)


def acquire_lock():
    LOCK_FILE = f'/tmp/{file_name}.lock'

    fp = open(LOCK_FILE, 'w')
    try:
        # Acquire an exclusive, non-blocking lock on the file.
        fcntl.flock(fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        # The file is already locked; another instance is running
        print("Another instance of shm_main.py is already running.")
        sys.exit(1)
    return fp  # 

def main():
    lockfile_fd = acquire_lock()
    
    import argparse

    parser = argparse.ArgumentParser(description='DataBento Live Data Writer')
    parser.add_argument('--create', help='Create the shared memory', type=int, choices=[0, 1], required=True)
    parser.add_argument('--force_create', help='Force create the shared memory', type=int, choices=[0, 1], required=True)
    parser.add_argument('--track', help='Track the shared memory', type=int, choices=[0, 1], required=True)

    args = parser.parse_args()

    shm_obj = ShmCreator(create=args.create, force_create=args.force_create, track=args.track)

    while shm_obj.keep_running:
        msg_ = "Manager: Running..."
        configObject.masterlog.get_logger("shm_creator", 'info')(msg_)
        time.sleep(5)


if __name__ == "__main__":
    main()

