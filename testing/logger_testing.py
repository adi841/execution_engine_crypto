

import sys; sys.path.append('../')

from config import configObject
import psutil
import os
import datetime as dt
import time

def get_open_file_descriptors():
    process = psutil.Process(os.getpid())
    return process.num_fds()

def test_max_md():
    max_fd = 0
    while 1:
        now_dt = dt.datetime.now().replace(microsecond=0)
        fd = get_open_file_descriptors()
        if fd > max_fd:
            max_fd = fd
        
        ##
        configObject.masterlog.get_logger("test", "info")(f"{fd} - {max_fd}")

        logger_name = "test_"+str(time.time_ns())
        configObject.masterlog.get_logger(logger_name, "info")("This is a test message")


def repeating_logger():
    """
    Make changes in the logger class accordingly    
    """
    loger_names = [f"test_{i}" for i in range(100)]

    max_fd = 0
    while 1:
        fd = get_open_file_descriptors()
        if fd > max_fd:
            max_fd = fd

        for logger_name in loger_names:
            configObject.masterlog.get_logger(logger_name, "info")("This is a test message")
            configObject.masterlog.get_logger("test", "info")(f"{fd} - {max_fd}")
            time.sleep(1)


if __name__ == "__main__":
    # repeating_logger()
    test_max_md()
