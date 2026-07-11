
import zmq
import pickle
import datetime as dt

import sys; sys.path.append('..')
from shared_codes.utils.dataclass_utils import InstructionType, InstructUpdateDB, InstructDeleteChildKeys, InstructRollOver
from shared_codes.utils.zmq_utils import get_dealer_socket
from config import configObject
from utils.zmq_server_schema import CancellationScope, CancelStallOrderRequestMsg, ZmqServerReqMsgType, CancellationType

"""
How to run:
    1. cd instruction_scripts
"""

def send_instruction_main_worker():
    """
    Send instruction to the main/worker socket
    """
    # context = zmq.Context()
    # socket = context.socket(zmq.REQ)
    # socket.setsockopt(zmq.RCVTIMEO, 1*1000)

    # socket.connect("ipc:///tmp/execution_instruction_receiver")
    for key, socket_dict in configObject.socket_config.items():
        context = zmq.Context()
        socket = context.socket(zmq.REQ)
        socket.setsockopt(zmq.RCVTIMEO, 5*1000)

        socket.connect(socket_dict["execution_instruction_receiver"])
        print(f"Connected to {socket_dict['execution_instruction_receiver']}")

        msg_send = InstructUpdateDB()
        # msg_send = InstructDeleteChildKeys(child_trading_models=[10000, 10202, 102303])
        # msg_send = InstructRollOver(rollover_map={"YMU24": "YMZ24"})

        ##
        msg_send = pickle.dumps(msg_send)
        socket.send_multipart([msg_send])

        recv = socket.recv()

        print("Message received: ", recv)

        ##
        socket.close()
        context.term()


def send_instruction_zmq_server():
    raise Exception("Not implemented")

    ctx = zmq.Context()
    identity = f"test_{dt.datetime.now().strftime('%Y%m%d%H%M%S')}"
    client, ctx = get_dealer_socket(identity, ctx, configObject.zmq_server)

    ###
    scope_ = CancellationScope.SINGLE_LEG
    cancellation_type_ = CancellationType.HARD_CANCEL
    msg = CancelStallOrderRequestMsg(source="instruction_script", 
                                     req_type=ZmqServerReqMsgType.CANCEL_STALL_ORDER,
                                     cancellation_scope=scope_,
                                     cancellation_type=cancellation_type_,
                                     underlying=["MES"],
                                    #  child_trading_model=[70001]
    )

    ##
    serialized = pickle.dumps(msg)
    client.send_multipart([serialized])

    try:
        reply = client.recv_multipart()
        reply_msg = pickle.loads(reply[0])
    except Exception as e:
        print("Error: ", e)
    
    finally:
        client.close()
        ctx.term()


if __name__ == "__main__":
    print("Running instruction script")
    send_instruction_main_worker()
    # send_instruction_zmq_server()


