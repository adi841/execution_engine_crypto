
## SAMPLE SCRIPT TO HIT TEST CR ORDER
import zmq
import zmq.asyncio
import time
import asyncio
import pickle
import datetime as dt

import sys; sys.path.append("../")
from config import configObject
from utils.zmq_server_schema import MaghaSomOrder, PhalgunaMangalOrder, PlaceOrderRequestMsg, PlaceOrderResponseMsg, ZmqServerReqMsgType, SideEnum, GetOrderDetailsRequestMsg, CancelOrderRequestMsg
from utils.zmq_server_schema import MofifyOrderRequestMsg, OrderType, PhalgunaMangalOrderMleg, MofifyOrderRequestMsgMleg, ExecPurpose
from utils.zmq_server_schema import VaisakhaSomOrderMleg

async def send_request(socket, obj):
    
    serialized = pickle.dumps(obj)
    await socket.send_multipart([serialized])

    reply = await socket.recv_multipart()
    reply = pickle.loads(reply[0])    
    return reply


def get_som_order(side):
    ##
    symbol1 = "BTC-USDT.PERP"
    qtty1 = 5000
    symbol2 = "ETH-USDT.PERP"
    qtty2 = 5000
    child_model = 100008
    exchange = "sim_binancefutures"
    side1 = SideEnum.SELL
    side2 = SideEnum.BUY
    current_price = 62000.1
    signal_id = int(time.time()) 
    account = "demo1"
    signal = 1
    signal_floor_time = dt.datetime.now()
    exec_purpose = ExecPurpose.SA_INIT_EXEC_ENTRY

    cln_order_obj = VaisakhaSomOrderMleg(client_id=1, symbol1=symbol1, symbol2=symbol2, qty1=qtty1, qty2=qtty2, side1=side1, side2=side2, exchange=exchange, current_price=current_price, 
                                        signal_id=signal_id, account=account, child_trading_model=child_model, signal=signal, signal_floor_time=signal_floor_time, exec_purpose=exec_purpose)
    
    ##
    cln_order_obj.pairs_init_exec_1(order_key="BTC-USDT.PERP_ETH-USDT.PERP_5T_BREAKOUT_LONG")
    
    place_order_obj = PlaceOrderRequestMsg(source=str(child_model),
                                    req_type = ZmqServerReqMsgType.PLACE_ORDER,
                                    child_trading_model=child_model, 
                                    order_params=cln_order_obj
                                    )
    
    return place_order_obj


def get_sleg_order(side=SideEnum.BUY, symbol="BTC-USDT.PERP", qty=0.01, account="IntegrationTesting", child_model=600001):
    ## Single-asset (sleg) order -> SA_INIT_EXEC_1 through the pair_netting engine.
    cln_order_obj = MaghaSomOrder(client_id=1, symbol=symbol, qty=qty, side=side, exchange="sim_binancefutures",
                                  current_price=62000.1, signal_id=int(time.time()), account=account,
                                  child_trading_model=child_model, aggression=None, post_only=False,
                                  ex_destination="treadfi", signal=1, signal_floor_time=dt.datetime.now(),
                                  exec_purpose=ExecPurpose.SA_INIT_EXEC_ENTRY)

    ##
    cln_order_obj.sa_init_exec_1(order_key=symbol.split("-")[0])

    place_order_obj = PlaceOrderRequestMsg(source=str(child_model),
                                    req_type=ZmqServerReqMsgType.PLACE_ORDER,
                                    child_trading_model=child_model,
                                    order_params=cln_order_obj
                                    )

    return place_order_obj


def get_cancel_order(order_id):
    cancel_ord_obj = CancelOrderRequestMsg(source="600001", req_type=ZmqServerReqMsgType.CANCEL_ORDER, order_id=order_id, child_trading_model=600001, account="TUSS4")
    return cancel_ord_obj

##
ctx = zmq.asyncio.Context()
client = ctx.socket(zmq.DEALER)
client.setsockopt(zmq.IDENTITY, str(time.time_ns()).encode())
client.RCVTIMEO = 1000*120
# client.connect("tcp://localhost:5555")
client.connect("ipc:///tmp/execution_server_0")


async def place_order():

    import ipdb; ipdb.set_trace()
    order_obj = get_som_order(1)
    order_info :PlaceOrderResponseMsg  = await send_request(client, order_obj)

    import ipdb; ipdb.set_trace()
    cancel_order_obj = get_cancel_order(order_info.order_id)
    cancel_order_info :PlaceOrderResponseMsg  = await send_request(client, cancel_order_obj)

    import ipdb; ipdb.set_trace()
    for _ in range(5):
        import time; time.sleep(0.1)
        order_obj = get_som_order(1)
        order_info :PlaceOrderResponseMsg  = await send_request(client, order_obj)
        print(order_info)   
    
    # import ipdb; ipdb.set_trace()
    # order_id = order_info.order_id

    # ####
    # query_ord_status_obj = GetOrderDetailsRequestMsg(source="700001", req_type=ZmqServerReqMsgType.GET_ORDER_DETAILS, order_id=order_id,
    #                                             child_trading_model=70001)
    
    # order_details = await send_request(client, query_ord_status_obj)
    # print(order_details)



    # cancel_order_obj = get_cancel_order(order_id)
    # cancel_order_info :PlaceOrderResponseMsg  = await send_request(client, cancel_order_obj)
    # import ipdb; ipdb.set_trace()
    # cancel_order_info :PlaceOrderResponseMsg  = await send_request(client, cancel_order_obj)
    # cancel_order_info :PlaceOrderResponseMsg  = await send_request(client, cancel_order_obj)

    # order_obj = get_modify_order(order_id, price=4.176, qty=None)
    # order_info :PlaceOrderResponseMsg  = await send_request(client, order_obj)

    ##
    import ipdb; ipdb.set_trace()
    # cancel_order_obj = get_cancel_order(order_id)
    cancel_order_obj = get_cancel_order("eQN5_7099921_700001")
    cancel_order_info = await send_request(client, cancel_order_obj)

    import ipdb; ipdb.set_trace()
    a = 1


    # order_info :PlaceOrderResponseMsg  = await send_request(client, order_obj)
    # order_info :PlaceOrderResponseMsg  = await send_request(client, order_obj)


    # time.sleep(2)
    # order_id = await send_request(client, **kwargs)
    
    # time.sleep(2)
    # order_id = await send_request(client, **kwargs)
    
    # time.sleep(2)
    # order_id = await send_request(client, **kwargs)
    
    while True:
        query_ord_status_obj = GetOrderDetailsRequestMsg(source="600001", req_type=ZmqServerReqMsgType.GET_ORDER_DETAILS, order_id=order_info.order_id,
                                                 child_trading_model=order_info.child_trading_model)
        
        order_details = await send_request(client, query_ord_status_obj)
        print(order_details)

        time.sleep(5)
        
        cancel_ord_status_obj = CancelOrderRequestMsg(source="100008", req_type=ZmqServerReqMsgType.CANCEL_ORDER, order_id=order_info.order_id,
                                                    child_trading_model=order_info.child_trading_model, account="cdap_uatj", 
                                                    ex_destination="coinroutes")
        
        order_details = await send_request(client, cancel_ord_status_obj)
        print(order_details)
        
        
        
        # break
    
    # import ipdb; ipdb.set_trace()
    # await send_request(client, req_type="cancel_order", order_id=order_id, model=trading_model)
    

def main():
    asyncio.run(place_order())


if __name__ == "__main__":
    main()


