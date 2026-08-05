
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

async def send_request(socket, obj):
    
    serialized = pickle.dumps(obj)
    await socket.send_multipart([serialized])

    reply = await socket.recv_multipart()
    reply = pickle.loads(reply[0])    
    return reply


def get_magha_order():
    ##
    symbol = "BTC-USDT.PERP"
    qtty = 0.1
    child_model = 100008
    exchange = "sim_binancefutures"
    side = SideEnum.SELL
    current_price = 62000.1
    limit_price = 64000.1
    aggression = "market peg"
    post_only = True
    signal_id = int(time.time()) 
    # order_type = OrderType.SMART_POST

    # def __init__(self, client_id, symbol, qty, side, exchange, current_price, signal_id, account, order_type, aggression, post_only, ex_destination):

    cln_order_obj = MaghaSomOrder(client_id=1, symbol=symbol, qty=qtty, side=side, exchange=exchange, current_price=current_price, signal_id=signal_id, account="cdap_uatj", 
                  child_trading_model=child_model, aggression=aggression, post_only=post_only, ex_destination="coinroutes")
    
    ##
    cln_order_obj.smart_post_order(limit_price=limit_price)
    
    place_order_obj = PlaceOrderRequestMsg(source="600001",
                                    req_type = ZmqServerReqMsgType.PLACE_ORDER,
                                    child_trading_model=child_model, 
                                    retry_count=0,
                                    order_params=cln_order_obj
                                    )
    
    return place_order_obj


####
def get_magha_order():
    ##
    symbol = "BTC-USDT.PERP"
    qtty = 0.1
    child_model = 100008
    exchange = "sim_binancefutures"
    side = SideEnum.SELL
    current_price = 62000.1
    limit_price = 64000.1
    aggression = "market peg"
    post_only = True
    signal_id = int(time.time()) 
    # order_type = OrderType.SMART_POST

    # def __init__(self, client_id, symbol, qty, side, exchange, current_price, signal_id, account, order_type, aggression, post_only, ex_destination):

    cln_order_obj = MaghaSomOrder(client_id=1, symbol=symbol, qty=qtty, side=side, exchange=exchange, current_price=current_price, signal_id=signal_id, account="cdap_uatj", 
                  child_trading_model=child_model, aggression=aggression, post_only=post_only, ex_destination="coinroutes")
    
    ##
    cln_order_obj.smart_post_order(limit_price=limit_price)
    
    place_order_obj = PlaceOrderRequestMsg(source="100008",
                                    req_type = ZmqServerReqMsgType.PLACE_ORDER,
                                    child_trading_model=child_model, 
                                    retry_count=0,
                                    order_params=cln_order_obj
                                    )
    
    return place_order_obj

def get_som_order(side):
    #
    symbol = "GCQ5"
    # symbol = "MNQM5"
    qtty = 1
    child_trading_model = 700069
    signal = 1 if side > 0 else -1
    side = SideEnum.BUY if side > 0 else SideEnum.SELL
    ref_price = 3385.1
    current_price = 3385.1
    limit_price = ref_price
    stop_price = 3460.0
    signal_id = int(time.time())
    account = "TUSS5"
    # account = "AAggarwal UAT"
    # sub_account = "SSaurabh"
    # time_in_force = "GTC"
    signal_floor_time = dt.datetime.now()
    # signal_floor_time -= dt.timedelta(minutes=910)

    cln_order_obj = PhalgunaMangalOrder(client_id=2, symbol=symbol, qty= qtty, side=side, exchange="CME", 
                                       current_price=current_price, signal_id=signal_id, account=account, 
                                       child_trading_model=child_trading_model, signal=signal, signal_floor_time=signal_floor_time,
                                       exec_purpose=ExecPurpose.SA_INIT_EXEC_ENTRY)
    # cln_order_obj.market_order()
    cln_order_obj.limit_order(limit_price=limit_price)
    # cln_order_obj.stop_order(stop_price=stop_price); cln_order_obj.hit_sl_market = True
    # cln_order_obj.twap_order(interval_sec=10)
    # cln_order_obj.time_duration_order(interval_sec=10, duration=5, limit_price_type=6, limit_ticks_away=1)
    # def custom_execution_1(self, chunk_seconds, quote_below, limit_price, max_mvnt, max_timeout):
    # cln_order_obj.custom_execution_1(signal_price=ref_price, chunk_seconds=10, max_mvnt=0.2, max_timeout=60, 
    #                                  aggression=1, max_timeout_order_update_interval=5, max_timeout_end_duration=20)


    # def custom_execution_1(self, signal_price, chunk_seconds, max_mvnt, max_timeout, aggression, max_timeout_order_update_interval, max_timeout_end_duration):


    place_order_obj = PlaceOrderRequestMsg(source=str(child_trading_model),
                                    req_type = ZmqServerReqMsgType.PLACE_ORDER,
                                    child_trading_model=child_trading_model, 
                                    order_params=cln_order_obj
                                    )
    ##
    return place_order_obj



def get_som_mleg_order(side):
    #
    symbol1 = "MNQU5"
    symbol2 = "MESU5"
    qtty1 = 1
    qtty2 = 2
    child_trading_model = 800005 # 
    # signal = 1 if side > 0 else -1
    signal = 1
    side1 = SideEnum.BUY if side > 0 else SideEnum.SELL
    side2 = SideEnum.SELL if side > 0 else SideEnum.BUY
    current_price = 1
    # limit_price = 3.46568  ## 3.4656826568265684
    chunk_seconds = 0
    init_update_interval = 5 # After how much time to adjust quotes
    # quote_below = 0.0005
    max_mvnt = 0.5 # Post this agressive quoting
    max_timeout = 30 # 120 Time for conservative quoting. Post this aggressive quoting
    max_timeout_order_update_interval = 2 # After how much time to adjust quotes in agressive quoting
    max_timeout_end_duration = 20 # After this time, we go market

    signal_id = int(time.time())
    account = "TUSS5"
    # account = "AAggarwal UAT"
    # sub_account = "SSaurabh"
    # time_in_force = "GTC"

    # def __init__(self, client_id, symbol1, symbol2, qty1, qty2, side1, side2, exchange, current_price, signal_id, account, child_trading_model, signal):
    signal_floor_time = dt.datetime.now()
    signal_floor_time -= dt.timedelta(minutes=15)

    cln_order_obj = PhalgunaMangalOrderMleg(client_id=2, symbol1=symbol1, symbol2=symbol2, qty1= qtty1, qty2=qtty2, side1=side1, side2=side2, exchange="CME",
                                       current_price=current_price, signal_id=signal_id, account=account, 
                                       child_trading_model=child_trading_model, signal=signal, signal_floor_time=signal_floor_time, exec_purpose=ExecPurpose.PAIRS_INIT_EXEC_ENTRY)

    ##
    cln_order_obj.pairs_init_exec_1(signal_price=current_price, init_update_interval=init_update_interval, chunk_seconds=chunk_seconds, 
                                max_mvnt=max_mvnt, max_timeout=max_timeout, leg1_aggression=1, leg2_aggression=1,
                                max_timeout_order_update_interval=max_timeout_order_update_interval, max_timeout_end_duration=max_timeout_end_duration)

    ##
    # cln_order_obj.pairs_pft_take_1(signal_price=current_price, init_update_interval=init_update_interval, chunk_seconds=chunk_seconds, 
    #                                 max_mvnt=max_mvnt, max_timeout=max_timeout, leg1_aggression=1, leg2_aggression=1,
    #                                 max_timeout_order_update_interval=max_timeout_order_update_interval, max_timeout_end_duration=max_timeout_end_duration)

    ##
    # cln_order_obj.pairs_stop_loss_1(signal_price=current_price, init_update_interval=init_update_interval, chunk_seconds=chunk_seconds, 
    #                                 max_mvnt=max_mvnt, max_timeout=max_timeout, leg1_aggression=1, leg2_aggression=1,
    #                                 max_timeout_order_update_interval=max_timeout_order_update_interval, max_timeout_end_duration=max_timeout_end_duration)


    place_order_obj = PlaceOrderRequestMsg(source=str(child_trading_model),
                                    req_type = ZmqServerReqMsgType.PLACE_ORDER,
                                    child_trading_model=child_trading_model, 
                                    order_params=cln_order_obj
                                    )
    ##
    return place_order_obj


def get_modify_order(order_id, price, qty=None):
#  order_id: str
#     child_trading_model: int
#     side: SideEnum
#     order_type: OrderType
#     account: str
#     new_qty: float
#     new_price: float = None
#     stop_px: float = None
#     hit_market : bool = False # Hit Market if modify is rejected
#     tif = None
# source : str
#     req_type: ZmqServerReqMsgType

    # mdf_ord_obj = MofifyOrderRequestMsg(source="600001", req_type=ZmqServerReqMsgType.MODIFY_ORDER, order_id=order_id, child_trading_model=600001, 
    #                                     side=SideEnum.BUY, order_type=OrderType.STOP_MARKET, account="TUSS4", new_qty=qty, stop_px=price)

    # mdf_ord_obj = MofifyOrderRequestMsg(source="600001", req_type=ZmqServerReqMsgType.MODIFY_ORDER, order_id=order_id, child_trading_model=600001, 
    #                                                             side=SideEnum.BUY, order_type=OrderType.LIMIT, account="TUSS4", new_qty=qty, new_price=limit_price)

    mdf_ord_obj = MofifyOrderRequestMsgMleg(source="600001", req_type=ZmqServerReqMsgType.MODIFY_ORDER, order_id=order_id, 
                                             child_trading_model=600001, new_price=price)


    return mdf_ord_obj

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


async def test_modify_case_mleg():
    import ipdb; ipdb.set_trace()

    order_obj = get_som_mleg_order(-1)
    order_info :PlaceOrderResponseMsg  = await send_request(client, order_obj)
    print(order_info)   
    
    import ipdb; ipdb.set_trace()
    order_id = order_info.order_id
    price = 4.1
    mdf_ord_obj = MofifyOrderRequestMsgMleg(source="600001", req_type=ZmqServerReqMsgType.MODIFY_ORDER, order_id=order_id, 
                                             child_trading_model=600001, stop_px=price)
    
    ##
    order_info :PlaceOrderResponseMsg  = await send_request(client, mdf_ord_obj)



async def test_modify_case_sa():
    import ipdb; ipdb.set_trace()
    order_obj = get_som_order(-1)
    order_info :PlaceOrderResponseMsg  = await send_request(client, order_obj)
    print(order_info)   

    # import ipdb; ipdb.set_trace()
    order_id = order_info.order_id
    price = 5852.0
    mdf_ord_obj = MofifyOrderRequestMsg(source="70000069", req_type=ZmqServerReqMsgType.MODIFY_ORDER, order_id=order_id, 
                                        child_trading_model=70000069, side=SideEnum.BUY, order_type=OrderType.LIMIT, account="TUSS5", new_qty=1, new_price=price)
    
    ##
    order_info :PlaceOrderResponseMsg  = await send_request(client, mdf_ord_obj)

    for i in range(4):
        price += 0.25
        mdf_ord_obj = MofifyOrderRequestMsg(source="600001", req_type=ZmqServerReqMsgType.MODIFY_ORDER, order_id=order_id, 
                                            child_trading_model=600001, side=SideEnum.BUY, order_type=OrderType.LIMIT, account="TUSS5", new_qty=1, new_price=price, hit_market=True)
        
        ##
        order_info :PlaceOrderResponseMsg  = await send_request(client, mdf_ord_obj)



    ##
    import ipdb; ipdb.set_trace()
    cancel_order_obj = get_cancel_order(order_id)
    cancel_order_info = await send_request(client, cancel_order_obj)

    import ipdb; ipdb.set_trace()
    query_ord_status_obj = GetOrderDetailsRequestMsg(source="600001", req_type=ZmqServerReqMsgType.GET_ORDER_DETAILS, order_id=order_id,
                                                child_trading_model=600001)
    
    order_details = await send_request(client, query_ord_status_obj)
    print(order_details)



async def test_cancel_case():
    import ipdb; ipdb.set_trace()
    order_obj = get_som_mleg_order(-1)
    order_info :PlaceOrderResponseMsg  = await send_request(client, order_obj)
    print(order_info)   
    
    import ipdb; ipdb.set_trace()
    order_id = order_info.order_id
    cancel_order_obj = get_cancel_order(order_id)
    cancel_order_info = await send_request(client, cancel_order_obj)


async def place_order():
    # await test_modify_case_sa()
    await test_modify_case_mleg()
    # # await test_cancel_case()

    # import ipdb; ipdb.set_trace()
    # order_obj = get_som_order(1)
    # order_info :PlaceOrderResponseMsg  = await send_request(client, order_obj)

    # for _ in range(10):
    #     import time; time.sleep(0.1)
    #     order_obj = get_som_order(1)
    #     # order_obj = get_som_mleg_order(1)

    #     order_info :PlaceOrderResponseMsg  = await send_request(client, order_obj)
    #     print(order_info)   
    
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


