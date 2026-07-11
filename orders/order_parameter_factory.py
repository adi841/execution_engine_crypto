
from config import configObject
from orders.order_object import order_object, order_objectMleg
from orders.order_object_utils import init_execution_params, pft_take_execution_params, stop_loss_execution_params
from utils.zmq_server_schema import MaghaSomOrder, PhalgunaMangalOrder, SideEnum, PlaceOrderRequestMsg, ZmqServerReqMsgType, CancelOrderRequestMsg, MofifyOrderRequestMsg
from utils.zmq_server_schema import MofifyOrderRequestMsgMleg
from utils.zmq_server_schema import PhalgunaMangalOrderMleg, ChaitraSomOrderMleg, VaisakhaSomOrderMleg
import copy


def round_to_nearest(value, increment):
    return round(value / increment) * increment


def get_base_order_obj(tradeObjectModel: order_object, order_params, side: SideEnum, qty, exec_purpose, order_tag):

    if tradeObjectModel.client_id == 1: # magha_som
        aggression = order_params.aggression if hasattr(order_params, "aggression") else None
        post_only = order_params.post_only if hasattr(order_params, "post_only") else False

        order_obj = MaghaSomOrder(client_id=tradeObjectModel.client_id, symbol=tradeObjectModel.symbol, qty= qty, side=side, exchange=tradeObjectModel.exchange,
                                       current_price=tradeObjectModel.current_price, signal_id=tradeObjectModel.signal_id, account=tradeObjectModel.account,
                                       child_trading_model=tradeObjectModel.trading_model, aggression=aggression, post_only=post_only,
                                       ex_destination=tradeObjectModel.destination, signal=tradeObjectModel.signal, signal_floor_time=tradeObjectModel.signal_floor_time,
                                       exec_purpose=exec_purpose)
    
    elif tradeObjectModel.client_id == 2: # phalguna_mangal
        order_obj = PhalgunaMangalOrder(client_id=tradeObjectModel.client_id, symbol=tradeObjectModel.symbol, qty= qty, side=side, exchange=tradeObjectModel.exchange, 
                                       current_price=tradeObjectModel.current_price, signal_id=tradeObjectModel.signal_id, account=tradeObjectModel.account, 
                                       child_trading_model=tradeObjectModel.trading_model, signal=tradeObjectModel.signal, signal_floor_time=tradeObjectModel.signal_floor_time,
                                        exec_purpose=exec_purpose)
    else:
        raise ValueError(f"Invalid client_id: {tradeObjectModel.client_id}")

    return order_obj

##
def get_base_order_obj_mleg(tradeObjectModel: order_objectMleg, side1: SideEnum, side2: SideEnum, qty1, qty2, exec_purpose, order_tag):
    if tradeObjectModel.client_id == 1: # magha_som (renamed vaisakha client; same mleg schema)
        order_obj = VaisakhaSomOrderMleg(client_id=tradeObjectModel.client_id, symbol1=tradeObjectModel.symbol1, symbol2=tradeObjectModel.symbol2,
                                        qty1=qty1, qty2=qty2, side1=side1, side2=side2, exchange=tradeObjectModel.exchange,
                                       current_price=tradeObjectModel.current_price, signal_id=tradeObjectModel.signal_id, account=tradeObjectModel.account,
                                       child_trading_model=tradeObjectModel.trading_model, signal=tradeObjectModel.signal, signal_floor_time=tradeObjectModel.signal_floor_time,
                                       exec_purpose=exec_purpose, order_tag=order_tag)

    elif tradeObjectModel.client_id == 2: # phalguna_mangal
        order_obj = PhalgunaMangalOrderMleg(client_id=tradeObjectModel.client_id, symbol1=tradeObjectModel.symbol1, symbol2=tradeObjectModel.symbol2,
                                        qty1=qty1, qty2=qty2, side1=side1, side2=side2, exchange=tradeObjectModel.exchange, 
                                       current_price=tradeObjectModel.current_price, signal_id=tradeObjectModel.signal_id, account=tradeObjectModel.account, 
                                       child_trading_model=tradeObjectModel.trading_model, signal=tradeObjectModel.signal, signal_floor_time=tradeObjectModel.signal_floor_time,
                                       exec_purpose=exec_purpose)

    elif tradeObjectModel.client_id == 3: # chaitra_som
        order_obj = ChaitraSomOrderMleg(client_id=tradeObjectModel.client_id, symbol1=tradeObjectModel.symbol1, symbol2=tradeObjectModel.symbol2,
                                        qty1=qty1, qty2=qty2, side1=side1, side2=side2, exchange=tradeObjectModel.exchange, 
                                       current_price=tradeObjectModel.current_price, signal_id=tradeObjectModel.signal_id, account=tradeObjectModel.account, 
                                       child_trading_model=tradeObjectModel.trading_model, signal=tradeObjectModel.signal, signal_floor_time=tradeObjectModel.signal_floor_time,
                                       exec_purpose=exec_purpose)
    
    elif tradeObjectModel.client_id == 4: # vaisakha_som
        order_obj = VaisakhaSomOrderMleg(client_id=tradeObjectModel.client_id, symbol1=tradeObjectModel.symbol1, symbol2=tradeObjectModel.symbol2,
                                        qty1=qty1, qty2=qty2, side1=side1, side2=side2, exchange=tradeObjectModel.exchange, 
                                       current_price=tradeObjectModel.current_price, signal_id=tradeObjectModel.signal_id, account=tradeObjectModel.account, 
                                       child_trading_model=tradeObjectModel.trading_model, signal=tradeObjectModel.signal, signal_floor_time=tradeObjectModel.signal_floor_time,
                                       exec_purpose=exec_purpose, order_tag=order_tag)
    else:
        raise ValueError(f"Invalid client_id: {tradeObjectModel.client_id}")

    return order_obj


##
def get_order_kwargs_mleg(tradeObjectModel: order_objectMleg, order_params, side1: SideEnum, side2: SideEnum, qty1, qty2, exec_purpose, order_tag, **kwargs):

    """
    Returns the order kwargs for the given order_params and tradeObjectModel that can be used to place orders.
    """
    
    if tradeObjectModel.client_id == 1: # magha_som (renamed vaisakha client; same mleg schema)
        order_obj = get_base_order_obj_mleg(tradeObjectModel, side1, side2, qty1, qty2, exec_purpose, order_tag)
        if order_params.order_type == "pairs_init_exec_1":
            order_obj.pairs_init_exec_1(order_key=order_params.order_name)

        else:
            raise ValueError(f"Invalid order type: {order_params.order_type}")

    elif tradeObjectModel.client_id == 2: # phalguna_mangal
        qty1 = int(float(qty1))
        qty2 = int(float(qty2))
        
        order_obj = get_base_order_obj_mleg(tradeObjectModel, side1, side2, qty1, qty2, exec_purpose, order_tag)

        if order_params.order_type == "pairs_init_exec_1":
            limit_ratio = kwargs['price']
            order_obj.pairs_init_exec_1(signal_price=limit_ratio, init_update_interval=order_params.init_update_interval, chunk_seconds=order_params.chunk_seconds, max_mvnt=order_params.max_mvnt, 
                                        max_timeout=order_params.max_timeout, leg1_aggression=order_params.leg1_aggression, leg2_aggression=order_params.leg2_aggression,
                                        max_timeout_order_update_interval=order_params.max_timeout_order_update_interval, max_timeout_end_duration=order_params.max_timeout_end_duration)

        elif order_params.order_type == "pairs_pft_take_1":
            limit_ratio = kwargs['price']
            order_obj.pairs_pft_take_1(signal_price=limit_ratio, init_update_interval=order_params.init_update_interval, chunk_seconds=order_params.chunk_seconds, max_mvnt=order_params.max_mvnt,
                                        max_timeout=order_params.max_timeout, leg1_aggression=order_params.leg1_aggression, leg2_aggression=order_params.leg2_aggression,
                                        max_timeout_order_update_interval=order_params.max_timeout_order_update_interval, max_timeout_end_duration=order_params.max_timeout_end_duration)
            
        elif order_params.order_type == "pairs_stop_loss_1":
            stop_ratio = kwargs['price']
            order_obj.pairs_stop_loss_1(signal_price=stop_ratio, init_update_interval=order_params.init_update_interval, chunk_seconds=order_params.chunk_seconds, max_mvnt=order_params.max_mvnt,
                                        max_timeout=order_params.max_timeout, leg1_aggression=order_params.leg1_aggression, leg2_aggression=order_params.leg2_aggression,
                                        max_timeout_order_update_interval=order_params.max_timeout_order_update_interval, max_timeout_end_duration=order_params.max_timeout_end_duration)

        else:
            msg_ = f"Invalid order type: {order_params.order_type}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "critical")(msg_)

            raise ValueError(f"Invalid order type: {order_params.order_type}")

    
    elif tradeObjectModel.client_id == 3: # chaitra_som
        qty1 = int(float(qty1))
        qty2 = int(float(qty2))

        order_obj = get_base_order_obj_mleg(tradeObjectModel, side1, side2, qty1, qty2, exec_purpose)
        if order_params.order_type == "pairs_init_exec_1":
            order_obj.pairs_init_exec_1(order_key=order_params.order_name)
        
        else:
            raise ValueError(f"Invalid order type: {order_params.order_type}")

    
    elif tradeObjectModel.client_id == 4: # vaisakha_som
        order_obj = get_base_order_obj_mleg(tradeObjectModel, side1, side2, qty1, qty2, exec_purpose, order_tag)
        if order_params.order_type == "pairs_init_exec_1":
            order_obj.pairs_init_exec_1(order_key=order_params.order_name)
        
        else:
            raise ValueError(f"Invalid order type: {order_params.order_type}")
            
    else:
        raise ValueError(f"Invalid client_id: {tradeObjectModel.client_id}")

    ##
    place_order_obj = PlaceOrderRequestMsg(source=str(tradeObjectModel.trading_model), 
                                            req_type=ZmqServerReqMsgType.PLACE_ORDER,
                                            child_trading_model=tradeObjectModel.trading_model,
                                            order_params=copy.deepcopy(order_obj))

    ##
    return place_order_obj



def get_order_kwargs(tradeObjectModel: order_object, order_params, side: SideEnum, qty, exec_purpose, **kwargs):

    """
    Returns the order kwargs for the given order_params and tradeObjectModel that can be used to place orders.
    """
    
    if tradeObjectModel.client_id == 1: # magha_som
        qty = str(qty)
        order_obj = get_base_order_obj(tradeObjectModel, order_params, side, qty, exec_purpose, order_tag=None)

        if order_params.order_type == "sa_init_exec_1":
            # Single-asset netting path: exec params live in the sleg block of
            # magha_som_execution_params.hjson, keyed by order_name (bare asset).
            order_obj.sa_init_exec_1(order_key=order_params.order_name)
            
        else:
            raise ValueError(f"Invalid order type: {order_params.order_type}")

        place_order_obj = PlaceOrderRequestMsg(source=tradeObjectModel.trading_model, 
                                                req_type=ZmqServerReqMsgType.PLACE_ORDER,
                                                child_trading_model=tradeObjectModel.trading_model,
                                                order_params=copy.deepcopy(order_obj))
        
        ##
        return place_order_obj
    
    elif tradeObjectModel.client_id == 2: # phalguna_mangal
        qty = int(float(qty))
        order_obj = get_base_order_obj(tradeObjectModel, order_params, side, qty, exec_purpose)

        if order_params.order_type == "market_order":
            order_obj.market_order()

        elif order_params.order_type == "limit_order":
            order_obj.limit_order(kwargs['price'], hit_market=False)

        elif order_params.order_type == "stop_order":
            order_obj.stop_order(kwargs['price'])
                
        elif order_params.order_type == "twap_order":
            order_obj.twap_order(order_params.interval_sec)
        
        elif order_params.order_type == "time_duration_ticks_away":
            order_obj.time_duration_order(interval_sec=order_params.interval_sec, duration=order_params.duration, 
                                          limit_price_type=order_params.limit_price_type, limit_ticks_away=order_params.limit_ticks_away)
        
        elif order_params.order_type == "custom_execution_1":
            signal_price = kwargs["price"]
            
            ##
            order_obj.custom_execution_1(signal_price=signal_price, chunk_seconds=order_params.chunk_seconds, max_mvnt=order_params.max_mvnt, max_timeout=order_params.max_timeout,
                                        aggression=order_params.aggression, max_timeout_order_update_interval=order_params.max_timeout_order_update_interval, max_timeout_end_duration=order_params.max_timeout_end_duration)
                                         

        elif order_params.order_type == "time_duration_bps_away":
            ticks_away = (order_params.limit_bps_away)*kwargs["price"]
            ticks_away = int(ticks_away/tradeObjectModel.tick_size)
            ticks_away = max(0, ticks_away)

            order_obj.time_duration_order(interval_sec=order_params.interval_sec, duration=order_params.duration, limit_price_type=order_params.limit_price_type, limit_ticks_away=ticks_away)

        elif order_params.order_type in ["limit_order_ticks_away", "limit_order_bps_away"]:
            price = kwargs["price"]
            if order_params.order_type == "limit_order_bps_away":
                ticks_away = (order_params.limit_bps_away)* price
                ticks_away = int(ticks_away/tradeObjectModel.tick_size)
                ticks_away = max(0, ticks_away)
            
            else:
                ticks_away = int(order_params.limit_ticks_away)

            if side == SideEnum.BUY:
                limit_price = price - ticks_away*tradeObjectModel.tick_size
            
            elif side == SideEnum.SELL:
                limit_price = price + ticks_away*tradeObjectModel.tick_size
            
            else:
                raise ValueError(f"Invalid side: {side}")

            ##
            order_obj.limit_order(limit_price, hit_market=order_params.hit_market)

        else:
            msg_ = f"Invalid order type: {order_params.order_type}"
            configObject.masterlog.get_logger(tradeObjectModel.trading_model, "critical")(msg_)

            raise ValueError(f"Invalid order type: {order_params.order_type}")

        ##
        place_order_obj = PlaceOrderRequestMsg(source=str(tradeObjectModel.trading_model), 
                                                req_type=ZmqServerReqMsgType.PLACE_ORDER,
                                                child_trading_model=tradeObjectModel.trading_model,
                                                order_params=copy.deepcopy(order_obj))

        ##
        return place_order_obj
        
    else:
        raise ValueError(f"Invalid client_id: {tradeObjectModel.client_id}")

def limit_order_kwargs_sa(tradeObjectModel: order_object, side, qty, limit_price, exec_purpose):
    qty = int(float(qty))
    limit_order_obj = get_base_order_obj(tradeObjectModel, order_params=None, side=side, qty=qty, exec_purpose=exec_purpose)
    limit_order_obj.limit_order(limit_price)

    ##
    place_order_obj = PlaceOrderRequestMsg(source=tradeObjectModel.trading_model,  req_type=ZmqServerReqMsgType.PLACE_ORDER,
                                            child_trading_model=tradeObjectModel.trading_model, order_params=copy.deepcopy(limit_order_obj))        
        
        
    return place_order_obj

def limit_order_kwargs_mleg(tradeObjectModel: order_object, side1, side2, qty1, qty2, limit_price, exec_purpose):
    qty1 = int(float(qty1))
    qty2 = int(float(qty2))

    ## Limit Order kwards for Mleg. We will use pft take execution params for Mleg orders.
    limit_order_obj = get_order_kwargs_mleg(tradeObjectModel=tradeObjectModel, order_params=tradeObjectModel.pft_take_params, side1=side1, side2=side2, qty1=qty1, 
                                            qty2=qty2, price=limit_price, exec_purpose=exec_purpose)
    
    return limit_order_obj


def modify_order_kwargs(tradeObjectModel: order_object, order_id, side, order_type, qty, price=None, stop_px=None, hit_market=None, tif=None):
    """
    Returns the order kwargs for the given order_params and tradeObjectModel that can be used to modify orders.
    """
    qty = int(float(qty))
    modify_order_obj = MofifyOrderRequestMsg(source=str(tradeObjectModel.trading_model), req_type=ZmqServerReqMsgType.MODIFY_ORDER, order_id=order_id,
                                            child_trading_model=tradeObjectModel.trading_model, side=side, order_type=order_type, account=tradeObjectModel.account, 
                                            new_qty=qty, new_price=price, stop_px=stop_px, hit_market=hit_market, tif=tif)

    return modify_order_obj

##
def modify_order_kwargs_mleg(tradeObjectModel: order_object, order_id, price=None, stop_px=None):
    """
    Returns the order kwargs for the given order_params and tradeObjectModel that can be used to modify orders.
    """
    modify_order_obj = MofifyOrderRequestMsgMleg(source=str(tradeObjectModel.trading_model), req_type=ZmqServerReqMsgType.MODIFY_ORDER, order_id=order_id,
                                            child_trading_model=tradeObjectModel.trading_model,  new_price=price, stop_px=stop_px)

    return modify_order_obj


def market_order_kwargs(tradeObjectModel: order_object, side, qty, exec_purpose):
    """
    Returns the order kwargs for the given order_params and tradeObjectModel that can be used to place market orders.
    """
    if tradeObjectModel.client_id == 1: # magha_som
        market_order_obj = get_base_order_obj(tradeObjectModel, order_params=None, side=side, qty=qty)
        market_order_obj.market_order()
        
        ##
        place_order_obj = PlaceOrderRequestMsg(source=tradeObjectModel.trading_model, 
                                                    req_type=ZmqServerReqMsgType.PLACE_ORDER,
                                                    child_trading_model=tradeObjectModel.trading_model,
                                                    order_params=copy.deepcopy(market_order_obj))        
            
            
        return place_order_obj

    elif tradeObjectModel.client_id == 2: # phalguna_mangal
        qty = int(float(qty))
        market_order_obj = get_base_order_obj(tradeObjectModel, order_params=None, side=side, qty=qty, exec_purpose=exec_purpose)
        market_order_obj.market_order()
        
        ##
        place_order_obj = PlaceOrderRequestMsg(source=tradeObjectModel.trading_model, 
                                                    req_type=ZmqServerReqMsgType.PLACE_ORDER,
                                                    child_trading_model=tradeObjectModel.trading_model,
                                                    order_params=copy.deepcopy(market_order_obj))

        return place_order_obj

    else:
        raise ValueError(f"Invalid client_id: {tradeObjectModel.client_id}")
    
    
def get_cancel_order_kwargs(tradeObjectModel: order_object, order_id):
    
    if tradeObjectModel.client_id == 1:
        cancel_order_req_obj = CancelOrderRequestMsg(source=tradeObjectModel.trading_model, req_type=ZmqServerReqMsgType.CANCEL_ORDER, order_id=order_id, 
                                                     child_trading_model=tradeObjectModel.trading_model, account=tradeObjectModel.account, ex_destination=tradeObjectModel.destination)
        return cancel_order_req_obj
    
    elif tradeObjectModel.client_id == 2:
        cancel_order_req_obj = CancelOrderRequestMsg(source=tradeObjectModel.trading_model, req_type=ZmqServerReqMsgType.CANCEL_ORDER, order_id=order_id, 
                                                     child_trading_model=tradeObjectModel.trading_model, account=tradeObjectModel.account)
        return cancel_order_req_obj
    
    elif tradeObjectModel.client_id == 3: # vaisakha_som
        cancel_order_req_obj = CancelOrderRequestMsg(source=tradeObjectModel.trading_model, req_type=ZmqServerReqMsgType.CANCEL_ORDER, order_id=order_id, 
                                                     child_trading_model=tradeObjectModel.trading_model, account=tradeObjectModel.account)
        return cancel_order_req_obj

    elif tradeObjectModel.client_id == 4: # vaisakha_som
        cancel_order_req_obj = CancelOrderRequestMsg(source=tradeObjectModel.trading_model, req_type=ZmqServerReqMsgType.CANCEL_ORDER, order_id=order_id, 
                                                     child_trading_model=tradeObjectModel.trading_model, account=tradeObjectModel.account)
        return cancel_order_req_obj

    else:
        raise ValueError(f"Invalid client_id: {tradeObjectModel.client_id}")


def get_time_duration_order_kwargs(tradeObjectModel: order_object, order_params, side, qty, interval_sec, duration, limit_price_type, limit_ticks_away):
    """
    Returns the order kwargs for the given order_params and tradeObjectModel that can be used to place orders.
    """

    qty = int(float(qty))
    order_obj = get_base_order_obj(tradeObjectModel, order_params, side, qty)
    order_obj.time_duration_order(interval_sec=interval_sec, duration=duration, limit_price_type=limit_price_type, limit_ticks_away=limit_ticks_away)

    ##
    place_order_obj = PlaceOrderRequestMsg(source=str(tradeObjectModel.trading_model), 
                                            req_type=ZmqServerReqMsgType.PLACE_ORDER,
                                            child_trading_model=tradeObjectModel.trading_model,
                                            order_params=copy.deepcopy(order_obj))

    ##
    return place_order_obj
        
