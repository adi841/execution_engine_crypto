
from collections import namedtuple
import datetime as dt
import pandas as pd

from config import configObject
from utils.zmq_server_schema import OrderInfo, OrderInfoMleg, TradeObjectStatus, SideEnum
from shared_codes.utils.misc_utils import check_nan
from shared_codes.utils.dataclass_utils import TradingParams, TradingParamsMleg, StrategyType
import traceback
import warnings
warnings.filterwarnings("ignore")

if configObject.run_destination in ['magha_som_execution']:
    from orders.parameter_object import init_execution_vaisakha_som_params as init_execution_params
    from orders.parameter_object import pft_take_vaisakha_som_params as pft_take_execution_params
    from orders.parameter_object import stop_loss_vaisakha_som_params as stop_loss_execution_params

elif configObject.run_destination in ['phalguna_mangal_execution']:
    from orders.parameter_object import init_execution_phalguna_mangal_params as init_execution_params
    from orders.parameter_object import pft_take_phalguna_mangal_params as pft_take_execution_params
    from orders.parameter_object import stop_loss_phalguna_mangal_params as stop_loss_execution_params

elif configObject.run_destination in ['chaitra_som_execution']:
    from orders.parameter_object import init_execution_chaitra_som_params as init_execution_params
    from orders.parameter_object import pft_take_chaitra_som_params as pft_take_execution_params
    from orders.parameter_object import stop_loss_chaitra_som_params as stop_loss_execution_params

elif configObject.run_destination in ['vaisakha_som_execution']:
    from orders.parameter_object import init_execution_vaisakha_som_params as init_execution_params
    from orders.parameter_object import pft_take_vaisakha_som_params as pft_take_execution_params
    from orders.parameter_object import stop_loss_vaisakha_som_params as stop_loss_execution_params

from orders.order_object import order_object, order_objectMleg


###
def round_decimal(num_str):
    integer_part, decimal_part = num_str.split('.')
    return len(decimal_part.rstrip('0'))

def get_init_execution_obj(trading_model, exec_param_row):
    
    '''
    id_ : int
        `id` column of table `execution_params`
    
    client_id : int
        `client_id` column of table `execution_params`
    '''
    
    
    ##
    obj_ = init_execution_params(trading_model=trading_model, **exec_param_row)
    return obj_

def get_pft_take_obj(trading_model, pft_take, strategy_type, exec_param_row):
    obj_ = pft_take_execution_params(trading_model=trading_model, pft_take=pft_take, strategy_type=strategy_type, **exec_param_row)

    return obj_

def get_stop_loss_obj(trading_model, stop_loss, strategy_type, exec_param_row):
    obj_ = stop_loss_execution_params(trading_model=trading_model, stop_loss=stop_loss, strategy_type=strategy_type, **exec_param_row)

    return obj_
    
##
def create_order_object(trading_params: TradingParams | TradingParamsMleg, underlying1_symbol: str, underlying2_symbol: str):
    row = trading_params.signal_df
    signal_price = row['price']
    signal = row['signal'] ## to do
    signal_time = row['signal_time']
    signal_floor_time = row['signal_floor_time']
    signal_id = row['signal_id']
    trading_model = row['child_trading_model']
    order_tag = row["init_order_tag"]

    ##
    if isinstance(signal_floor_time, pd.Timestamp):
        signal_floor_time = signal_floor_time.to_pydatetime()

    if signal_floor_time.tzinfo is not None:
        signal_floor_time = signal_floor_time.replace(tzinfo=None)

    client_id = row['client_id']
    init_exec_params = get_init_execution_obj(trading_model=trading_model, exec_param_row=trading_params.init_exec_params)
    exit_exec_params = get_init_execution_obj(trading_model=trading_model, exec_param_row=trading_params.exit_exec_params)

    off_hours_exec_params = None
    if trading_params.off_hours_exec_params is not None:
        off_hours_exec_params = get_init_execution_obj(trading_model=trading_model, exec_param_row=trading_params.off_hours_exec_params)

    ##
    strategy_type = row['strategy_type']
    stop_loss = row["stop_loss"]
    if check_nan(row['pft_take']) or check_nan(trading_params.pft_exec_params):
        pft_take_exec_params = None
    
    else:
        pft_take_exec_params = get_pft_take_obj(trading_model=trading_model, pft_take=row['pft_take'], strategy_type=strategy_type, exec_param_row=trading_params.pft_exec_params)
    
    ##
    if check_nan(stop_loss) or check_nan(trading_params.sl_exec_params):
        stop_loss_exec_params = None
    
    else:
        stop_loss_exec_params = get_stop_loss_obj(trading_model=trading_model, stop_loss=stop_loss, strategy_type=strategy_type , exec_param_row=trading_params.sl_exec_params)
    
    if check_nan(trading_params.second_entry_exec_params):
        second_entry_exec_params = None
    else: # For single asset, use limit ticks away and expiry time to "2600000" (1 month)
        second_entry_exec_params = get_init_execution_obj(trading_model=trading_model, exec_param_row=trading_params.second_entry_exec_params)

    # execution_type, expected_qty, fix account:
    execution_type = row['execution_type']
    account = row['account']
    destination = row['destination']
    exchange = row['exchange']
    is_pb_sl = int(row['is_pb_sl'])


    second_entry_perc_away = None
    if strategy_type == StrategyType.REVERSAL:
        second_entry_perc_away = row['second_entry_perc_away']
    
    ##
    if isinstance(trading_params, TradingParams):
        contract_info = trading_params.contract_info
        
        min_order_size = contract_info.min_order_size
        tick_size = contract_info.tick_size
        min_qty_increment = contract_info.min_qty_inc
        tick_round = round_decimal(format(tick_size, '.10f'))
        lot_size = int(contract_info.lot_size)
        expected_qty = trading_params.expected_qty
        symbol = trading_params.symbol

        return order_object(symbol=symbol, signal_price=signal_price, signal=signal, signal_time=signal_time, signal_floor_time=signal_floor_time, signal_id=signal_id, \
                            trading_model=trading_model, init_exec_params=init_exec_params, pft_take_params=pft_take_exec_params, stop_loss_params=stop_loss_exec_params, \
                            exit_exec_params=exit_exec_params, second_entry_exec_params=second_entry_exec_params, off_hours_exec_params=off_hours_exec_params, min_order_size=min_order_size, tick_round=tick_round, \
                            tick_size=tick_size, lot_size=lot_size, min_qty_increment=min_qty_increment, strategy_type=strategy_type, execution_type=execution_type, expected_qty=expected_qty, account=account, destination=destination, \
                            client_id=client_id, exchange=exchange, trading_params=trading_params, is_pb_sl=is_pb_sl, initial_stop_loss=stop_loss, second_entry_perc_away=second_entry_perc_away, underlying_symbol=underlying1_symbol, \
                            init_order_tag=order_tag)

    elif isinstance(trading_params, TradingParamsMleg):
        contract_info1 = trading_params.contract_info1
        contract_info2 = trading_params.contract_info2
        signal_price1 = row['price_l1']
        signal_price2 = row['price_l2']

        min_order_size1 = contract_info1.min_order_size
        tick_size1 = contract_info1.tick_size
        min_qty_increment1 = contract_info1.min_qty_inc
        tick_round1 = round_decimal(format(tick_size1, '.10f'))
        lot_size1 = int(contract_info1.lot_size)

        min_order_size2 = contract_info2.min_order_size
        tick_size2 = contract_info2.tick_size
        min_qty_increment2 = contract_info2.min_qty_inc
        tick_round2 = round_decimal(format(tick_size2, '.10f'))
        lot_size2 = int(contract_info2.lot_size)

        expected_qty1 = trading_params.expected_qty1
        expected_qty2 = trading_params.expected_qty2

        symbol1 = trading_params.symbol1
        symbol2 = trading_params.symbol2
        
        return order_objectMleg(symbol1=symbol1, symbol2=symbol2, signal_price=signal_price, signal_price1=signal_price1, signal_price2=signal_price2, signal=signal, signal_time=signal_time, signal_floor_time=signal_floor_time, \
                                signal_id=signal_id, trading_model=trading_model, init_exec_params=init_exec_params, pft_take_params=pft_take_exec_params, stop_loss_params=stop_loss_exec_params, \
                                exit_exec_params=exit_exec_params, second_entry_exec_params=second_entry_exec_params, off_hours_exec_params=off_hours_exec_params, min_order_size1=min_order_size1, tick_round1=tick_round1, \
                                tick_size1=tick_size1, lot_size1=lot_size1, min_qty_increment1=min_qty_increment1, min_order_size2=min_order_size2, tick_round2=tick_round2, \
                                tick_size2=tick_size2, lot_size2=lot_size2, min_qty_increment2=min_qty_increment2, strategy_type=strategy_type, execution_type=execution_type, expected_qty1=expected_qty1, expected_qty2=expected_qty2, account=account, destination=destination, \
                                client_id=client_id, exchange=exchange, trading_params=trading_params, is_pb_sl=is_pb_sl, initial_stop_loss=stop_loss, second_entry_perc_away=second_entry_perc_away, underlying1_symbol=underlying1_symbol, underlying2_symbol=underlying2_symbol, \
                                init_order_tag=order_tag)


