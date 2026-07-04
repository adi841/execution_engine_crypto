
import datetime as dt
import pytz
import hjson
from collections import OrderedDict
import zmq
from zmq.utils.monitor import parse_monitor_message
import functools
import os
import time
import struct

from collections import namedtuple

from config import configObject, get_s3_config
from shared_codes.utils.misc_utils import scale_data, descale_data
from shared_codes.utils.shm_utils import BidAskShmBase, InstrumentStatusShmBase, DbnShmSharedFunctions, InstrumentAtrSnapshotShmBase


READER_DEADLINE = 0.015 # 15 milliseconds
MAX_INT64_VALUE = 9223372036854775801 # 9223372036854775807 - 5

## BidAskSnapshot
BidAskSnapshot = namedtuple(
    "BidAskSnapshot",
    [
        "instrument_id",
        "version",
        "row_timestamp",
        "ltp_price",
        "ltp_size",
        "bids",
        "asks",
    ],
)

# We'll define the return structure here:
LtpSnapshot = namedtuple(
    "LtpSnapshot",
    [
        "instrument_id",
        "version",
        "row_timestamp",
        "ltp_price",
        "ltp_size",
    ],
)


OHLCV_DATA = namedtuple('OHLCV_DATA', ['start_time', 'end_time', 'symbol', 'open', 'high', 'low', 'close', 'volume', 'is_complete']) # is_complete is a boolean flag to indicate if the OHLCV data is complete
AGGTRADE_DATA = namedtuple('AGGTRADE_DATA', ['timestamp', 'symbol', 'price', 'volume', 'agg_trade_id'])

class SizeLimitDict(OrderedDict):
    """
    SizeLimitDict class. Python dictionary with a size limit.

    Parameters
    ----------
    size_limit: int
        Max number of items in dictionary. If None, no limit is set.
    
    Example:
    -------
    >>> d = SizeLimitDict(size_limit=2)
    >>> d['a'] = 1
    >>> d['b'] = 2
    >>> d['c'] = 3 
    >>> print(d) # Outputs: OrderedDict([('b', 2), ('c', 3)])
    """
    
    def __init__(self, *args, **kwds):
        self.size_limit = kwds.pop("size_limit", None)
        OrderedDict.__init__(self, *args, **kwds)

    def __setitem__(self, key, value):
        OrderedDict.__setitem__(self, key, value)
        self.check_size_limit()

    def check_size_limit(self):
        if self.size_limit is not None:
            while len(self) > self.size_limit:
                self.popitem(last=False)


##
def convert_milliseconds_to_utc_date_time(milliseconds):
    """
    Convert milliseconds to UTC date time
    
    Parameters
    ----------
    miliseconds : int
        Milliseconds since epoch (1 Jan 1970)
    
    Returns
    ---------
    dt.datetime with tzinfo=pytz.utc
    """
    seconds = milliseconds / 1000.0
    date_time = dt.datetime.utcfromtimestamp(seconds)
    date_time = date_time.replace(tzinfo=pytz.utc)
    return date_time


def parse_json(json_message, type_):
    """
    Parse json message from binance websocket stream. 

    Parameters
    ---------
    json_message: dict
        Binanace websocket json message
    
    type_: str
        Type of json message. Either "aggtrade" or "kline"
    
    Returns
    -------
    tuple
        Tuple of parsed json message
    """
    if type_ == "aggtrade":
        timestamp = convert_milliseconds_to_utc_date_time(int(json_message['T']))
        timestamp = timestamp.replace(tzinfo=None)
        symbol = json_message['s']
        price, quantity = float(json_message['p']), float(json_message['q'])
        agg_trade_id = int(json_message['a']) if 'a' in json_message else -1
        
        return AGGTRADE_DATA(timestamp, symbol, price, quantity, agg_trade_id)

    
    elif type_ == "kline":
        start_ts = convert_milliseconds_to_utc_date_time(int(json_message['k']['t']))
        end_ts = convert_milliseconds_to_utc_date_time(int(json_message['k']['T']))
        symbol = json_message['s']
        open_, high, low, close, volume = float(json_message['k']['o']), float(json_message['k']['h']), float(json_message['k']['l']), float(json_message['k']['c']), float(json_message['k']['v'])
        is_complete = json_message['k']['x']

        return OHLCV_DATA(start_ts, end_ts, symbol, open_, high, low, close, volume, is_complete)

    else:
        raise ValueError("Invalid type_ value: {}".format(type_))

def get_sub_unsub_symbols():
    """
    Retrieve symbols for subscription and unsubscription from a binance.hjson file.

    Function reads the binance.hjson file and returns the symbols to subscribe and unsubscribe to.

    Returns:
    -------
    list of tuples
        A tuple of two lists. The first list contains symbols to subscribe to and the second list contains symbols to unsubscribe from.
    
    Example:
    -------
    (['btcusdt@aggTrade', 'btcusdt@kline_1m'], ['ethusdt@aggTrade', 'ethusdt@kline_1m'])
    """
    sub_set = set()
    unsub_set = set()

    hjson_data, _ = get_s3_config("binance_config", None)
    binance_dict = hjson.loads(hjson_data)

    param_check = lambda x: x.endswith("aggTrade") or x.endswith("kline_1m") or x.endswith("trade")
    
    ##
    for _, value in binance_dict['subscribe'].items():
        
        param_check_ls = list(map(param_check, value))
        if not all(param_check_ls):
            print("Invalid parameter in subscribe list", value)
            raise ValueError("Invalid parameter in subscribe list")
        
        val_set = set(value)
        sub_set.update(val_set)

    for _, value in binance_dict['unsubscribe'].items():

        param_check_ls = list(map(param_check, value))
        if not all(param_check_ls):
            print("Invalid parameter in subscribe list", value)
            raise ValueError("Invalid parameter in subscribe list")

        val_set = set(value)
        unsub_set.update(val_set)
    
    ## SYMBOL MAPPING CHECK
    symbol_mapping_check(sub_set, binance_dict['symbol_mapping'])
    
    return list(sub_set), list(unsub_set), 100000, binance_dict


def symbol_mapping_check(sub_set, symbol_mapping):
    for symbol in sub_set:
        sym_name = symbol.split('@')[0].upper()
        if sym_name not in symbol_mapping:
            raise ValueError(f"Symbol mapping not found for {sym_name}")
        else:
            print(f"Symbol mapping found for {sym_name}")


def get_hist_data(cursor, symbol, st_time, end_time):
    
    query_ = "select * from ohlcv_data where symbol = %s and start_time >= %s and start_time <= %s order by start_time asc"
    cursor.execute(query_, (symbol, st_time, end_time))
    
    data = cursor.fetchall()

    data_dict = {}
    for row in data:
        key_ = (row['start_time'].replace(tzinfo=None), row['symbol'])
        values = (row['start_time'], row['end_time'], row['symbol'], row['open'], row['high'], row['low'], row['close'], row['volume'])
        
        data_dict[key_] = values
    
    ##
    return data_dict


#
@functools.lru_cache(maxsize=2)
def get_events_dict():
    event_key_dict = {value: key for key, value in zmq.__dict__.items() if key.startswith('EVENT_')}
    return event_key_dict
    

def event_monitoring(monitor_socket: zmq.Socket):
        
    try:        
        msg = monitor_socket.recv_multipart()
        event = parse_monitor_message(msg)

        event_dict = get_events_dict()
        event_name = event_dict.get(event['event'], "UNKNOWN")
        
        msg_ = f"{event_name}. Value is: {event['value']}, Address is: {event['endpoint']}"
        configObject.masterlog.get_logger("binance_socket", 'info')(msg_)

    except Exception as e:
        import traceback as tb
        msg_ = f"Exception in event_monitoring: {e}"
        configObject.masterlog.get_logger("binance_socket", 'error')(msg_)
        

###
class DbnInstStatusHandler(InstrumentStatusShmBase):
    """
    A writer-only shared memory class for L2 data, with a metadata row at the front.
    
    Memory Layout:
      0..15 bytes : metadata (num_instruments, num_levels), each as 64-bit int
      16..end     : instrument rows (num_instruments of them)
    """
    def __init__(self, name: str, num_instruments: int, create: bool, force_create: bool, config_object: object, logger_name: str, track: int):
                
        """
        If create=True, we allocate a new shared memory block.
        Otherwise, we attach to an existing block by name and can read the metadata 
        to confirm it matches our expectations.
        """
        # DbnShmSharedFunctions.__init__(self)
        InstrumentStatusShmBase.__init__(self, name=name, create=create, num_instruments=num_instruments, force_create=force_create, config_object=config_object, logger_name=logger_name, track=track)

        self.meta_data_check()
    
        ##
        self.initialize_sym_indx_local_cache()

    def dbn_status_writer(self, symbol: str, timestamp_ns: int, curr_status: int):
        row_data = self.LOCAL_ROWS[symbol]

        ##
        row_data[self.OFF_HALTED_FLAG] = curr_status
        row_data[self.OFF_TIMESTAMP_NS] = timestamp_ns

        ## Updating row version. 
        self.LOCAL_VERSION[symbol] += 1
        ver = self.LOCAL_VERSION[symbol]
        
        row_data[self.OFF_VERSION_START] = ver
        row_data[self.OFF_VERSION_END]   = ver

        ##
        self._write_instrument_row(row_data, symbol)

    ##
    def get_instrument_status(self, symbol: str):
        """
        Return the instrument status fields for the requested symbol,
        reading directly from the shared memory row.

        The row layout is (instrument_id, version_start, halted_flag, timestamp_ns, version_end).
        """
        end_time = time.perf_counter() + READER_DEADLINE
        while True:
            # 1) Calculate row offset for this symbol
            offset = self._row_offset(symbol)

            # 2) Unpack the row from the buffer
            row_data = struct.unpack_from(self.row_format, self.shm.buf, offset)   

            start_ver = row_data[self.OFF_VERSION_START]  # step 1
            end_ver   = row_data[self.OFF_VERSION_END]    # step 3
            
            # read the rest of the row
            instrument_id = row_data[self.OFF_INSTR_ID]
            halted_flag   = row_data[self.OFF_HALTED_FLAG]
            timestamp_ns  = row_data[self.OFF_TIMESTAMP_NS]
            
            if start_ver == end_ver:
                # We read a consistent snapshot
                return (halted_flag, timestamp_ns)

            if time.perf_counter() > end_time:
                return (halted_flag, timestamp_ns)

###
class DbnShmDataHandler(BidAskShmBase):
    """
    A writer-only shared memory class for L2 data, with a metadata row at the front.
    
    Memory Layout:
      0..15 bytes : metadata (num_instruments, num_levels), each as 64-bit int
      16..end     : instrument rows (num_instruments of them)
    """
    def __init__(self, name: str, num_instruments: int, num_levels: int, create: bool, force_create: bool, config_object: object, logger_name: str, track: int, price_exponent: int):
        """
        If create=True, we allocate a new shared memory block.
        Otherwise, we attach to an existing block by name and can read the metadata 
        to confirm it matches our expectations.
        """
        BidAskShmBase.__init__(self, name=name, create=create, num_instruments=num_instruments, num_levels=num_levels, force_create=force_create, config_object=config_object, logger_name=logger_name, track=track)
        self.meta_data_check()

        ##
        self.price_exponent = price_exponent
        self.initialize_sym_indx_local_cache()        

    ############################################################################
    # Public partial update methods (writer-only)
    ############################################################################
    def update_bid_level(self, symbol: str, level_idx: int, new_price: int, new_size: int, row_timestamp: int, dump: bool = False):
        row_data = self.LOCAL_ROWS[symbol]
        price_off = self.OFF_BIDS + self.num_ba_fields_per_level*level_idx
        size_off  = price_off + 1
        row_data[price_off] = new_price
        row_data[size_off]  = new_size

        self.LOCAL_VERSION[symbol] += 1
        ver = self.LOCAL_VERSION[symbol]
        
        row_data[self.OFF_VERSION_START] = ver
        row_data[self.OFF_VERSION_END]   = ver
        row_data[self.OFF_ROW_TIMESTAMP] = row_timestamp

        if dump:
            self._write_instrument_row(row_data, symbol)
    
    def update_ask_level(self, symbol: str, level_idx: int, new_price: int, new_size: int, row_timestamp: int, dump: bool = False):
        if new_price > MAX_INT64_VALUE:
            msg_ = f" Update Ask: {symbol}: price {new_price} > max int64 value {MAX_INT64_VALUE}"
            self.config_object.masterlog.get_logger("shm_dbn_error", 'info')(msg_)
            return

        ##
        row_data = self.LOCAL_ROWS[symbol]
        price_off = self.OFF_ASKS + self.num_ba_fields_per_level*level_idx
        size_off  = price_off + 1
        row_data[price_off] = new_price
        row_data[size_off]  = new_size

        self.LOCAL_VERSION[symbol] += 1
        ver = self.LOCAL_VERSION[symbol]
        
        row_data[self.OFF_VERSION_START] = ver
        row_data[self.OFF_VERSION_END]   = ver
        row_data[self.OFF_ROW_TIMESTAMP] = row_timestamp

        if dump:
            self._write_instrument_row(row_data, symbol)
    
    def update_ltp(self, symbol: str, ltp_price: float, ltp_size: float, row_timestamp: int, dump: bool = False):
        if ltp_price > MAX_INT64_VALUE:
            msg_ = f" LTP: {symbol}: ltp price {ltp_price} > max int64 value {MAX_INT64_VALUE}"
            self.config_object.masterlog.get_logger("shm_dbn_error", 'info')(msg_)
            return

        row_data = self.LOCAL_ROWS[symbol]
        row_data[self.OFF_LTP_PRICE] = scale_data(ltp_price, abs(self.price_exponent))
        row_data[self.OFF_LTP_SIZE]  = int(ltp_size)
        row_data[self.OFF_ROW_TIMESTAMP] = row_timestamp

        self.LOCAL_VERSION[symbol] += 1
        ver = self.LOCAL_VERSION[symbol]
        
        row_data[self.OFF_VERSION_START] = ver
        row_data[self.OFF_VERSION_END]   = ver

        if dump:
            self._write_instrument_row(row_data, symbol)
    
    def update_bid_asks(self, symbol, row_timestamp, *tuple_args, dump: bool = False):
        row_data = self.LOCAL_ROWS[symbol]

        for ba, level, price, size, cnt in tuple_args:
            if price > MAX_INT64_VALUE:
                msg_ = f" Update Bid/Ask: {ba} {symbol}: price {price} > max int64 value {MAX_INT64_VALUE}"
                self.config_object.masterlog.get_logger("shm_dbn_error", 'info')(msg_)
                return

            if ba == 0:
                price_off = self.OFF_BIDS + self.num_ba_fields_per_level*level
                size_off  = price_off + 1
                cnt_off   = size_off + 1

                row_data[price_off] = price
                row_data[size_off]  = size
                row_data[cnt_off]   = cnt
            
            elif ba == 1:
                price_off = self.OFF_ASKS + self.num_ba_fields_per_level*level
                size_off  = price_off + 1
                cnt_off   = size_off + 1

                row_data[price_off] = price
                row_data[size_off]  = size
                row_data[cnt_off]   = cnt
        
        ##
        row_data[self.OFF_ROW_TIMESTAMP] = row_timestamp

        self.LOCAL_VERSION[symbol] += 1
        ver = self.LOCAL_VERSION[symbol]
        
        row_data[self.OFF_VERSION_START] = ver
        row_data[self.OFF_VERSION_END]   = ver

        if dump:
            self._write_instrument_row(row_data, symbol)        

    
    def dbn_mbp_1(self, symbol: str, msg, dump: bool = True, ts_: int = 0):
        if ts_ > MAX_INT64_VALUE:
            msg_ = f" DBN MBP: {symbol}: timestamp {ts_} > max int64 value {MAX_INT64_VALUE}"
            self.config_object.masterlog.get_logger("shm_dbn_error", 'info')(msg_)
            return

        if msg.action == "T" or msg.action == "F":
            self.update_ltp(symbol, msg.price, msg.size, ts_, dump=False)

        ##
        # if msg.flags and dbn_flags_check(msg.flags):
        #     return 
        
        bid_price, bid_size, bid_count = msg.levels[0].bid_px, msg.levels[0].bid_sz, msg.levels[0].bid_ct
        ask_price, ask_size, ask_count = msg.levels[0].ask_px, msg.levels[0].ask_sz, msg.levels[0].ask_ct

        self.update_bid_asks(symbol, ts_, (0, 0, bid_price, bid_size, bid_count), (1, 0, ask_price, ask_size, ask_count), dump=dump)

    def dbn_bbo_1(self, symbol: str, msg, dump: bool = True, ts_: int = 0):  
        if ts_ > MAX_INT64_VALUE:
            msg_ = f" DBN BBO: {symbol}: timestamp {ts_} > max int64 value {MAX_INT64_VALUE}"
            self.config_object.masterlog.get_logger("shm_dbn_error", 'info')(msg_)
            return

        bid_price, bid_size, bid_count = msg.levels[0].bid_px, msg.levels[0].bid_sz, msg.levels[0].bid_ct
        ask_price, ask_size, ask_count = msg.levels[0].ask_px, msg.levels[0].ask_sz, msg.levels[0].ask_ct

        self.update_bid_asks(symbol, ts_, (0, 0, bid_price, bid_size, bid_count), (1, 0, ask_price, ask_size, ask_count), dump=dump)

    ##
    def get_bid_ask_snapshot(self, symbol: str):
        """
        Read a single instrument's bid/ask row from shared memory as a consistent snapshot.
        Returns a named tuple with:
          instrument_id,
          version,
          row_timestamp,
          ltp_price,
          ltp_size,
          bids (list of (price, size, count) tuples),
          asks (list of (price, size, count) tuples).
        """
        end_time = time.perf_counter() + READER_DEADLINE
        while True:
            # 1) Compute byte offset for this instrument
            offset = self._row_offset(symbol)

            ##
            idx1 = self._front_idx()
            buf  = self.buf0 if idx1 == 0 else self.buf1

            # 2) Read the entire row from shared memory
            row_data = struct.unpack_from(self.row_format, buf, offset)

            # 3) Check if the row is consistent
            start_ver = row_data[self.OFF_VERSION_START]
            end_ver   = row_data[self.OFF_VERSION_END]

            # We have a consistent snapshot; parse out each portion.
            instrument_id = row_data[self.OFF_INSTR_ID]
            ltp_price     = row_data[self.OFF_LTP_PRICE]
            ltp_size      = row_data[self.OFF_LTP_SIZE]
            row_timestamp = row_data[self.OFF_ROW_TIMESTAMP]

            # 4) Gather bids
            bids = []
            for i in range(self.num_levels):
                price_off = self.OFF_BIDS + i * self.num_ba_fields_per_level
                price     = row_data[price_off]
                size      = row_data[price_off + 1]
                count     = row_data[price_off + 2]
                bids.append((price, size, count))

            # 5) Gather asks
            asks = []
            for i in range(self.num_levels):
                price_off = self.OFF_ASKS + i * self.num_ba_fields_per_level
                price     = row_data[price_off]
                size      = row_data[price_off + 1]
                count     = row_data[price_off + 2]
                asks.append((price, size, count))

            # 6) Return as a named tuple
            snapshot =  BidAskSnapshot(
                instrument_id=instrument_id,
                version=start_ver,  # same as end_ver if consistent
                row_timestamp=row_timestamp,
                ltp_price=ltp_price,
                ltp_size=ltp_size,
                bids=bids,
                asks=asks,
            )

            if start_ver == end_ver and start_ver != 0:
                return snapshot

            if time.perf_counter() > end_time:
                return snapshot
            
    
    def get_ltp_snapshot(self, symbol: str):
        """
        Read a single instrument's LTP row from shared memory as a consistent snapshot.
        Returns a named tuple with:
          instrument_id,
          version,
          row_timestamp,
          ltp_price,
          ltp_size.
        """

        end_time = time.perf_counter() + READER_DEADLINE
        while True:
            # 1) Compute byte offset for this instrument
            offset = self._row_offset(symbol)

            ##
            idx1 = self._front_idx()
            buf  = self.buf0 if idx1 == 0 else self.buf1

            # 2) Read the entire row from shared memory
            row_data = struct.unpack_from(self.row_format, buf, offset)

            # 3) Check if the row is consistent
            start_ver = row_data[self.OFF_VERSION_START]
            end_ver   = row_data[self.OFF_VERSION_END]
            # We have a consistent snapshot; parse out each portion.
            instrument_id = row_data[self.OFF_INSTR_ID]
            ltp_price     = row_data[self.OFF_LTP_PRICE]
            ltp_size      = row_data[self.OFF_LTP_SIZE]
            row_timestamp = row_data[self.OFF_ROW_TIMESTAMP]

            # 4) Return as a named tuple
            ltp_snapshot = LtpSnapshot(
                instrument_id=instrument_id,
                version=start_ver,  # same as end_ver if consistent
                row_timestamp=row_timestamp,
                ltp_price=ltp_price,
                ltp_size=ltp_size,
            )

            if start_ver == end_ver and start_ver != 0:
                return ltp_snapshot
            
            if time.perf_counter() > end_time:
                return ltp_snapshot
    
    def descale_price(self, price: int):
        return descale_data(price, abs(self.price_exponent))


class InstAtrSnapshotHandler(InstrumentAtrSnapshotShmBase):
    """
    Not being used at the moment. But for future reference.

    A writer-only shared memory class for L2 data, with a metadata row at the front.

    Memory Layout:
      0..15 bytes : metadata (num_instruments, num_levels), each as 64-bit int
      16..end     : instrument rows (num_instruments of them)
    """
    def __init__(self, name: str, num_instruments: int, create: bool, force_create: bool, config_object: object, logger_name: str, track: int, price_exponent: int = 9):

        """
        If create=True, we allocate a new shared memory block.
        Otherwise, we attach to an existing block by name and can read the metadata
        to confirm it matches our expectations.
        """
        InstrumentAtrSnapshotShmBase.__init__(self, name=name, create=create, num_instruments=num_instruments, force_create=force_create, config_object=config_object, logger_name=logger_name, track=track)

        self.meta_data_check()
        self.price_exponent = price_exponent

        ##
        self.initialize_sym_indx_local_cache()

    def dbn_atr_writer(self, symbol: str, atr: float, timestamp_ns: int, dump: bool = True):
        row_data = self.LOCAL_ROWS[symbol]

        atr_int = scale_data(atr, abs(self.price_exponent))

        ## Clip ATR int to a int32 min-max range
        if atr_int < -2147483646:
            atr_int = -2147483640
        elif atr_int > 2147483646:
            atr_int = 2147483645

        ##
        row_data[self.OFF_ATR_INT] = atr_int
        row_data[self.OFF_TIMESTAMP_NS] = timestamp_ns

        ## Updating row version.
        self.LOCAL_VERSION[symbol] += 1
        ver = self.LOCAL_VERSION[symbol]

        row_data[self.OFF_VERSION_START] = ver
        row_data[self.OFF_VERSION_END]   = ver

        if dump:
            self._write_instrument_row(row_data, symbol)

    ##
    def get_atr(self, symbol: str):
        """
        Return the instrument status fields for the requested symbol,
        reading directly from the shared memory row.

        The row layout is (instrument_id, version_start, halted_flag, timestamp_ns, version_end).
        """
        for _ in range(100):
            # 1) Calculate row offset for this symbol
            offset = self._row_offset(symbol)

            # 2) Unpack the row from the buffer
            row_data = struct.unpack_from(self.row_format, self.shm.buf, offset)

            start_ver = row_data[self.OFF_VERSION_START]  # step 1
            end_ver   = row_data[self.OFF_VERSION_END]    # step 3

            # read the rest of the row
            # instrument_id = row_data[self.OFF_INSTR_ID]
            atr_int   = row_data[self.OFF_ATR_INT]
            timestamp_ns  = row_data[self.OFF_TIMESTAMP_NS]

            ##
            atr_float = atr_int * (10 ** -abs(self.price_exponent))
            if start_ver == end_ver:
                # We read a consistent snapshot
                return (atr_float, timestamp_ns)

        ##
        return (atr_float, timestamp_ns)


