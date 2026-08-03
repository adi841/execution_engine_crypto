
import pandas as pd
import numpy as np


import argparse

parser = argparse.ArgumentParser(description='Process symbols.')
parser.add_argument('--asset1', type=str, default="data", help='data directory', required=True)
parser.add_argument('--asset2', type=str, default="data", help='data directory', required=True)
parser.add_argument('--tradefile', type=str, default="data", help='data directory', required=True)

args = parser.parse_args()

##
# asset_ls = ["ES", "RTY", "NQ", "YM", "PA", "PL", "GC", "SI", "6B", "6C", "6E", "6J"]
asset_ls = [args.asset1, args.asset2]

##
ohlcv_dict = {}
bbo_dict = {}
ohlcv_dict_10s = {}

for asset in asset_ls:
    print(f"Loading {asset} data")
    ohlcv_dict[asset] = pd.read_parquet(f"/home/ibispadmin/execution_engine/data/databento/processed_data/{asset}_ohlcv-1min.parquet")
    ohlcv_dict[asset].index = ohlcv_dict[asset].index.tz_localize(None)
    ohlcv_dict[asset] = ohlcv_dict[asset].sort_index()
    
    bbo_dict[asset] = pd.read_parquet(f"/home/ibispadmin/execution_engine/data/databento/processed_data/{asset}_bbo-10s.parquet")
    bbo_dict[asset].index = bbo_dict[asset].index.tz_localize(None)
    bbo_dict[asset] = bbo_dict[asset].sort_index()

    ohlcv_dict_10s[asset] = pd.read_parquet(f"/home/ibispadmin/execution_engine/data/databento/processed_data/{asset}_ohlcv-10s.parquet")
    ohlcv_dict_10s[asset].index = ohlcv_dict_10s[asset].index.tz_localize(None)
    ohlcv_dict_10s[asset] = ohlcv_dict_10s[asset].sort_index()


#####
def close_price(ts, asset, ffill=False):
    try:
        if not ffill:
            return ohlcv_dict[asset].loc[ts, "close"]
    
        else:
            st_ts = ts - pd.Timedelta("10min")
            return ohlcv_dict[asset].loc[st_ts:ts, "close"].dropna().iloc[-1]

    except Exception as e:
        print(f"Error in get_ohlcv: {e}", ts, asset, "close")
        return np.nan    


###
def get_ba_ask(ts, asset, dir, second):
    try:
        second_ts = int(second) - 10
        end_ts = ts + pd.Timedelta(f"{second_ts}s") + pd.Timedelta("1min")
        st_ts = end_ts - pd.Timedelta("5min")

        ##
        bbo_df = bbo_dict[asset].loc[st_ts:end_ts].dropna().sort_index()
        if dir == 1:
            return bbo_df['ask_px_00'].iloc[-1]

        elif dir == -1:
            return bbo_df['bid_px_00'].iloc[-1]
        
        else:
            raise ValueError("Invalid direction")

    except Exception as e:
        print(f"Error in get_ba_ask: {e}", ts, asset, dir, second, bbo_df)
        return np.nan



##
def get_ohlcv_i(ts, asset, col, i):
    try:
        st_ts = ts.floor("min")
        end_ts = st_ts + pd.Timedelta(f"{i}s") - pd.Timedelta("10sec")

        if col in ["close", "open"]:
            return ohlcv_dict_10s[asset].loc[st_ts:end_ts, col].dropna().iloc[-1]
        
        elif col in ["high"]:
            return ohlcv_dict_10s[asset].loc[st_ts:end_ts, col].max()
        
        elif col in ["low"]:
            return ohlcv_dict_10s[asset].loc[st_ts:end_ts, col].min()
        
        else:
            import ipdb; ipdb.set_trace()
            a = 1

    except Exception as e:
        print(f"Error in get_ohlcv_10s: {e}", ts, asset, col)
        return np.nan
    

def get_entry_price(signal_close_col, signal_ba_col, high_col, low_col):
    if high_col >= signal_close_col >= low_col:
        return signal_close_col
    
    else:
        return signal_ba_col


#####
df = pd.read_csv(args.tradefile, index_col=0)
df.index = pd.to_datetime(df.index, format="%Y-%m-%d %H:%M:%S")
# df.index = pd.to_datetime(df.index, format="%d/%m/%Y %H:%M")
# import ipdb; ipdb.set_trace()

#######
asset1 = args.asset1
asset2 = args.asset2

df[f"actual_close_{asset1}"] = df.index.map(lambda x: close_price(x, asset1, ffill=True))
df[f"actual_close_{asset2}"] = df.index.map(lambda x: close_price(x, asset2, ffill=True))

df[f"actual_close_{asset1}_t1"] = df.index.map(lambda x: close_price((x+pd.Timedelta("1min")), asset1, ffill=True))
df[f"actual_close_{asset2}_t1"] = df.index.map(lambda x: close_price((x+pd.Timedelta("1min")), asset2, ffill=True))

for i in range(10, 60, 10):
    print(i)
    df[f"ba_{asset1}_{i}s"] = df.apply(lambda x: get_ba_ask(x.name, asset1, x[f'{asset1}_signal'], i), axis=1)
    df[f"ba_{asset2}_{i}s"] = df.apply(lambda x: get_ba_ask(x.name, asset2, x[f'{asset2}_signal'], i), axis=1)

    ##
    # df[f"actual_open_{asset1}_{i}s"] = df.index.map(lambda x: get_ohlcv_i((x+pd.Timedelta("1min")), asset1, "open", i))
    # df[f"actual_open_{asset2}_{i}s"] = df.index.map(lambda x: get_ohlcv_i((x+pd.Timedelta("1min")), asset2, "open", i))

    df[f"actual_high_{asset1}_{i}s"] = df.index.map(lambda x: get_ohlcv_i((x+pd.Timedelta("1min")), asset1, "high", i))
    df[f"actual_high_{asset2}_{i}s"] = df.index.map(lambda x: get_ohlcv_i((x+pd.Timedelta("1min")), asset2, "high", i))

    df[f"actual_low_{asset1}_{i}s"] = df.index.map(lambda x: get_ohlcv_i((x+pd.Timedelta("1min")), asset1, "low", i))
    df[f"actual_low_{asset2}_{i}s"] = df.index.map(lambda x: get_ohlcv_i((x+pd.Timedelta("1min")), asset2, "low", i))


    df[f"actual_close_{asset1}_{i}s"] = df.index.map(lambda x: get_ohlcv_i((x+pd.Timedelta("1min")), asset1, "close", i))
    df[f"actual_close_{asset2}_{i}s"] = df.index.map(lambda x: get_ohlcv_i((x+pd.Timedelta("1min")), asset2, "close", i))

    ## SLIP ANALYSIS
    df[f"entry_price_{asset1}_{i}s"] = df.apply(lambda x: get_entry_price(x[f'actual_close_{asset1}'], x[f"ba_{asset1}_{i}s"], x[f"actual_high_{asset1}_{i}s"], x[f"actual_low_{asset1}_{i}s"]), axis=1)
    df[f"entry_price_{asset2}_{i}s"] = df.apply(lambda x: get_entry_price(x[f'actual_close_{asset2}'], x[f"ba_{asset2}_{i}s"], x[f"actual_high_{asset2}_{i}s"], x[f"actual_low_{asset2}_{i}s"]), axis=1)

    ##
    df[f"slip_{asset1}_{i}s"] = ((df[f"entry_price_{asset1}_{i}s"] - df[f'actual_close_{asset1}'])/df[f'actual_close_{asset1}']) * df[f"{asset1}_signal"]
    df[f"slip_{asset2}_{i}s"] = ((df[f"entry_price_{asset2}_{i}s"] - df[f'actual_close_{asset2}'])/df[f'actual_close_{asset2}']) * df[f"{asset2}_signal"]

##
df.to_csv(f"{args.asset1}_{args.asset2}_slip_analysis_dnb.csv")

