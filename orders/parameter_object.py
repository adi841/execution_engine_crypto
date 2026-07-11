import datetime as dt
from config import configObject
from shared_codes.utils.dataclass_utils import StrategyType
class base_cr_params(object):
    
    def __init__(self, trading_model, order_type, aggression, post_only, max_timeout, max_mvnt):
        self.trading_model = trading_model
        self.order_type = order_type
        self.post_only = post_only
        self.max_timeout = max_timeout
        self.max_mvnt = max_mvnt
        self.aggression = aggression

class init_execution_cr_params(base_cr_params):
    
    def __init__(self, trading_model, order_type, aggression, post_only, max_timeout, max_mvnt, num_order_split, limit_price, update_limit_price_frequency=None):
        super().__init__(trading_model, order_type, aggression, post_only, max_timeout, max_mvnt)
        self.num_order_split = num_order_split
        self.update_limit_price_frequency = update_limit_price_frequency
        self.limit_price = limit_price
        self.next_update_time: dt.datetime = None if not self.update_limit_price_frequency else dt.datetime.utcnow().replace(second=0, microsecond=0) + dt.timedelta(seconds=self.update_limit_price_frequency)
        self.post_init()
        
    def update_next_update_time(self):
        if self.update_limit_price_frequency is not None and self.update_limit_price_frequency > 0:
            self.next_update_time : dt.datetime = dt.datetime.utcnow().replace(second=0, microsecond=0) + dt.timedelta(seconds=self.update_limit_price_frequency)
    
    def post_init(self):
        msg_ = 'Setting Up INIT EXEC PARAMS: order_type: {}, aggression: {}, post_only: {}, max_timeout: {}, num_order_split: {}, max_mvnt: {}, update_limit_price_frequency: {}, limit_price: {}'.format(self.order_type, self.aggression, self.post_only, self.max_timeout, self.num_order_split, self.max_mvnt, self.update_limit_price_frequency, self.limit_price)
        configObject.masterlog.get_logger(self.trading_model, "info")(msg_)
        
    
class pft_take_cr_params(base_cr_params):
    
    def __init__(self, trading_model, order_type, aggression, post_only, max_timeout, max_mvnt, pft_take):
        super().__init__(trading_model, order_type, aggression, post_only, max_timeout, max_mvnt)
        self.pft_take = pft_take
        self.post_init()
        
    def post_init(self):
        msg_ = 'Setting Up PFT EXEC PARAMS: order_type: {}, aggression: {}, post_only: {}, max_timeout: {}, max_mvnt: {}, pft_take: {}'.format(self.order_type, self.aggression, self.post_only, self.max_timeout, self.max_mvnt, self.pft_take)
        configObject.masterlog.get_logger(self.trading_model, "info")(msg_)


class stop_loss_cr_params(base_cr_params):
    
    def __init__(self, trading_model, order_type, aggression, post_only, max_timeout, max_mvnt, stop_loss):
        super().__init__(trading_model, order_type, aggression, post_only, max_timeout, max_mvnt)
        self.stop_loss = stop_loss
        self.post_init()
        
    def post_init(self):
        msg_ = 'Setting Up STOP LOSS EXEC PARAMS: order_type: {}, aggression: {}, post_only: {}, max_timeout: {}, max_mvnt: {}, stop_loss: {}'.format(self.order_type, self.aggression, self.post_only, self.max_timeout, self.max_mvnt, self.stop_loss)
        configObject.masterlog.get_logger(self.trading_model, "info")(msg_)



###
class base_phalguna_mangal_params(object):
    
    def __init__(self, trading_model, max_timeout, max_mvnt, order_type):
        self.trading_model = trading_model
        self.max_timeout = max_timeout
        self.max_mvnt = max_mvnt
        self.order_type = order_type
        
class init_execution_phalguna_mangal_params(base_phalguna_mangal_params):

    def __init__(self, trading_model, max_timeout, max_mvnt, order_type, interval_sec=None, duration=None, limit_price_type=None, limit_ticks_away=None, limit_bps_away=None, chunk_seconds=None, 
                 aggression=None, max_timeout_order_update_interval=None, max_timeout_end_duration=None, init_update_interval=None, leg1_aggression=None, leg2_aggression=None, hit_market=None):
        super().__init__(trading_model, max_timeout, max_mvnt, order_type)
        self.interval_sec = interval_sec
        self.duration = duration
        self.limit_price_type = limit_price_type
        self.limit_ticks_away = limit_ticks_away
        self.limit_bps_away = limit_bps_away
        self.chunk_seconds = chunk_seconds
        self.aggression = aggression
        self.max_timeout_order_update_interval = max_timeout_order_update_interval
        self.max_timeout_end_duration = max_timeout_end_duration
        self.init_update_interval = init_update_interval
        self.leg1_aggression = leg1_aggression
        self.leg2_aggression = leg2_aggression
        self.hit_market = hit_market
        self.post_init()
        
        try:
            ALLOWED_ORDER_TYPES = {
                "market_order",
                "twap_order",
                "time_duration_ticks_away",
                "time_duration_bps_away",
                "limit_order_bps_away",
                "limit_order_ticks_away",
                "custom_execution_1",
                "pairs_init_exec_1", 
                "pairs_stop_loss_1", 
                "pairs_pft_take_1"
            }

            if order_type not in ALLOWED_ORDER_TYPES:
                    allowed = ", ".join(sorted(ALLOWED_ORDER_TYPES))
                    raise ValueError(f"Invalid order_type {order_type!r}. Must be one of: {allowed}")
            
            if interval_sec is None and order_type == "twap_order":
                msg_ = f'TWAP ORDER REQUIRES INTERVAL_SEC: {interval_sec}'
                configObject.masterlog.get_logger(self.trading_model, "critical")(msg_)
                raise Exception(msg_)

            if order_type in ["custom_execution_1", "pairs_init_exec_1", "pairs_stop_loss_1", "pairs_pft_take_1"]:
                if chunk_seconds is None:
                    msg_ = f'custom_execution_1 ORDER REQUIRES CHUNK_SECONDS: {chunk_seconds}'
                    configObject.masterlog.get_logger(self.trading_model, "critical")(msg_)
                    raise Exception(msg_)
                
                if max_timeout_order_update_interval is None:
                    msg_ = f'custom_execution_1 ORDER REQUIRES MAX_TIMEOUT_ORDER_UPDATE_INTERVAL: {max_timeout_order_update_interval}'
                    configObject.masterlog.get_logger(self.trading_model, "critical")(msg_)
                    raise Exception(msg_)

                if max_timeout_end_duration is None:
                    msg_ = f'custom_execution_1 ORDER REQUIRES MAX_TIMEOUT_END_DURATION: {max_timeout_end_duration}'
                    configObject.masterlog.get_logger(self.trading_model, "critical")(msg_)
                    raise Exception(msg_)
            
            if order_type == "custom_execution_1":
                if aggression is None:
                    msg_ = f'custom_execution_1 ORDER REQUIRES AGGRESSION: {aggression}'
                    configObject.masterlog.get_logger(self.trading_model, "critical")(msg_)
                    raise Exception(msg_)
            
            elif order_type == "pairs_init_exec_1":
                if leg1_aggression is None or leg2_aggression is None:
                    msg_ = f'pairs_init_exec_1 ORDER REQUIRES LEG1_AGGRESSION: {leg1_aggression}, LEG2_AGGRESSION: {leg2_aggression}'
                    configObject.masterlog.get_logger(self.trading_model, "critical")(msg_)
                    raise Exception(msg_)
            
            if order_type == "time_duration_ticks_away":
                if interval_sec is None or duration is None or limit_price_type is None or limit_ticks_away is None:
                    msg_ = f"time_duration_ticks_away ORDER REQUIRES INTERVAL_SEC: {interval_sec}, DURATION: {duration}, LIMIT_PRICE_TYPE: {limit_price_type}, LIMIT_TICKS_AWAY: {limit_ticks_away}"
                    configObject.masterlog.get_logger(self.trading_model, "critical")(msg_)
                    raise Exception(msg_)
            
            elif order_type == "time_duration_bps_away":
                if interval_sec is None or duration is None or limit_price_type is None or limit_bps_away is None:
                    msg_ = f'time_duration_bps_away ORDER REQUIRES INTERVAL_SEC: {interval_sec}, DURATION: {duration}, LIMIT_PRICE_TYPE: {limit_price_type}, LIMIT_BPS_AWAY: {limit_bps_away}'
                    configObject.masterlog.get_logger(self.trading_model, "critical")(msg_)
                    raise Exception(msg_)
            
            elif order_type == "limit_order_bps_away":
                if limit_bps_away is None or hit_market is None:
                    msg_ = f"limit_order_bps_away ORDER REQUIRES LIMIT_BPS_AWAY: {limit_bps_away} HIT_MARKET: {hit_market}"
                    configObject.masterlog.get_logger(self.trading_model, "critical")(msg_)
                    raise Exception(msg_)
            
            elif order_type == "limit_order_ticks_away":
                if limit_ticks_away is None or hit_market is None:
                    msg_ = f'limit_order_ticks_away ORDER REQUIRES LIMIT_TICKS_AWAY: {limit_ticks_away} HIT_MARKET: {hit_market}'
                    configObject.masterlog.get_logger(self.trading_model, "critical")(msg_)
                    raise Exception(msg_)

        except Exception as e:
            input_params = locals()
            msg_ = 'INPUT PARAMS NOT CORRECT: {}'.format(str(input_params))
            configObject.masterlog.get_logger(self.trading_model, "critical")(msg_)
            raise e

    def post_init(self):
        msg_ = "Setting Up INIT EXEC PARAMS:\n"
        msg_ += f"  order_type: {self.order_type},\n"
        msg_ += f"  max_timeout: {self.max_timeout},\n"
        msg_ += f"  max_mvnt: {self.max_mvnt},\n"
        msg_ += f"  interval_sec: {self.interval_sec},\n"
        msg_ += f"  duration: {self.duration},\n"
        msg_ += f"  limit_price_type: {self.limit_price_type},\n"
        msg_ += f"  limit_ticks_away: {self.limit_ticks_away},\n"
        msg_ += f"  limit_bps_away: {self.limit_bps_away},\n"
        msg_ += f"  chunk_seconds: {self.chunk_seconds},\n"
        msg_ += f"  aggression: {self.aggression},\n"
        msg_ += f"  max_timeout_order_update_interval: {self.max_timeout_order_update_interval},\n"
        msg_ += f"  max_timeout_end_duration: {self.max_timeout_end_duration}"
        msg_ += f"  init_update_interval: {self.init_update_interval},\n"
        msg_ += f"  leg1_aggression: {self.leg1_aggression},\n"
        msg_ += f"  leg2_aggression: {self.leg2_aggression},\n"
        msg_ += f"  hit_market: {self.hit_market},\n"
        configObject.masterlog.get_logger(self.trading_model, "info")(msg_)
        

class pft_take_phalguna_mangal_params(base_phalguna_mangal_params):
        
        def __init__(self, trading_model, max_timeout, max_mvnt, order_type, pft_take, strategy_type: StrategyType, init_update_interval=None, chunk_seconds=None,
                      max_timeout_order_update_interval=None, max_timeout_end_duration=None, leg1_aggression=None, leg2_aggression=None):
            super().__init__(trading_model, max_timeout, max_mvnt, order_type)
            self.pft_take = pft_take
            self.strategy_type = strategy_type
            self.init_update_interval = init_update_interval
            self.chunk_seconds = chunk_seconds
            self.max_timeout_order_update_interval = max_timeout_order_update_interval
            self.max_timeout_end_duration = max_timeout_end_duration
            self.leg1_aggression = leg1_aggression
            self.leg2_aggression = leg2_aggression
            self.post_init()
            
        def post_init(self):
            msg_ = 'Setting Up PFT EXEC PARAMS: order_type: {}, max_timeout: {}, max_mvnt: {}, pft_take: {}'.format(self.order_type, self.max_timeout, self.max_mvnt, self.pft_take)
            msg_ += f"  init_update_interval: {self.init_update_interval},\n"
            msg_ += f"  chunk_seconds: {self.chunk_seconds},\n"
            msg_ += f"  max_timeout_order_update_interval: {self.max_timeout_order_update_interval},\n"
            msg_ += f"  max_timeout_end_duration: {self.max_timeout_end_duration},\n"
            msg_ += f"  leg1_aggression: {self.leg1_aggression},\n"
            msg_ += f"  leg2_aggression: {self.leg2_aggression},\n"
            configObject.masterlog.get_logger(self.trading_model, "info")(msg_)
            

class stop_loss_phalguna_mangal_params(base_phalguna_mangal_params):
        
        def __init__(self, trading_model, max_timeout, max_mvnt, order_type, stop_loss, strategy_type: StrategyType, init_update_interval=None, chunk_seconds=None,
                      max_timeout_order_update_interval=None, max_timeout_end_duration=None, leg1_aggression=None, leg2_aggression=None):
            super().__init__(trading_model, max_timeout, max_mvnt, order_type)
            self.stop_loss = stop_loss
            self.strategy_type = strategy_type
            self.init_update_interval = init_update_interval
            self.chunk_seconds = chunk_seconds
            self.max_timeout_order_update_interval = max_timeout_order_update_interval
            self.max_timeout_end_duration = max_timeout_end_duration
            self.leg1_aggression = leg1_aggression
            self.leg2_aggression = leg2_aggression
            self.post_init()
            
        def post_init(self):
            msg_ = 'Setting Up STOP LOSS EXEC PARAMS: order_type: {}, max_timeout: {}, max_mvnt: {}, stop_loss: {}'.format(self.order_type, self.max_timeout, self.max_mvnt, self.stop_loss)
            msg_ += f"  init_update_interval: {self.init_update_interval},\n"
            msg_ += f"  chunk_seconds: {self.chunk_seconds},\n"
            msg_ += f"  max_timeout_order_update_interval: {self.max_timeout_order_update_interval},\n"
            msg_ += f"  max_timeout_end_duration: {self.max_timeout_end_duration},\n"
            msg_ += f"  leg1_aggression: {self.leg1_aggression},\n"
            msg_ += f"  leg2_aggression: {self.leg2_aggression},\n"
            configObject.masterlog.get_logger(self.trading_model, "info")(msg_)
    

##### CHAITRA SOM #####
class base_chaitra_som_params(object):    
    def __init__(self, trading_model, order_name, order_type):
        self.trading_model = trading_model
        self.order_name = order_name
        self.order_type = order_type

class init_execution_chaitra_som_params(base_chaitra_som_params):
    def __init__(self, trading_model, order_name, order_type):
        super().__init__(trading_model, order_name, order_type)
        self.order_name = order_name
        self.order_type = order_type

    def post_init(self):
        msg_ = 'Setting Up INIT EXEC PARAMS: order_name: {}, order_type: {}'.format(self.order_name, self.order_type)
        configObject.masterlog.get_logger(self.trading_model, "info")(msg_)


class pft_take_chaitra_som_params(base_chaitra_som_params):
    def __init__(self, trading_model, order_name, order_type):
        super().__init__(trading_model, order_name, order_type)
        self.order_name = order_name
        self.order_type = order_type

    def post_init(self):
        msg_ = 'Setting Up PFT EXEC PARAMS: order_name: {}, order_type: {}'.format(self.order_name, self.order_type)
        configObject.masterlog.get_logger(self.trading_model, "info")(msg_)


class stop_loss_chaitra_som_params(base_chaitra_som_params):
    def __init__(self, trading_model, order_name, order_type):
        super().__init__(trading_model, order_name, order_type)
        self.order_name = order_name
        self.order_type = order_type

    def post_init(self):
        msg_ = 'Setting Up STOP LOSS EXEC PARAMS: order_name: {}, order_type: {}'.format(self.order_name, self.order_type)
        configObject.masterlog.get_logger(self.trading_model, "info")(msg_)

##### VAISAKHA SOM #####
class base_vaisakha_som_params(object):    
    def __init__(self, trading_model, order_name, order_type):
        self.trading_model = trading_model
        self.order_name = order_name
        self.order_type = order_type

class init_execution_vaisakha_som_params(base_vaisakha_som_params):
    def __init__(self, trading_model, order_name, order_type):
        super().__init__(trading_model, order_name, order_type)
        self.order_name = order_name
        self.order_type = order_type

    def post_init(self):
        msg_ = 'Setting Up INIT EXEC PARAMS: order_name: {}, order_type: {}'.format(self.order_name, self.order_type)
        configObject.masterlog.get_logger(self.trading_model, "info")(msg_)


class pft_take_vaisakha_som_params(base_vaisakha_som_params):
    def __init__(self, trading_model, order_name, order_type):
        super().__init__(trading_model, order_name, order_type)
        self.order_name = order_name
        self.order_type = order_type

    def post_init(self):
        msg_ = 'Setting Up PFT EXEC PARAMS: order_name: {}, order_type: {}'.format(self.order_name, self.order_type)
        configObject.masterlog.get_logger(self.trading_model, "info")(msg_)


class stop_loss_vaisakha_som_params(base_vaisakha_som_params):
    def __init__(self, trading_model, order_name, order_type):
        super().__init__(trading_model, order_name, order_type)
        self.order_name = order_name
        self.order_type = order_type

    def post_init(self):
        msg_ = 'Setting Up STOP LOSS EXEC PARAMS: order_name: {}, order_type: {}'.format(self.order_name, self.order_type)
        configObject.masterlog.get_logger(self.trading_model, "info")(msg_)


