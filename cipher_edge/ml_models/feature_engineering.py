import pandas as pd
import numpy as np
from typing import Optional, List

from cipher_edge.app_logger import get_logger

logger = get_logger(__name__)

def add_lag_features(df: pd.DataFrame, lags: List[int] = [1, 2, 3, 5, 10, 20]) -> pd.DataFrame:
    """Adds lag features for returns."""
    for lag in lags:
        df[f'log_return_lag_{lag}'] = np.log(df['close'] / df['close'].shift(lag))
        df[f'close_change_lag_{lag}'] = df['close'].pct_change(lag)
    return df

def add_rolling_window_features(df: pd.DataFrame, windows: List[int] = [5, 10, 20]) -> pd.DataFrame:
    """Adds rolling window features like volatility."""
    if 'log_return_lag_1' not in df.columns:
        df = add_lag_features(df, lags=[1])
        
    for window in windows:
        df[f'volatility_{window}'] = df['log_return_lag_1'].rolling(window=window).std()
    return df

def add_technical_indicators(df: pd.DataFrame) -> pd.DataFrame:
    """Adds common technical indicators using pandas_ta."""
    try:
        import pandas_ta as ta
        df.ta.rsi(length=14, append=True, col_names=('RSI_14',))
        df.ta.macd(append=True, col_names=('MACD_12_26_9', 'MACDh_12_26_9', 'MACDs_12_26_9'))
        df.ta.atr(length=14, append=True, col_names=('ATR_14',))
        bbands = ta.bbands(df['close'], length=20, std=2.0)
        if bbands is not None:
            df['bb_width'] = bbands['BBB_20_2.0']
            df['bb_percent'] = bbands['BBP_20_2.0']
    except ImportError:
        logger.warning("pandas_ta not installed. Skipping technical indicator features.")
    except Exception as e:
        logger.error(f"Error calculating technical indicators: {e}", exc_info=True)
    return df

def add_advanced_indicators(df: pd.DataFrame) -> pd.DataFrame:
    """Adds more sophisticated technical indicators using pandas_ta."""
    try:
        import pandas_ta as ta
        df.ta.donchian(append=True)
        ichimoku_df = ta.ichimoku(df['high'], df['low'], df['close'])
        if ichimoku_df is not None and isinstance(ichimoku_df, tuple) and len(ichimoku_df) > 0:
            ichimoku_df = ichimoku_df[0] 
            if all(c in ichimoku_df for c in ['ISA_9', 'ISB_26', 'ITS_9', 'IKS_26', 'ICS_26']):
                df[['ISA_9', 'ISB_26', 'ITS_9', 'IKS_26', 'ICS_26']] = ichimoku_df[['ISA_9', 'ISB_26', 'ITS_9', 'IKS_26', 'ICS_26']]
        
        df.ta.vortex(append=True)
        # FIX: Explicitly assign and name the OBV column
        obv = df.ta.obv()
        if obv is not None:
            df['OBV'] = obv
        
        # FIX: Explicitly assign and name the VWAP column to match config
        vwap = df.ta.vwap()
        if vwap is not None:
            df['VWAP'] = vwap
            
    except ImportError:
        logger.warning("pandas_ta not installed. Skipping advanced technical indicator features.")
    except Exception as e:
        logger.error(f"Error calculating advanced technical indicators: {e}", exc_info=True)
    return df

def add_market_structure_features(df: pd.DataFrame) -> pd.DataFrame:
    """Adds features that describe the market's recent structure and behavior."""
    try:
        import pandas_ta as ta
        # FIX: Make SMA calculation more robust.
        sma_50 = ta.sma(df['close'], length=50)
        if sma_50 is not None:
            # Replace potential division by zero with NaN, then forward-fill
            df['price_vs_sma50'] = (df['close'] / sma_50).replace([np.inf, -np.inf], np.nan).ffill()
        
        df['high_low_range_pct'] = ((df['high'] - df['low']) / df['close']) * 100
        
        bbands = ta.bbands(df['close'], length=20, std=2.0)
        if bbands is not None:
            upper_band_col = f'BBU_{20}_{2.0}'
            lower_band_col = f'BBL_{20}_{2.0}'
            if upper_band_col in bbands.columns and lower_band_col in bbands.columns:
                df['dist_from_upper_bb'] = df['close'] - bbands[upper_band_col]
                df['dist_from_lower_bb'] = df['close'] - bbands[lower_band_col]
    except ImportError:
        logger.warning("pandas_ta not installed. Skipping market structure features.")
    except Exception as e:
        logger.error(f"Error calculating market structure features: {e}", exc_info=True)
    return df

def add_rolling_sentiment_features(df: pd.DataFrame) -> pd.DataFrame:
    """Adds rolling window features for sentiment and importance scores."""
    if 'overall_polarity_score' in df.columns:
        df['sentiment_MA5'] = df['overall_polarity_score'].rolling(window=5).mean()
    if 'market_importance_score' in df.columns:
        df['importance_MA5'] = df['market_importance_score'].rolling(window=5).mean()
    return df

def add_event_decay_features(df: pd.DataFrame, high_importance_threshold: int = 7) -> pd.DataFrame:
    """Creates a feature tracking the time since the last high-importance news event."""
    if 'market_importance_score' in df.columns:
        high_importance_events = df['market_importance_score'] >= high_importance_threshold
        # A counter that resets to 0 each time a high importance event occurs
        # cumsum() creates groups, and cumcount() counts within each group
        df['periods_since_high_importance_news'] = high_importance_events.groupby(high_importance_events.cumsum()).cumcount()
    return df

def add_funding_rate_features(df: pd.DataFrame) -> pd.DataFrame:
    """Adds features based on funding rates."""
    if 'funding_rate' in df.columns:
        df['funding_rate_sma_8'] = df['funding_rate'].rolling(window=8).mean()
    else:
        df['funding_rate'] = 0.0
        df['funding_rate_sma_8'] = 0.0
    return df

def add_cyclical_time_features(df: pd.DataFrame) -> pd.DataFrame:
    """Adds sine/cosine transformations for cyclical time-based features."""
    if not isinstance(df.index, pd.DatetimeIndex):
        logger.warning("DataFrame index is not a DatetimeIndex. Cannot create cyclical time features.")
        return df
        
    df['hour_sin'] = np.sin(2 * np.pi * df.index.hour / 24)
    df['hour_cos'] = np.cos(2 * np.pi * df.index.hour / 24)
    df['dayofweek_sin'] = np.sin(2 * np.pi * df.index.dayofweek / 7)
    df['dayofweek_cos'] = np.cos(2 * np.pi * df.index.dayofweek / 7)
    df['month_sin'] = np.sin(2 * np.pi * df.index.month / 12)
    df['month_cos'] = np.cos(2 * np.pi * df.index.month / 12)
    return df