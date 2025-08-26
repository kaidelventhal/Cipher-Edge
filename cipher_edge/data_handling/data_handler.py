import pandas as pd
from datetime import datetime
from typing import Optional, List
import os

from .data_fetcher import DataFetcher
from .database_manager import DatabaseManager
from ..core.models import BarData
from ..app_logger import get_logger
from ..config.settings import settings

logger = get_logger(__name__)

# XBT is an ISO 4217 code for Bitcoin, but news uses BTC. This maps them.
TICKER_MAP = {
    "XBT": "BTC"
}

class DataHandler:
    """
    Handles fetching, preparation, and enrichment of market data for backtesting and live trading.
    Encapsulates logic for merging different data sources like funding rates and sentiment,
    preventing data collision issues in the main application logic.
    """

    def __init__(self):
        self.fetcher = DataFetcher()
        self.db_manager = DatabaseManager()

    async def get_prepared_data(
        self,
        symbol: str,
        timeframe: str,
        start_date: datetime,
        end_date: datetime,
        needs_funding_rate: bool = False,
        needs_sentiment: bool = False
    ) -> pd.DataFrame:
        """
        Fetches, merges, and prepares data, returning a clean DataFrame with a DatetimeIndex.
        This is the primary method to get data for any backtest or analysis.
        """
        bars = self.db_manager.retrieve_bar_data(symbol, timeframe, start_date, end_date)
        if not bars:
            logger.info(f"No data in DB for {symbol}/{timeframe}, fetching from exchange...")
            bars = await self.fetcher.fetch_historical_data_for_period(symbol, timeframe, start_date, end_date)
            if bars:
                self.db_manager.store_bar_data(bars)
        
        if not bars:
            logger.error(f"Could not retrieve or fetch any data for {symbol}/{timeframe}.")
            return pd.DataFrame()

        data_df = pd.DataFrame([bar.model_dump() for bar in bars])
        data_df['timestamp'] = pd.to_datetime(data_df['timestamp'])
        data_df.sort_values('timestamp', inplace=True)

        if needs_funding_rate:
            if 'funding_rate' in data_df.columns:
                data_df = data_df.drop(columns=['funding_rate'])
            
            logger.info(f"Attempting to retrieve funding rates for {symbol} from cache...")
            funding_rates_raw = self.db_manager.retrieve_funding_rates(symbol, start_date, end_date)
            
            if not funding_rates_raw:
                logger.info(f"Funding rates for {symbol} not in cache for the requested period. Fetching from exchange...")
                funding_rates_raw = await self.fetcher.fetch_funding_rate_history(symbol, since=start_date)
                if funding_rates_raw:
                    logger.info(f"Caching {len(funding_rates_raw)} new funding rate entries.")
                    self.db_manager.store_funding_rates(funding_rates_raw)

            if funding_rates_raw:
                fr_df = pd.DataFrame(funding_rates_raw)
                fr_df['timestamp'] = pd.to_datetime(fr_df['timestamp'], unit='ms', utc=True)
                fr_df = fr_df[['timestamp', 'fundingRate']].sort_values('timestamp')
                
                data_df = pd.merge_asof(
                    left=data_df,
                    right=fr_df,
                    on='timestamp',
                    direction='backward'
                )
                data_df.rename(columns={'fundingRate': 'funding_rate'}, inplace=True)
                logger.info("Funding rates merged.")
            else:
                logger.warning(f"Could not fetch or retrieve funding rates for {symbol}. Column will be filled with 0.0.")
                data_df['funding_rate'] = 0.0
        
        if needs_sentiment:
            cols_to_drop = ['overall_polarity_score', 'market_importance_score', 'sentiment_score']
            for col in cols_to_drop:
                if col in data_df.columns:
                    data_df = data_df.drop(columns=[col])

            base_symbol = symbol.upper()
            prefixes = ['PI_', 'PF_']
            suffixes = ['USD', 'USDT', 'PERP']
            for p in prefixes:
                if base_symbol.startswith(p):
                    base_symbol = base_symbol[len(p):]
            for s in suffixes:
                if base_symbol.endswith(s):
                    base_symbol = base_symbol[:-len(s)]
            if '/' in base_symbol:
                base_symbol = base_symbol.split('/')[0]

            # Map XBT to BTC for news queries
            if base_symbol in TICKER_MAP:
                base_symbol = TICKER_MAP[base_symbol]
            
            tickers_to_query = [base_symbol] if base_symbol else []

            if tickers_to_query:
                logger.info(f"Fetching news analysis data for tickers: {tickers_to_query}...")
                analysis_data = self.db_manager.get_analysis_data_for_symbols(tickers_to_query, start_date, end_date)

                if analysis_data:
                    news_scores_df = pd.DataFrame(analysis_data)
                    news_scores_df['timestamp'] = pd.to_datetime(news_scores_df['timestamp'], utc=True)
                    news_scores_df.sort_values('timestamp', inplace=True)
                    
                    if data_df['timestamp'].dt.tz is None:
                        data_df['timestamp'] = data_df['timestamp'].dt.tz_localize('UTC')

                    data_df = pd.merge_asof(
                        left=data_df.sort_values('timestamp'),
                        right=news_scores_df,
                        on='timestamp',
                        direction='forward'
                    )
                    logger.info("Successfully merged news analysis data.")
                else:
                    logger.warning(f"No news analysis data found for {tickers_to_query}. Filling sentiment columns with 0.")
                    data_df['overall_polarity_score'] = 0.0
                    data_df['market_importance_score'] = 0.0
            else:
                logger.warning(f"Could not derive tickers from symbol '{symbol}'. Filling sentiment columns with 0.")
                data_df['overall_polarity_score'] = 0.0
                data_df['market_importance_score'] = 0.0
        
        data_df.set_index('timestamp', inplace=True)

        if 'funding_rate' in data_df.columns:
            data_df['funding_rate'] = data_df['funding_rate'].ffill().fillna(0.0)
        
        if 'overall_polarity_score' in data_df.columns:
            data_df['overall_polarity_score'] = data_df['overall_polarity_score'].ffill().fillna(0.0)
        if 'market_importance_score' in data_df.columns:
            data_df['market_importance_score'] = data_df['market_importance_score'].ffill().fillna(0.0)

        core_cols = ['open', 'high', 'low', 'close', 'volume']
        for col in core_cols:
            if col not in data_df.columns:
                logger.error(f"Core column '{col}' is missing from the final DataFrame.")
                return pd.DataFrame()
        
        logger.info(f"Prepared data for {symbol}/{timeframe} with {len(data_df)} bars.")
        return data_df

    async def close(self):
        """Closes underlying connections."""
        await self.fetcher.close()
        self.db_manager.close()