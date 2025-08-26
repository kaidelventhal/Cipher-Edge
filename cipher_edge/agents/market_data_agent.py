import asyncio
import json
from cipher_edge.app_logger import get_logger
from cipher_edge.config.settings import settings
from cipher_edge.core.message_bus import MessageBus
from cipher_edge.core.models import NewCandleMessage
from cipher_edge.data_handling.data_handler import DataHandler


logger = get_logger(__name__)


class MarketDataAgent:
    """
    Simulates a live market feed by periodically fetching the latest
    candle data and publishing it to the message bus.
    """

    def __init__(self):
        self.message_bus = MessageBus()
        self.data_handler = DataHandler()
        self.config = settings.get_strategy_params("MarketDataAgent")
        self.symbols = json.loads(settings.get_strategy_params("TechnicalAnalystAgent").get("symbols_to_trade", "[]"))
        self.poll_interval = self.config.get("poll_interval_seconds", 300)
        self.timeframe = settings.default_timeframe
        logger.info(f"MarketDataAgent initialized for {self.symbols} with {self.poll_interval}s poll interval.")

    async def run(self):
        """Periodically fetches and publishes the latest candle data for each symbol."""
        logger.info("Market Data Agent loop started.")
        while True:
            try:
                for symbol in self.symbols:
                    logger.debug(f"Market Data Agent: Fetching latest candle for {symbol}")
                    # Fetch last 2 candles to be safe
                    bars = await self.data_handler.fetcher.fetch_historical_ohlcv(
                        symbol, self.timeframe, limit=2
                    )
                    if bars:
                        latest_bar = bars[-1]
                        message = NewCandleMessage(
                            symbol=symbol, timeframe=self.timeframe, candle=latest_bar
                        )
                        await self.message_bus.publish("market_data:new_candle", message)
                        logger.info(f"Market Data Agent: Published new candle for {symbol} @ {latest_bar.timestamp}")
                
                await asyncio.sleep(self.poll_interval)
            except asyncio.CancelledError:
                logger.info("Market Data Agent loop cancelled.")
                break
            except Exception as e:
                logger.error(f"Error in Market Data Agent loop: {e}", exc_info=True)
                await asyncio.sleep(60) # Wait longer on error
            finally:
                await self.data_handler.close()