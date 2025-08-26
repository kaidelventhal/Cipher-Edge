import asyncio
import json
from datetime import datetime, timedelta, timezone

from cipher_edge.app_logger import get_logger
from cipher_edge.config.settings import settings
from cipher_edge.core.message_bus import MessageBus
from cipher_edge.core.models import NewCandleMessage, TradingIdeaMessage
from cipher_edge.data_handling.data_handler import DataHandler


logger = get_logger(__name__)


class PaperTraderAgent:
    """
    Simulates a live trading environment.
    1. Market Simulator: Periodically fetches new candle data and publishes it.
    2. Execution Simulator: Listens for trading ideas and simulates executing them.
    """

    def __init__(self):
        self.message_bus = MessageBus()
        self.data_handler = DataHandler()
        self.config = settings.get_strategy_params("TechnicalAnalystAgent")
        self.symbols = json.loads(self.config.get("symbols_to_trade", "[]"))
        self.poll_interval = self.config.get("poll_interval_seconds", 300)
        self.timeframe = settings.default_timeframe
        logger.info(f"PaperTraderAgent initialized for {self.symbols} with {self.poll_interval}s poll interval.")

    async def _market_simulator_loop(self):
        """Periodically fetches and publishes the latest candle data for each symbol."""
        logger.info("Market Simulator loop started.")
        while True:
            try:
                for symbol in self.symbols:
                    logger.debug(f"Market Sim: Fetching latest candle for {symbol}")
                    # Fetch last 2 candles to be safe
                    bars = await self.data_handler.fetcher.fetch_historical_ohlcv(symbol, self.timeframe, limit=2)
                    if bars:
                        latest_bar = bars[-1]
                        message = NewCandleMessage(symbol=symbol, timeframe=self.timeframe, candle=latest_bar)
                        await self.message_bus.publish("market_data:new_candle", message)
                        logger.info(f"Market Sim: Published new candle for {symbol} @ {latest_bar.timestamp}")
                
                await asyncio.sleep(self.poll_interval)
            except asyncio.CancelledError:
                logger.info("Market Simulator loop cancelled.")
                break
            except Exception as e:
                logger.error(f"Error in Market Simulator loop: {e}", exc_info=True)
                await asyncio.sleep(60) # Wait longer on error

    async def _execution_simulator_loop(self):
        """Listens for trading ideas and simulates their execution."""
        logger.info("Execution Simulator loop started.")
        try:
            async for message in self.message_bus.subscribe("ideas:trading"):
                if isinstance(message, TradingIdeaMessage):
                    logger.warning(
                        f"PAPER TRADE: EXECUTING {message.direction} for {message.symbol}. "
                        f"RATIONALE: {message.rationale}"
                    )
        except asyncio.CancelledError:
            logger.info("Execution Simulator loop cancelled.")
        except Exception as e:
            logger.error(f"Error in Execution Simulator loop: {e}", exc_info=True)

    async def run(self):
        """Runs the market and execution simulator loops concurrently."""
        market_task = asyncio.create_task(self._market_simulator_loop())
        execution_task = asyncio.create_task(self._execution_simulator_loop())

        try:
            await asyncio.gather(market_task, execution_task)
        except asyncio.CancelledError:
            logger.info("Paper Trader Agent cancelled.")
            market_task.cancel()
            execution_task.cancel()
        finally:
            await self.data_handler.close()