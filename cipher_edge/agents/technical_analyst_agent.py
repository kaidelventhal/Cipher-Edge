import asyncio
import json
from datetime import datetime, timedelta, timezone
from typing import Dict, Optional

import pandas_ta as ta

from cipher_edge.app_logger import get_logger
from cipher_edge.config.settings import settings
from cipher_edge.core.message_bus import MessageBus
from cipher_edge.core.models import NewCandleMessage, TechnicalSignalMessage
from cipher_edge.data_handling.data_handler import DataHandler
from cipher_edge.ml_models.inference_pipelines.lightgbm_inference import (
    LightGBMInference,
)

logger = get_logger(__name__)


class TechnicalAnalystAgent:
    """
    Analyzes market data for specific symbols, generating technical indicators
    and ML model predictions, then publishes a synthesized signal.
    """

    def __init__(self):
        self.message_bus = MessageBus()
        self.data_handler = DataHandler()
        self.config = settings.get_strategy_params("TechnicalAnalystAgent")
        self.symbols = json.loads(self.config.get("symbols_to_trade", '[]'))
        self.lookback_days = self.config.get("data_lookback_days", 90)
        self.min_bars = self.config.get("min_bars_for_prediction", 200)

        # Initialize inference models for each symbol
        self.inference_models = {
            symbol: LightGBMInference(symbol=symbol, timeframe=settings.default_timeframe)
            for symbol in self.symbols
        }
        logger.info(f"TechnicalAnalystAgent initialized for symbols: {self.symbols}")

    async def run(self):
        """Listens for new candle data and triggers analysis."""
        logger.info("Technical Analyst Agent is running and waiting for new candle data...")
        try:
            async for message in self.message_bus.subscribe("market_data:new_candle"):
                if isinstance(message, NewCandleMessage) and message.symbol in self.symbols:
                    await self.analyze(message.symbol, message.timeframe)
        except asyncio.CancelledError:
            logger.info("Technical Analyst Agent task cancelled.")
        finally:
            await self.data_handler.close()

    async def analyze(self, symbol: str, timeframe: str):
        """Performs technical and ML analysis for a given symbol."""
        logger.info(f"TA Agent: Analyzing new candle for {symbol}...")
        start_date = datetime.now(timezone.utc) - timedelta(days=self.lookback_days)
        end_date = datetime.now(timezone.utc)

        data_df = await self.data_handler.get_prepared_data(
            symbol, timeframe, start_date, end_date, needs_funding_rate=True, needs_sentiment=True
        )

        if data_df.empty or len(data_df) < self.min_bars:
            logger.warning(f"Not enough data for {symbol} to perform analysis ({len(data_df)} bars).")
            return

        # Calculate Technical Indicators
        data_df.ta.rsi(length=14, append=True, col_names=("RSI_14",))
        data_df.ta.macd(append=True, col_names=("MACD_12_26_9", "MACDh_12_26_9", "MACDs_12_26_9"))
        latest_indicators = {
            "rsi": data_df["RSI_14"].iloc[-1],
            "macd_hist": data_df["MACDh_12_26_9"].iloc[-1],
        }

        # Get ML Prediction
        inference_engine = self.inference_models.get(symbol)
        ml_prediction = None
        if inference_engine and inference_engine.forecaster.model:
            ml_prediction = inference_engine.get_prediction(data_df)

        signal, confidence = self._synthesize_signal(latest_indicators, ml_prediction)

        signal_message = TechnicalSignalMessage(
            symbol=symbol,
            signal=signal,
            confidence=confidence,
            indicators=latest_indicators,
            ml_prediction=ml_prediction,
        )
        await self.message_bus.publish("signals:technical", signal_message)
        logger.info(f"TA Agent published signal for {symbol}: {signal} (Confidence: {confidence:.2f})")

    def _synthesize_signal(self, indicators: Dict[str, float], ml_pred: Optional[float]) -> tuple[str, float]:
        """A simple rule-based synthesizer for signals."""
        ml_score = 0
        if ml_pred is not None:
            if ml_pred > 0.0004: ml_score = 1
            elif ml_pred < -0.0004: ml_score = -1

        rsi_score = 0
        if indicators.get("rsi", 50) > 70: rsi_score = -1
        elif indicators.get("rsi", 50) < 30: rsi_score = 1
        
        macd_score = 0
        if indicators.get("macd_hist", 0) > 0: macd_score = 1
        elif indicators.get("macd_hist", 0) < 0: macd_score = -1

        final_score = (ml_score * 0.6) + (rsi_score * 0.2) + (macd_score * 0.2)
        confidence = abs(final_score)

        if final_score > 0.5:
            return "LONG", confidence
        elif final_score < -0.5:
            return "SHORT", confidence
        else:
            return "HOLD", 1.0 - confidence