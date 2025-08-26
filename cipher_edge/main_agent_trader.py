import asyncio
import json
import os
import warnings

from cipher_edge.app_logger import get_logger
from cipher_edge.config.settings import PROJECT_ROOT, settings
from cipher_edge.core.message_bus import MessageBus
# Import all agents
from cipher_edge.agents.execution_agent import ExecutionAgent
from cipher_edge.agents.market_data_agent import MarketDataAgent
from cipher_edge.agents.news_analyst_agent import NewsAnalystAgent
from cipher_edge.agents.strategy_arbitration_agent import StrategyArbitrationAgent
from cipher_edge.agents.technical_analyst_agent import TechnicalAnalystAgent
from cipher_edge.agents.performance_agent import PerformanceAgent
# Import training pipelines
from cipher_edge.ml_models.training_pipelines.kmeans_regime_pipeline import \
    KMeansRegimeTrainingPipeline
from cipher_edge.ml_models.training_pipelines.lightgbm_pipeline import \
    LightGBMTrainingPipeline
from cipher_edge.ml_models.training_pipelines.lstm_pipeline import \
    LSTMTrainingPipeline
from cipher_edge.ml_models.training_pipelines.xgboost_classifier_pipeline import \
    XGBoostClassifierTrainingPipeline

# FIX: Suppress the pkg_resources warning from pandas_ta
warnings.filterwarnings("ignore", category=UserWarning, module="pandas_ta")

logger = get_logger(__name__)


async def train_all_models_if_needed():
    """
    Checks for the existence of required ML models for the configured symbols
    and trains them if they are missing.
    """
    logger.info("Checking for pre-trained ML models...")
    if not settings:
        logger.critical("Settings not loaded, cannot check or train models.")
        return

    agent_config = settings.get_strategy_params("TechnicalAnalystAgent")
    symbols_to_trade = json.loads(agent_config.get("symbols_to_trade", "[]"))
    timeframe = settings.default_timeframe

    if not symbols_to_trade:
        logger.warning("No symbols configured for trading in [TechnicalAnalystAgent]. Skipping model check.")
        return

    for symbol in symbols_to_trade:
        logger.info(f"--- Checking models for {symbol} ---")
        
        models_to_check = {
            "LGBM": (LightGBMTrainingPipeline, f"lgbm_{symbol.replace('/', '_').lower()}_{timeframe}.joblib"),
            "XGB_Classifier": (XGBoostClassifierTrainingPipeline, f"xgb_classifier_{symbol.replace('/', '_').lower()}_{timeframe}.joblib"),
            "LSTM": (LSTMTrainingPipeline, f"lstm_{symbol.replace('/', '_').lower()}_{timeframe}.pth"),
            "KMeans_Regime": (KMeansRegimeTrainingPipeline, f"kmeans_regime_{symbol.replace('/', '_').lower()}_{timeframe}.joblib"),
        }
        
        for model_name, (pipeline_class, model_filename) in models_to_check.items():
            model_path = os.path.join(PROJECT_ROOT, 'ml_models/trained_models', model_filename)
            if not os.path.exists(model_path):
                logger.warning(f"{model_name} model not found for {symbol} at {model_path}. Starting training...")
                try:
                    pipeline = pipeline_class(symbol=symbol, timeframe=timeframe)
                    await pipeline.run_training()
                    
                    if os.path.exists(model_path):
                        logger.info(f"Successfully trained and saved {model_name} model for {symbol}.")
                    else:
                        logger.error(f"Training for {model_name} for {symbol} ran, but the model file was NOT created at {model_path}.")
                except Exception as e:
                    logger.error(f"Failed to train {model_name} model for {symbol}: {e}", exc_info=True)
            else:
                logger.info(f"Found existing {model_name} model for {symbol}.")


async def main():
    """
    Initializes and runs all agents concurrently.
    """
    if not settings:
        logger.critical("Settings could not be loaded. Exiting.")
        return

    await train_all_models_if_needed()

    logger.info("🚀 Starting Kamikaze Komodo Agentic Trading System...")

    message_bus = MessageBus()

    # Initialize all agents
    market_data_agent = MarketDataAgent()
    news_analyst_agent = NewsAnalystAgent()
    technical_analyst_agent = TechnicalAnalystAgent()
    strategy_arbitration_agent = StrategyArbitrationAgent()
    execution_agent = ExecutionAgent()
    performance_agent = PerformanceAgent() # New agent for Phase 5

    tasks = [
        asyncio.create_task(market_data_agent.run()),
        asyncio.create_task(news_analyst_agent.run()),
        asyncio.create_task(technical_analyst_agent.run()),
        asyncio.create_task(strategy_arbitration_agent.run()),
        asyncio.create_task(execution_agent.run()),
        asyncio.create_task(performance_agent.run()), # New agent for Phase 5
    ]

    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        logger.info("Main task cancelled. Shutting down agents.")
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        
        await message_bus.close_pool()
        logger.info("✅ Kamikaze Komodo Agentic Trading System shut down gracefully.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received. Shutting down.")
    except Exception as e:
        logger.critical(f"A critical error occurred in the main runner: {e}", exc_info=True)