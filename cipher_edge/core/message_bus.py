# cipher_edge/core/message_bus.py
import asyncio
import json
from typing import Dict, Type

import redis.asyncio as redis
from pydantic import BaseModel, ValidationError

from cipher_edge.app_logger import get_logger
from cipher_edge.config.settings import settings
from cipher_edge.core.models import (
    AnalysisCompleteMessage,
    ApprovedTradeMessage,
    NewArticleFoundMessage,
    NewCandleMessage,
    TechnicalSignalMessage,
    PortfolioState,
    PerformanceReportMessage,
)

logger = get_logger(__name__)

# A mapping of channel names to the Pydantic model they carry.
# This ensures that when we subscribe, we know what model to deserialize into.
CHANNEL_MODEL_MAP: Dict[str, Type[BaseModel]] = {
    "articles:new": NewArticleFoundMessage,
    "analysis:complete": AnalysisCompleteMessage,
    "market_data:new_candle": NewCandleMessage,
    "signals:technical": TechnicalSignalMessage,
    "trades:approved": ApprovedTradeMessage,
    "portfolio:state_updates": PortfolioState,
    "performance:report": PerformanceReportMessage,
}


class MessageBus:
    """
    A singleton class to manage a single asynchronous Redis connection pool
    and provide publish/subscribe functionality.
    """

    _instance = None
    _connection_pool = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(MessageBus, cls).__new__(cls)
            try:
                redis_host = settings.config.get('Redis', 'Host', fallback='localhost')
                redis_port = settings.config.getint('Redis', 'Port', fallback=6379)
                redis_db = settings.config.getint('Redis', 'DB', fallback=0)
                
                cls._connection_pool = redis.ConnectionPool.from_url(
                    f"redis://{redis_host}:{redis_port}/{redis_db}",
                    max_connections=20,
                    decode_responses=True,  # Decode responses to UTF-8
                )
                logger.info(f"Redis connection pool created successfully for {redis_host}:{redis_port}.")
            except Exception as e:
                logger.critical(f"Failed to create Redis connection pool: {e}", exc_info=True)
                # Prevent the instance from being used if the pool fails.
                cls._instance = None
                raise ConnectionError("Could not connect to Redis.") from e
        return cls._instance

    @property
    def client(self) -> redis.Redis:
        """Provides a client from the connection pool."""
        if self._connection_pool is None:
            raise ConnectionError("Redis connection pool is not available.")
        return redis.Redis(connection_pool=self._connection_pool)

    async def publish(self, channel: str, message: BaseModel):
        """
        Serializes a Pydantic model to JSON and publishes it to a Redis channel.

        Args:
            channel (str): The Redis channel to publish to.
            message (BaseModel): The Pydantic model instance to send.
        """
        if self._connection_pool is None:
            logger.error("Cannot publish message: Redis connection pool is not initialized.")
            return

        try:
            json_message = message.model_dump_json()
            await self.client.publish(channel, json_message)
            logger.debug(f"Published message to channel '{channel}': {json_message}")
        except Exception as e:
            logger.error(f"Failed to publish message to channel '{channel}': {e}", exc_info=True)

    async def subscribe(self, channel: str):
        """
        An async generator that subscribes to a channel and yields deserialized
        Pydantic models for incoming messages.
        """
        if self._connection_pool is None:
            logger.error("Cannot subscribe to channel: Redis connection pool is not initialized.")
            return

        model_class = CHANNEL_MODEL_MAP.get(channel)
        if not model_class:
            logger.error(f"No Pydantic model mapped for channel '{channel}'. Cannot subscribe.")
            return

        pubsub = None
        try:
            r = self.client
            pubsub = r.pubsub()
            await pubsub.subscribe(channel)
            logger.info(f"Subscribed to Redis channel: '{channel}'")

            while True:
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if message is not None and isinstance(message.get("data"), str):
                    logger.debug(f"Received raw message from '{channel}': {message['data']}")
                    try:
                        data_dict = json.loads(message["data"])
                        deserialized_message = model_class.model_validate(data_dict)
                        yield deserialized_message
                    except (ValidationError, json.JSONDecodeError) as e:
                        logger.error(f"Failed to deserialize message from channel '{channel}': {e}")
                        logger.error(f"Problematic message data: {message['data']}")
                await asyncio.sleep(0.01)

        except asyncio.CancelledError:
            logger.info(f"Subscription to channel '{channel}' cancelled.")
        except Exception as e:
            logger.error(f"Error in Redis subscription for channel '{channel}': {e}", exc_info=True)
        finally:
            if pubsub:
                try:
                    await pubsub.unsubscribe(channel)
                    logger.info(f"Unsubscribed from Redis channel: '{channel}'")
                except Exception as e_unsub:
                    logger.error(f"Error unsubscribing from channel '{channel}': {e_unsub}")

    async def close_pool(self):
        """Closes the connection pool gracefully."""
        if self._connection_pool:
            logger.info("Closing Redis connection pool.")
            await self._connection_pool.disconnect()
            self._connection_pool = None