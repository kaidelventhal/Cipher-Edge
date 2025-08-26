# cipher_edge/core/models.py
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import pydantic
from pydantic import BaseModel, ConfigDict, Field

from cipher_edge.core.enums import OrderSide, OrderType, SignalType, TradeResult

# --- Existing Trading & Market Data Models ---


class BarData(BaseModel):
    """
    Represents OHLCV market data for a specific time interval.
    Used for data interchange, primarily from the DataFetcher.
    Phase 1: Made model flexible to hold arbitrary indicator data from backtest DataFrames.
    """

    model_config = ConfigDict(extra="allow", frozen=False)

    timestamp: datetime = Field(..., description="The start time of the candle, expected to be timezone-aware (UTC)")
    open: float = Field(..., gt=0, description="Opening price")
    high: float = Field(..., gt=0, description="Highest price")
    low: float = Field(..., gt=0, description="Lowest price")
    close: float = Field(..., gt=0, description="Closing price")
    volume: float = Field(..., ge=0, description="Trading volume")
    symbol: Optional[str] = Field(None, description="Trading symbol, e.g., BTC/USD")
    timeframe: Optional[str] = Field(None, description="Candle timeframe, e.g., 1h")
    funding_rate: Optional[float] = Field(None, description="Funding rate for perpetual futures")
    sentiment_score: Optional[float] = Field(None, description="Sentiment score associated with this bar's timestamp")
    market_regime: Optional[int] = Field(None, description="Market regime identified by a model (e.g., 0, 1, 2)")


class Order(BaseModel):
    id: str = Field(..., description="Unique order identifier (from exchange or internal)")
    symbol: str = Field(..., description="Trading symbol, e.g., BTC/USD")
    type: OrderType = Field(..., description="Type of order (market, limit, etc.)")
    side: OrderSide = Field(..., description="Order side (buy or sell)")
    amount: float = Field(..., gt=0, description="Quantity of the asset to trade")
    price: Optional[float] = Field(None, gt=0, description="Price for limit or stop orders")
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc), description="Time the order was created")
    status: str = Field("open", description="Current status of the order (e.g., open, filled, canceled)")
    filled_amount: float = Field(0.0, ge=0, description="Amount of the order that has been filled")
    average_fill_price: Optional[float] = Field(None, description="Average price at which the order was filled")
    exchange_id: Optional[str] = Field(None, description="Order ID from the exchange")


class Trade(BaseModel):
    id: str = Field(..., description="Unique trade identifier")
    symbol: str = Field(..., description="Trading symbol, e.g., BTC/USD")
    entry_order_id: str = Field(..., description="ID of the order that opened the trade")
    exit_order_id: Optional[str] = Field(None, description="ID of the order that closed the trade")
    side: OrderSide = Field(..., description="Trade side (buy/long or sell/short)")
    entry_price: float = Field(..., gt=0, description="Price at which the trade was entered")
    exit_price: Optional[float] = Field(None, description="Price at which the trade was exited (must be >0 if set)")
    amount: float = Field(..., gt=0, description="Quantity of the asset traded")
    entry_timestamp: datetime = Field(..., description="Time the trade was entered")
    exit_timestamp: Optional[datetime] = Field(None, description="Time the trade was exited")
    pnl: Optional[float] = Field(None, description="Profit or Loss for the trade")
    pnl_percentage: Optional[float] = Field(None, description="Profit or Loss percentage for the trade")
    commission: float = Field(0.0, ge=0, description="Trading commission paid")
    result: Optional[TradeResult] = Field(None, description="Outcome of the trade (Win/Loss/Breakeven)")
    notes: Optional[str] = Field(None, description="Any notes related to the trade")
    custom_fields: Dict[str, Any] = Field(default_factory=dict, description="Custom fields for additional trade data, e.g., atr_at_entry")

    @pydantic.field_validator("exit_price")
    def exit_price_must_be_positive(cls, v):
        if v is not None and v <= 0:
            raise ValueError("exit_price must be positive if set")
        return v


class PortfolioSnapshot(BaseModel):
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    total_value_usd: float = Field(..., description="Total portfolio value in USD")
    cash_balance_usd: float = Field(..., description="Available cash in USD")
    positions: Dict[str, float] = Field(default_factory=dict, description="Asset quantities, e.g., {'BTC': 0.5, 'ETH': 10}")
    open_pnl_usd: float = Field(0.0, description="Total open Profit/Loss in USD for current positions")


class PairTrade(BaseModel):
    id: str = Field(..., description="Unique identifier for the pair trade")
    asset1_symbol: str = Field(..., description="Symbol of the first asset in the pair")
    asset2_symbol: str = Field(..., description="Symbol of the second asset in the pair")
    asset1_trade_id: Optional[str] = Field(None, description="Trade ID for the leg involving asset1")
    asset2_trade_id: Optional[str] = Field(None, description="Trade ID for the leg involving asset2")
    entry_timestamp: datetime = Field(..., description="Time the pair trade was initiated")
    exit_timestamp: Optional[datetime] = Field(None, description="Time the pair trade was closed")
    entry_spread: float = Field(..., description="Spread value at the time of entry")
    entry_zscore: Optional[float] = Field(None, description="Z-score of the spread at entry")
    exit_spread: Optional[float] = Field(None, description="Spread value at the time of exit")
    exit_zscore: Optional[float] = Field(None, description="Z-score of the spread at exit")
    pnl: Optional[float] = Field(None, description="Overall Profit or Loss for the pair trade")
    pnl_percentage: Optional[float] = Field(None, description="Overall Profit or Loss percentage for the pair trade")
    total_commission: float = Field(0.0, ge=0, description="Total commission for both legs of the pair trade")
    status: str = Field("open", description="Status of the pair trade (e.g., open, closed)")
    exit_reason: Optional[str] = Field(None, description="Reason for closing the pair trade (e.g., spread reversion, stop loss)")
    notes: Optional[str] = Field(None, description="Any notes related to the pair trade")
    custom_fields: Dict[str, Any] = Field(default_factory=dict, description="Custom fields for additional pair trade data")


# --- Phase 1: Models for Database Schema ---
class Feed(BaseModel):
    """Model for the 'feeds' database table."""

    feed_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    feed_url: str
    title: Optional[str] = None
    last_checked: Optional[datetime] = None
    update_frequency_minutes: int = 60
    is_active: bool = True


class Article(BaseModel):
    """Model for the 'articles' database table."""

    article_id: str
    feed_id: str
    title: str
    author: Optional[str] = None
    pub_date: Optional[datetime] = None
    link: str
    summary_rss: Optional[str] = None
    full_content: Optional[str] = None
    llm_processed_at: Optional[datetime] = None
    llm_model: Optional[str] = None


class AnalysisResult(BaseModel):
    """Model for the 'analysis_results' database table."""

    analysis_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    article_id: str
    overall_polarity_score: Optional[float] = None
    subjectivity_score: Optional[float] = None
    market_importance_score: Optional[int] = None
    impact_score: Optional[int] = None
    source_authority_score: Optional[int] = None
    trade_action_recommendation: Optional[str] = None


class Entity(BaseModel):
    """Model for the 'entities' database table."""

    entity_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    article_id: str
    entity_name: str
    entity_ticker: Optional[str] = None
    entity_polarity_score: Optional[float] = None
    is_primary_entity: Optional[bool] = False


class Topic(BaseModel):
    """Model for the 'topics' database table."""

    topic_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    article_id: str
    topic_name: str
    confidence_score: Optional[float] = None


class Emotion(BaseModel):
    """Model for the 'emotions' database table."""

    emotion_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    article_id: str
    emotion_label: str
    emotion_score: Optional[float] = None


# --- Phase 2: Agent Communication & State Models ---

class NewArticleFoundMessage(BaseModel):
    """Published by NewsAnalystAgent when an article is first discovered."""
    article_id: str
    feed_id: str
    source_name: str
    source_feed_url: str
    article_url: str
    article_title: str
    publication_date: Optional[datetime] = None
    summary_rss: Optional[str] = None


class AnalysisCompleteMessage(BaseModel):
    """Published by NewsAnalystAgent after full processing."""
    article_id: str
    primary_symbol: str
    market_importance: int
    summary: str
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

class NewCandleMessage(BaseModel):
    """Published by MarketDataAgent to trigger TA."""
    symbol: str
    timeframe: str
    candle: BarData

class TechnicalSignalMessage(BaseModel):
    """Published by TechnicalAnalystAgent."""
    symbol: str
    signal: str  # "LONG", "SHORT", "HOLD"
    confidence: float  # 0.0 to 1.0
    indicators: Dict[str, float]
    ml_prediction: Optional[float] = None
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

class ApprovedTradeMessage(BaseModel):
    """Published by the Arbitration agent to be consumed by the Execution agent."""
    trade_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    symbol: str
    direction: str  # "LONG" or "SHORT"
    strategy_name: str # e.g., "EWMACStrategy"
    position_sizer_name: str # e.g., "ATRBasedPositionSizer"
    stop_manager_name: str # e.g., "ATRStopManager"
    rationale: str

class PortfolioState(BaseModel):
    """Represents the state of the paper trading portfolio."""
    cash: float
    # FIX: Store full Trade objects for better state management
    active_trades: Dict[str, Trade] # Key: symbol, Value: active Trade object
    total_value: float
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

class PerformanceReportMessage(BaseModel):
    """Published by PerformanceAgent with strategy metrics."""
    report_data: Dict[str, Dict[str, Any]]
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))