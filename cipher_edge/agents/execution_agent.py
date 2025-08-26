import asyncio
from typing import Dict, Optional, Any
from datetime import datetime, timezone

from cipher_edge.app_logger import get_logger
from cipher_edge.config.settings import settings
from cipher_edge.core.enums import OrderSide, SignalType, TradeResult
from cipher_edge.core.message_bus import MessageBus
from cipher_edge.core.models import ApprovedTradeMessage, BarData, NewCandleMessage, PortfolioState, Trade
from cipher_edge.data_handling.data_handler import DataHandler
from cipher_edge.data_handling.database_manager import DatabaseManager
from cipher_edge.risk_control_module.position_sizer import POSITION_SIZER_REGISTRY
from cipher_edge.risk_control_module import STOP_MANAGER_REGISTRY, BaseStopManager

logger = get_logger(__name__)


class ExecutionAgent:
    """
    Listens for approved trades, manages a paper portfolio, calculates
    position sizes, and simulates trade execution and stop management.
    """

    def __init__(self):
        self.message_bus = MessageBus()
        self.data_handler = DataHandler()
        self.db_manager = DatabaseManager()
        self.config = settings.get_strategy_params("ExecutionAgent")
        
        initial_capital = self.config.get("initial_capital", 10000.0)
        self.portfolio = PortfolioState(
            cash=initial_capital,
            active_trades={},
            total_value=initial_capital
        )
        self.active_stop_managers: Dict[str, BaseStopManager] = {}
        logger.info(f"ExecutionAgent initialized with initial capital of ${self.portfolio.cash:,.2f}")

    async def run(self):
        """Runs the trade execution and stop management loops concurrently."""
        trade_listener_task = asyncio.create_task(self._trade_execution_loop())
        stop_management_task = asyncio.create_task(self._stop_management_loop())
        try:
            await self._update_portfolio_value({}) # Initial portfolio state broadcast
            await asyncio.gather(trade_listener_task, stop_management_task)
        except asyncio.CancelledError:
            logger.info("Execution Agent task cancelled.")
            trade_listener_task.cancel()
            stop_management_task.cancel()
        finally:
            await self.data_handler.close()
            self.db_manager.close()

    async def _trade_execution_loop(self):
        """Listens for approved trades and simulates their execution."""
        logger.info("Execution loop started.")
        async for message in self.message_bus.subscribe("trades:approved"):
            if isinstance(message, ApprovedTradeMessage):
                await self._handle_trade_idea(message)

    async def _stop_management_loop(self):
        """Listens for new candles and checks stops for active trades."""
        logger.info("Stop management loop started.")
        async for message in self.message_bus.subscribe("market_data:new_candle"):
            await self._update_portfolio_value({message.symbol: message.candle.close})
            if isinstance(message, NewCandleMessage) and message.symbol in self.portfolio.active_trades:
                await self._check_stops_for_symbol(message)

    async def _handle_trade_idea(self, trade_idea: ApprovedTradeMessage):
        logger.info(f"Received trade idea: {trade_idea.direction} {trade_idea.symbol} using {trade_idea.strategy_name}")
        
        if trade_idea.symbol in self.portfolio.active_trades:
            logger.warning(f"Closing existing position for {trade_idea.symbol} to open a new one.")
            await self._close_position(trade_idea.symbol, "New opposing signal received.")

        data_df = await self.data_handler.get_prepared_data(trade_idea.symbol, settings.default_timeframe, start_date=None, end_date=None)
        if data_df.empty: return
        latest_bar_dict = data_df.iloc[-1].to_dict()
        latest_bar = BarData(timestamp=data_df.index[-1], **latest_bar_dict)
        
        sizer_class = POSITION_SIZER_REGISTRY.get(trade_idea.position_sizer_name)
        if not sizer_class: return logger.error(f"Sizer '{trade_idea.position_sizer_name}' not found.")
        
        sizer = sizer_class(params=settings.get_strategy_params('RiskManagement'))
        trade_signal = SignalType.LONG if trade_idea.direction == "LONG" else SignalType.SHORT

        size_in_units = sizer.calculate_size(
            symbol=trade_idea.symbol, current_price=latest_bar.close,
            available_capital=self.portfolio.cash, current_portfolio_value=self.portfolio.total_value,
            trade_signal=trade_signal, strategy_info={}, latest_bar=latest_bar
        )
        if not size_in_units or size_in_units <= 0: return

        self._open_position(trade_idea, size_in_units, latest_bar)
    
    def _open_position(self, trade_idea: ApprovedTradeMessage, size: float, bar: BarData):
        trade_side = OrderSide.BUY if trade_idea.direction == "LONG" else OrderSide.SELL
        trade_value = size * bar.close

        new_trade = Trade(
            id=trade_idea.trade_id, symbol=trade_idea.symbol,
            entry_order_id=f"paper_{trade_idea.trade_id}", side=trade_side,
            entry_price=bar.close, amount=size, entry_timestamp=bar.timestamp,
            custom_fields={
                "atr_at_entry": getattr(bar, 'atr', 0),
                "strategy_used": trade_idea.strategy_name
            }
        )

        self.portfolio.active_trades[trade_idea.symbol] = new_trade
        self.portfolio.cash -= trade_value

        stop_manager_class = STOP_MANAGER_REGISTRY.get(trade_idea.stop_manager_name)
        if stop_manager_class:
            self.active_stop_managers[trade_idea.symbol] = stop_manager_class(params=settings.get_strategy_params('RiskManagement'))
        
        logger.warning(f"PAPER TRADE OPENED: {trade_idea.direction} {size:.6f} {trade_idea.symbol} @ ${bar.close:,.2f}")
        asyncio.create_task(self._update_portfolio_value({trade_idea.symbol: bar.close}))

    async def _close_position(self, symbol: str, reason: str, close_price: Optional[float] = None):
        if symbol not in self.portfolio.active_trades: return

        close_timestamp = datetime.now(timezone.utc)
        if close_price is None:
            latest_bars = await self.data_handler.fetcher.fetch_historical_ohlcv(symbol, settings.default_timeframe, limit=1)
            if not latest_bars: 
                logger.error(f"Could not fetch close price for {symbol} to close position.")
                return
            latest_bar = latest_bars[0]
            close_price = latest_bar.close
            close_timestamp = latest_bar.timestamp

        trade = self.portfolio.active_trades.pop(symbol)
        trade_value = trade.amount * close_price
        
        if trade.side == OrderSide.BUY:
            pnl = (close_price - trade.entry_price) * trade.amount
            self.portfolio.cash += trade_value
        else:
            entry_value = trade.amount * trade.entry_price
            pnl = entry_value - trade_value
            self.portfolio.cash += entry_value + pnl

        logger.warning(f"PAPER TRADE CLOSED: {symbol} for PnL of ${pnl:,.2f}. Reason: {reason}")
        
        # Log the completed trade
        trade.exit_price = close_price
        trade.exit_timestamp = close_timestamp
        trade.pnl = pnl
        trade.result = TradeResult.WIN if pnl > 0 else (TradeResult.LOSS if pnl < 0 else TradeResult.BREAKEVEN)
        strategy_used = trade.custom_fields.get("strategy_used", "Unknown")
        self.db_manager.log_completed_trade(trade, strategy_used)

        if symbol in self.active_stop_managers:
            del self.active_stop_managers[symbol]
        
        await self._update_portfolio_value({symbol: close_price})
    
    async def _check_stops_for_symbol(self, message: NewCandleMessage):
        symbol = message.symbol
        trade = self.portfolio.active_trades[symbol]
        stop_manager = self.active_stop_managers.get(symbol)
        if not stop_manager: return

        data_df = await self.data_handler.get_prepared_data(symbol, message.timeframe)
        if data_df.empty: return
        
        stop_price = stop_manager.check_stop_loss(trade, message.candle, bar_index=len(data_df)-1, data_history_for_sar=data_df)
        if stop_price:
            await self._close_position(symbol, f"Stop-loss triggered at {stop_price:.2f}", stop_price)
            return
        
        tp_price = stop_manager.check_take_profit(trade, message.candle)
        if tp_price:
            await self._close_position(symbol, f"Take-profit triggered at {tp_price:.2f}", tp_price)

    async def _update_portfolio_value(self, prices: Dict[str, float]):
        asset_value = 0
        unrealized_pnl = 0
        for symbol, trade in self.portfolio.active_trades.items():
            current_price = prices.get(symbol, trade.entry_price)
            
            if trade.side == OrderSide.SELL:
                pnl = (trade.entry_price - current_price) * trade.amount
                asset_value += (trade.amount * trade.entry_price) + pnl
            else:
                pnl = (current_price - trade.entry_price) * trade.amount
                asset_value += (trade.amount * trade.entry_price) + pnl
            unrealized_pnl += pnl

        self.portfolio.total_value = self.portfolio.cash + asset_value
        
        state_to_publish = PortfolioState(
            cash=self.portfolio.cash,
            active_trades=self.portfolio.active_trades,
            total_value=self.portfolio.total_value
        )
        await self.message_bus.publish("portfolio:state_updates", state_to_publish)
        logger.info(f"Portfolio value updated and published: ${self.portfolio.total_value:,.2f}")