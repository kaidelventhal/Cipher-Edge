import asyncio
import json
from datetime import datetime, timedelta, timezone
from typing import Dict, Any, Optional, List, TypedDict

from langchain_core.prompts import ChatPromptTemplate
from pydantic import BaseModel, Field
from langchain_core.tools import tool
from langchain_ollama.chat_models import ChatOllama
from langgraph.graph import END, StateGraph

from cipher_edge.app_logger import get_logger
from cipher_edge.config.settings import settings
from cipher_edge.core.message_bus import MessageBus
from cipher_edge.core.models import (
    AnalysisCompleteMessage,
    ApprovedTradeMessage,
    TechnicalSignalMessage,
    PortfolioState,
    PerformanceReportMessage,
)
from cipher_edge.strategy_framework.strategy_manager import STRATEGY_REGISTRY

logger = get_logger(__name__)


@tool
def get_available_strategies(query: str) -> List[Dict[str, str]]:
    """
    Returns a list of available trading strategies and their descriptions.
    Use this to find a suitable strategy for the current market conditions
    (e.g., 'trending', 'mean-reversion', 'breakout').
    """
    strategies = []
    for name, class_ref in STRATEGY_REGISTRY.items():
        doc = class_ref.__doc__.strip().split("\n")[0] if class_ref.__doc__ else "No description."
        strategies.append({"name": name, "description": doc})
    return strategies


class TradingDecision(BaseModel):
    """The final decision output from the strategist LLM."""
    strategy_name: str = Field(description="The name of the chosen strategy, e.g., 'EWMACStrategy'.")
    position_sizer_name: str = Field(description="The name of the chosen position sizer, e.g., 'ATRBasedPositionSizer'.")
    stop_manager_name: str = Field(description="The name of the chosen stop manager, e.g., 'ATRStopManager'.")
    direction: str = Field(description="The final trade direction. Must be 'LONG', 'SHORT', or 'HOLD'.")
    rationale: str = Field(description="A concise explanation for the decision, synthesizing all inputs.")


class ArbitrationState(TypedDict):
    """Represents the state of the arbitration graph."""
    symbol: str
    news_context: Optional[AnalysisCompleteMessage]
    technical_context: Optional[TechnicalSignalMessage]
    portfolio_context: Optional[PortfolioState]
    performance_context: Optional[Dict[str, Any]]
    final_decision: Optional[TradingDecision]


class StrategyArbitrationAgent:
    """
    Uses a LangGraph state machine to listen for signals, synthesize them,
    select a strategy, and publish a final, approved trade.
    """
    def __init__(self):
        self.message_bus = MessageBus()
        self.config = settings.get_strategy_params("StrategyArbitrationAgent")
        self.llm_model = self.config.get("llm_model", "qwen3:8b")
        self.max_signal_age = timedelta(minutes=self.config.get("max_signal_age_minutes", 120))
        
        # In-memory state
        self.state_cache: Dict[str, ArbitrationState] = {}
        self.current_portfolio_state: Optional[PortfolioState] = None
        self.performance_report: Optional[Dict[str, Any]] = None
        
        self.graph = self._build_graph()

    def _build_graph(self) -> StateGraph:
        """Builds the LangGraph state machine."""
        graph = StateGraph(ArbitrationState)
        graph.add_node("strategist", self._run_strategist)
        graph.add_node("publish_trade", self._publish_trade)
        
        graph.set_entry_point("strategist")
        graph.add_conditional_edges(
            "strategist",
            self._should_publish,
            {"continue": "publish_trade", "end": END},
        )
        graph.add_edge("publish_trade", END)
        
        return graph.compile()

    def _get_strategist_agent(self):
        """Creates the LangChain agent that makes the core decision."""
        prompt = ChatPromptTemplate.from_messages([
            ("system", "You are a senior quantitative strategist managing a trading portfolio. Your primary goal is capital preservation. Your task is to decide on a trading action for {symbol} by synthesizing all available data. First, review available strategies with `get_available_strategies`. Then, considering your portfolio, past performance, and current market signals, select the most prudent strategy, position sizer, and stop manager, and provide your final, structured decision. Strongly penalize strategies with poor recent performance."),
            ("human", "Here is the available data:\n\n**1. Current Portfolio State:**\n{portfolio_context}\n\n**2. Historical Performance Report (Your own trades):**\n{performance_context}\n\n**3. News Analysis:**\n{news_context}\n\n**4. Technical Analysis:**\n{tech_context}\n\nGiven your existing exposure and all this data, what is the most prudent action? Provide your structured decision and rationale."),
        ])
        llm = ChatOllama(model=self.llm_model, temperature=0.2)
        tools = [get_available_strategies]
        structured_llm = llm.with_structured_output(TradingDecision)
        return prompt | structured_llm

    def _should_publish(self, state: ArbitrationState) -> str:
        """Decides if the strategist's decision is actionable."""
        if state.get("final_decision") and state["final_decision"].direction in ["LONG", "SHORT"]:
            return "continue"
        return "end"

    async def _run_strategist(self, state: ArbitrationState) -> Dict[str, Any]:
        """The core node that invokes the LLM to make a decision."""
        logger.info(f"Strategist running for {state['symbol']}...")
        strategist = self._get_strategist_agent()
        news_summary = f"Summary: {state['news_context'].summary}, Importance: {state['news_context'].market_importance}/10"
        tech_summary = f"Signal: {state['technical_context'].signal}, Confidence: {state['technical_context'].confidence:.2f}"
        
        portfolio_summary = "No current portfolio state available."
        if self.current_portfolio_state:
            active_symbols = list(self.current_portfolio_state.active_trades.keys())
            portfolio_summary = (
                f"You are managing a portfolio with ${self.current_portfolio_state.cash:,.2f} in cash. "
                f"Total value is ${self.current_portfolio_state.total_value:,.2f}. "
                f"Active positions: {active_symbols if active_symbols else 'None'}."
            )
        
        performance_summary = "No performance data available yet."
        if self.performance_report:
            performance_summary = json.dumps(self.performance_report, indent=2)

        try:
            decision: TradingDecision = await strategist.ainvoke({
                "symbol": state["symbol"],
                "portfolio_context": portfolio_summary,
                "performance_context": performance_summary,
                "news_context": news_summary,
                "tech_context": tech_summary
            })
            logger.info(f"Strategist decision for {state['symbol']}: {decision.direction} using {decision.strategy_name}")
            return {"final_decision": decision}
        except Exception as e:
            logger.error(f"Error in strategist agent for {state['symbol']}: {e}")
            return {"final_decision": None}

    async def _publish_trade(self, state: ArbitrationState) -> Dict[str, Any]:
        """Publishes the final, approved trade to the message bus."""
        decision = state["final_decision"]
        trade_msg = ApprovedTradeMessage(
            symbol=state["symbol"],
            direction=decision.direction,
            strategy_name=decision.strategy_name,
            position_sizer_name=decision.position_sizer_name,
            stop_manager_name=decision.stop_manager_name,
            rationale=decision.rationale
        )
        await self.message_bus.publish("trades:approved", trade_msg)
        logger.warning(f"PUBLISHED TRADE ORDER for {state['symbol']}: {decision.direction}")
        return {}

    async def _process_signal(self, symbol: str):
        """Checks if conditions are met to run the graph for a symbol."""
        now = datetime.now(timezone.utc)
        news = self.state_cache[symbol].get("news_context")
        tech = self.state_cache[symbol].get("technical_context")

        if news and tech and (now - news.timestamp < self.max_signal_age):
            state_to_run = self.state_cache[symbol].copy()
            state_to_run['portfolio_context'] = self.current_portfolio_state
            state_to_run['performance_context'] = self.performance_report
            self.state_cache[symbol] = {"symbol": symbol}
            await self.graph.ainvoke(state_to_run)

    async def _news_listener(self):
        async for msg in self.message_bus.subscribe("analysis:complete"):
            if isinstance(msg, AnalysisCompleteMessage) and msg.primary_symbol != "NONE":
                if msg.primary_symbol not in self.state_cache:
                    self.state_cache[msg.primary_symbol] = {"symbol": msg.primary_symbol}
                self.state_cache[msg.primary_symbol]["news_context"] = msg
                await self._process_signal(msg.primary_symbol)

    async def _tech_listener(self):
        async for msg in self.message_bus.subscribe("signals:technical"):
            if isinstance(msg, TechnicalSignalMessage):
                if msg.symbol not in self.state_cache:
                    self.state_cache[msg.symbol] = {"symbol": msg.symbol}
                self.state_cache[msg.symbol]["technical_context"] = msg
                await self._process_signal(msg.symbol)

    async def _portfolio_listener(self):
        async for msg in self.message_bus.subscribe("portfolio:state_updates"):
            if isinstance(msg, PortfolioState):
                self.current_portfolio_state = msg
                logger.debug(f"Arbitration agent updated with portfolio state: TV=${msg.total_value:,.2f}")

    async def _performance_listener(self):
        async for msg in self.message_bus.subscribe("performance:report"):
            if isinstance(msg, PerformanceReportMessage):
                self.performance_report = msg.report_data
                logger.info("Arbitration agent updated with new performance report.")

    async def run(self):
        logger.info("Strategy Arbitration Agent is running...")
        news_task = asyncio.create_task(self._news_listener())
        tech_task = asyncio.create_task(self._tech_listener())
        portfolio_task = asyncio.create_task(self._portfolio_listener())
        performance_task = asyncio.create_task(self._performance_listener())
        try:
            await asyncio.gather(news_task, tech_task, portfolio_task, performance_task)
        except asyncio.CancelledError:
            news_task.cancel()
            tech_task.cancel()
            portfolio_task.cancel()
            performance_task.cancel()
            logger.info("Strategy Arbitration Agent cancelled.")