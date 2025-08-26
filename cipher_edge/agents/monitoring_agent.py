import asyncio
import json
import queue
import threading
import time
from datetime import datetime, timezone
from typing import Dict, List, Any

import pandas as pd
import streamlit as st
from redis import Redis
from redis.exceptions import ConnectionError

from cipher_edge.core.models import (
    AnalysisCompleteMessage,
    ApprovedTradeMessage,
    PortfolioState,
    TechnicalSignalMessage,
)

# --- Streamlit Page Configuration ---
st.set_page_config(layout="wide", page_title="Kamikaze Komodo Monitor")

# --- Thread-Safe Queue for Cross-Thread Communication ---
MESSAGE_QUEUE = queue.Queue()

# --- Redis Connection Setup ---
def get_redis_client() -> Redis:
    try:
        # Assuming Redis is running on localhost, adjust if needed
        client = Redis(host='localhost', port=6379, db=0, decode_responses=True)
        client.ping()
        return client
    except ConnectionError:
        st.error("Could not connect to Redis. Please ensure the Redis server is running.")
        return None

# --- Session State Initialization ---
def initialize_state():
    if 'portfolio_state' not in st.session_state:
        st.session_state.portfolio_state = {}
    if 'decision_log' not in st.session_state:
        st.session_state.decision_log = []
    if 'tech_signals' not in st.session_state:
        st.session_state.tech_signals = []
    if 'news_analyses' not in st.session_state:
        st.session_state.news_analyses = []

# --- Redis Subscriber Thread ---
class RedisSubscriber(threading.Thread):
    def __init__(self, redis_client: Redis, msg_queue: queue.Queue):
        super().__init__()
        self.redis_client = redis_client
        self.pubsub = self.redis_client.pubsub(ignore_subscribe_messages=True)
        self.channels = [
            "portfolio:state_updates",
            "signals:technical",
            "analysis:complete",
            "trades:approved"
        ]
        self.msg_queue = msg_queue
        self._stop_event = threading.Event()

    def run(self):
        self.pubsub.subscribe(*self.channels)
        for message in self.pubsub.listen():
            if self._stop_event.is_set():
                break
            try:
                # Instead of modifying st.session_state, put the message in the queue
                self.msg_queue.put(message)
            except Exception as e:
                print(f"Error in Redis subscriber thread: {e}")

    def stop(self):
        self._stop_event.set()
        self.pubsub.unsubscribe()
        self.pubsub.close()

# --- Function to process messages from the queue in the main thread ---
def process_queue():
    while not MESSAGE_QUEUE.empty():
        message = MESSAGE_QUEUE.get()
        try:
            channel = message['channel']
            data = json.loads(message['data'])
            
            if channel == "portfolio:state_updates":
                st.session_state.portfolio_state = data
            elif channel == "trades:approved":
                st.session_state.decision_log.insert(0, data)
            elif channel == "signals:technical":
                st.session_state.tech_signals.insert(0, data)
            elif channel == "analysis:complete":
                st.session_state.news_analyses.insert(0, data)
        except (json.JSONDecodeError, KeyError) as e:
            print(f"Error processing message from queue: {e}")


# --- Main App ---
def main():
    st.title("🦎 Kamikaze Komodo - Agent Monitor")

    initialize_state()
    redis_client = get_redis_client()

    if redis_client:
        if 'subscriber_thread' not in st.session_state or not st.session_state.subscriber_thread.is_alive():
            subscriber = RedisSubscriber(redis_client, MESSAGE_QUEUE)
            subscriber.daemon = True
            subscriber.start()
            st.session_state.subscriber_thread = subscriber
    
    # Process any messages that the background thread has put in the queue
    process_queue()

    # --- Portfolio State Section ---
    st.header("Portfolio State")
    portfolio_state_data = st.session_state.get('portfolio_state', {})
    
    if portfolio_state_data:
        total_value = portfolio_state_data.get('total_value', 0)
        cash = portfolio_state_data.get('cash', 0)
        active_trades = portfolio_state_data.get('active_trades', {})
        
        unrealized_pnl = 0
        if active_trades:
            # Calculate unrealized PnL from the total value and cash
            asset_entry_value = sum(
                t.get('amount', 0) * t.get('entry_price', 0) 
                for t in active_trades.values()
            )
            unrealized_pnl = total_value - cash - asset_entry_value

        col1, col2, col3 = st.columns(3)
        col1.metric("Total Value (USD)", f"${total_value:,.2f}")
        col2.metric("Cash (USD)", f"${cash:,.2f}")
        col3.metric("Unrealized P&L (USD)", f"${unrealized_pnl:,.2f}")

        if active_trades:
            positions_data = []
            for symbol, trade in active_trades.items():
                positions_data.append({
                    "Symbol": symbol,
                    "Direction": trade.get('side', {}).get('value', 'N/A').upper(),
                    "Size": trade.get('amount', 0),
                    "Entry Price": trade.get('entry_price', 0),
                    "Entry Time": trade.get('entry_timestamp', 'N/A')
                })
            positions_df = pd.DataFrame(positions_data)
            st.dataframe(positions_df, use_container_width=True, hide_index=True)
        else:
            st.info("No active positions.")
    else:
        st.info("Waiting for first portfolio state update...")

    st.divider()

    # --- Decision Log & Live Feeds ---
    col_decision, col_feeds = st.columns([2, 3])

    with col_decision:
        st.header("Decision Log")
        decision_log_data = st.session_state.get('decision_log', [])
        if decision_log_data:
            log_df = pd.DataFrame(decision_log_data).head(20)
            st.dataframe(log_df[['symbol', 'direction', 'rationale']], use_container_width=True, hide_index=True)
        else:
            st.info("No approved trades yet.")

    with col_feeds:
        st.header("Live Signal Feeds")
        feed1, feed2 = st.columns(2)
        
        with feed1:
            st.subheader("Technical Signals")
            tech_signals_data = st.session_state.get('tech_signals', [])
            if tech_signals_data:
                tech_df = pd.DataFrame(tech_signals_data).head(10)
                st.dataframe(tech_df[['symbol', 'signal', 'confidence']], use_container_width=True, hide_index=True)
            else:
                st.info("Waiting for technical signals...")

        with feed2:
            st.subheader("News Analysis")
            news_analyses_data = st.session_state.get('news_analyses', [])
            if news_analyses_data:
                news_df = pd.DataFrame(news_analyses_data).head(10)
                st.dataframe(news_df[['primary_symbol', 'market_importance', 'summary']], use_container_width=True, hide_index=True)
            else:
                st.info("Waiting for news analysis...")
    
    # Use a combination of sleep and rerun to poll for updates
    time.sleep(5)
    st.rerun()

if __name__ == "__main__":
    main()