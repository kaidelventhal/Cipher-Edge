# cipher_edge/data_handling/database_manager.py
import json
import sqlite3
from datetime import UTC, datetime, timezone
from typing import Any, Dict, List, Optional, Set

from cipher_edge.app_logger import get_logger
from cipher_edge.core.enums import OrderSide
from cipher_edge.core.models import (
    AnalysisResult,
    Article,
    BarData,
    Emotion,
    Entity,
    Feed,
    Topic,
    Trade,
)

logger = get_logger(__name__)


class DatabaseManager:
    """
    Manages local storage of core data.
    Phase 1: Redesigned to include tables for the news analysis pipeline.
    """

    def __init__(self, db_name: str = "cipher_edge_data.db"):
        self.db_name = db_name
        self.conn: Optional[sqlite3.Connection] = None
        self._connect()
        self._create_tables()

    def _connect(self):
        try:
            self.conn = sqlite3.connect(self.db_name, detect_types=sqlite3.PARSE_COLNAMES)
            self.conn.row_factory = sqlite3.Row
            # Enable foreign key constraint enforcement
            self.conn.execute("PRAGMA foreign_keys = ON;")
            logger.info(f"Successfully connected to database: {self.db_name}")
        except sqlite3.Error as e:
            logger.error(f"Error connecting to database {self.db_name}: {e}")
            self.conn = None

    def _create_tables(self):
        if not self.conn:
            logger.error("Cannot create tables, no database connection.")
            return
        try:
            cursor = self.conn.cursor()

            # --- Existing Tables ---
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS bar_data (
                    timestamp TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    open REAL NOT NULL,
                    high REAL NOT NULL,
                    low REAL NOT NULL,
                    close REAL NOT NULL,
                    volume REAL NOT NULL,
                    funding_rate REAL,
                    PRIMARY KEY (timestamp, symbol, timeframe)
                )
            """
            )
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS funding_rates (
                    timestamp TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    funding_rate REAL,
                    PRIMARY KEY (timestamp, symbol)
                )
            """
            )

            # --- Phase 1: New Tables for News Analysis ---
            # feeds Table
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS feeds (
                    feed_id TEXT PRIMARY KEY,
                    feed_url TEXT UNIQUE NOT NULL,
                    title TEXT,
                    last_checked DATETIME,
                    update_frequency_minutes INTEGER,
                    is_active BOOLEAN
                )
            """
            )

            # articles Table
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS articles (
                    article_id TEXT PRIMARY KEY,
                    feed_id TEXT,
                    title TEXT,
                    author TEXT,
                    pub_date DATETIME,
                    link TEXT UNIQUE NOT NULL,
                    summary_rss TEXT,
                    full_content TEXT,
                    llm_processed_at DATETIME,
                    llm_model TEXT,
                    FOREIGN KEY (feed_id) REFERENCES feeds (feed_id)
                )
            """
            )

            # analysis_results Table
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS analysis_results (
                    analysis_id TEXT PRIMARY KEY,
                    article_id TEXT UNIQUE,
                    overall_polarity_score REAL,
                    subjectivity_score REAL,
                    market_importance_score INTEGER,
                    impact_score INTEGER,
                    source_authority_score INTEGER,
                    trade_action_recommendation TEXT,
                    FOREIGN KEY (article_id) REFERENCES articles (article_id)
                )
            """
            )

            # entities Table
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS entities (
                    entity_id TEXT PRIMARY KEY,
                    article_id TEXT,
                    entity_name TEXT,
                    entity_ticker TEXT,
                    entity_polarity_score REAL,
                    is_primary_entity BOOLEAN,
                    FOREIGN KEY (article_id) REFERENCES articles (article_id)
                )
            """
            )

            # topics Table
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS topics (
                    topic_id TEXT PRIMARY KEY,
                    article_id TEXT,
                    topic_name TEXT,
                    confidence_score REAL,
                    FOREIGN KEY (article_id) REFERENCES articles (article_id)
                )
            """
            )

            # emotions Table
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS emotions (
                    emotion_id TEXT PRIMARY KEY,
                    article_id TEXT,
                    emotion_label TEXT,
                    emotion_score REAL,
                    FOREIGN KEY (article_id) REFERENCES articles (article_id)
                )
            """
            )

            # Phase 5: New Table for Trade Logging
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS trades_log (
                    trade_id TEXT PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    entry_price REAL,
                    exit_price REAL,
                    size REAL,
                    pnl REAL,
                    entry_timestamp DATETIME,
                    exit_timestamp DATETIME,
                    strategy_used TEXT
                );
                """
            )

            self.conn.commit()
            logger.info("All tables checked/created successfully.")
        except sqlite3.Error as e:
            logger.error(f"Error creating tables: {e}")

    def _to_iso_format(self, dt: Optional[datetime]) -> Optional[str]:
        if dt is None:
            return None
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        else:
            dt = dt.astimezone(UTC)
        return dt.isoformat()

    def _from_iso_format(self, iso_str: Optional[str]) -> Optional[datetime]:
        if iso_str is None:
            return None
        try:
            dt = datetime.fromisoformat(iso_str)
            if dt.tzinfo is None:
                return dt.replace(tzinfo=UTC)
            return dt.astimezone(UTC)
        except ValueError:
            return None
    
    def get_all_article_ids(self) -> Set[str]:
        """Retrieves a set of all article_ids from the database."""
        if not self.conn:
            return set()
        try:
            cursor = self.conn.cursor()
            cursor.execute("SELECT article_id FROM articles")
            rows = cursor.fetchall()
            return {row["article_id"] for row in rows}
        except sqlite3.Error as e:
            logger.error(f"Error retrieving article IDs: {e}", exc_info=True)
            return set()


    def sync_feeds(self, feeds: List[Feed]):
        if not self.conn or not feeds:
            return
        try:
            cursor = self.conn.cursor()
            data_to_insert = [
                (
                    f.feed_id,
                    f.feed_url,
                    f.title,
                    self._to_iso_format(f.last_checked),
                    f.update_frequency_minutes,
                    f.is_active,
                )
                for f in feeds
            ]
            cursor.executemany(
                """
                INSERT OR IGNORE INTO feeds (feed_id, feed_url, title, last_checked, update_frequency_minutes, is_active)
                VALUES (?, ?, ?, ?, ?, ?)
            """,
                data_to_insert,
            )
            self.conn.commit()
            logger.info(f"Synced {len(feeds)} feeds with the database.")
        except sqlite3.Error as e:
            logger.error(f"Error syncing feeds to database: {e}", exc_info=True)

    def add_article(self, article: Article):
        if not self.conn:
            return
        try:
            cursor = self.conn.cursor()
            data_to_insert = (
                article.article_id,
                article.feed_id,
                article.title,
                article.author,
                self._to_iso_format(article.pub_date),
                article.link,
                article.summary_rss,
                article.full_content,
                self._to_iso_format(article.llm_processed_at),
                article.llm_model,
            )
            cursor.execute(
                """
                INSERT OR IGNORE INTO articles (article_id, feed_id, title, author, pub_date, link, summary_rss, full_content, llm_processed_at, llm_model)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
                data_to_insert,
            )
            self.conn.commit()
            logger.debug(f"Article '{article.title}' inserted or ignored.")
        except sqlite3.Error as e:
            logger.error(f"Error adding article: {e}", exc_info=True)
            raise

    def add_analysis_results(
        self, results: AnalysisResult, entities: List[Entity], topics: List[Topic], emotions: List[Emotion]
    ):
        if not self.conn:
            return
        try:
            cursor = self.conn.cursor()
            cursor.execute(
                """
                INSERT OR REPLACE INTO analysis_results
                (analysis_id, article_id, overall_polarity_score, subjectivity_score,
                market_importance_score, impact_score, source_authority_score, trade_action_recommendation)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
                (
                    results.analysis_id,
                    results.article_id,
                    results.overall_polarity_score,
                    results.subjectivity_score,
                    results.market_importance_score,
                    results.impact_score,
                    results.source_authority_score,
                    results.trade_action_recommendation,
                ),
            )
            if entities:
                entities_to_insert = [
                    (e.entity_id, e.article_id, e.entity_name, e.entity_ticker, e.entity_polarity_score, e.is_primary_entity)
                    for e in entities
                ]
                cursor.executemany("INSERT INTO entities VALUES (?, ?, ?, ?, ?, ?)", entities_to_insert)
            if topics:
                topics_to_insert = [(t.topic_id, t.article_id, t.topic_name, t.confidence_score) for t in topics]
                cursor.executemany("INSERT INTO topics VALUES (?, ?, ?, ?)", topics_to_insert)
            if emotions:
                emotions_to_insert = [(em.emotion_id, em.article_id, em.emotion_label, em.emotion_score) for em in emotions]
                cursor.executemany("INSERT INTO emotions VALUES (?, ?, ?, ?)", emotions_to_insert)

            cursor.execute(
                """
                UPDATE articles
                SET llm_processed_at = ?
                WHERE article_id = ?
            """,
                (self._to_iso_format(datetime.now(timezone.utc)), results.article_id),
            )

            self.conn.commit()
            logger.info(f"Successfully added full analysis for article_id: {results.article_id}")

        except sqlite3.Error as e:
            logger.error(f"Error adding analysis results for article {results.article_id}: {e}", exc_info=True)
            self.conn.rollback()

    def store_bar_data(self, bar_data_list: List[BarData]):
        if not self.conn:
            return
        if not bar_data_list:
            return
        try:
            cursor = self.conn.cursor()
            data_to_insert = [
                (
                    self._to_iso_format(bd.timestamp),
                    bd.symbol,
                    bd.timeframe,
                    bd.open,
                    bd.high,
                    bd.low,
                    bd.close,
                    bd.volume,
                    bd.funding_rate,
                )
                for bd in bar_data_list
            ]
            cursor.executemany(
                """
                INSERT OR REPLACE INTO bar_data
                (timestamp, symbol, timeframe, open, high, low, close, volume, funding_rate)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
                data_to_insert,
            )
            self.conn.commit()
            logger.info(f"Stored/Replaced {len(data_to_insert)} bar data entries.")
        except Exception as e:
            logger.error(f"Error storing bar data: {e}", exc_info=True)

    def retrieve_bar_data(
        self, symbol: str, timeframe: str, start_date: Optional[datetime] = None, end_date: Optional[datetime] = None
    ) -> List[BarData]:
        if not self.conn:
            return []
        try:
            cursor = self.conn.cursor()
            query = "SELECT * FROM bar_data WHERE symbol = ? AND timeframe = ?"
            params = [symbol, timeframe]
            if start_date:
                query += " AND timestamp >= ?"
                params.append(self._to_iso_format(start_date))
            if end_date:
                query += " AND timestamp <= ?"
                params.append(self._to_iso_format(end_date))
            query += " ORDER BY timestamp ASC"

            cursor.execute(query, tuple(params))
            rows = cursor.fetchall()
            return [
                BarData(timestamp=self._from_iso_format(row["timestamp"]), **{k: row[k] for k in row.keys() if k != "timestamp"})
                for row in rows
                if self._from_iso_format(row["timestamp"])
            ]
        except Exception as e:
            logger.error(f"Error retrieving bar data: {e}", exc_info=True)
            return []

    def store_funding_rates(self, funding_rate_list: List[Dict[str, Any]]):
        if not self.conn or not funding_rate_list:
            return
        try:
            cursor = self.conn.cursor()
            data_to_insert = [
                (
                    self._to_iso_format(datetime.fromtimestamp(fr["timestamp"] / 1000, tz=timezone.utc)),
                    fr["symbol"],
                    fr["fundingRate"],
                )
                for fr in funding_rate_list
            ]
            cursor.executemany(
                """
                INSERT OR REPLACE INTO funding_rates (timestamp, symbol, funding_rate)
                VALUES (?, ?, ?)
            """,
                data_to_insert,
            )
            self.conn.commit()
            logger.info(f"Stored/Replaced {len(data_to_insert)} funding rate entries.")
        except Exception as e:
            logger.error(f"Error storing funding rates: {e}", exc_info=True)

    def retrieve_funding_rates(self, symbol: str, start_date: datetime, end_date: datetime) -> List[Dict[str, Any]]:
        if not self.conn:
            return []
        try:
            cursor = self.conn.cursor()
            query = "SELECT * FROM funding_rates WHERE symbol = ? AND timestamp >= ? AND timestamp <= ? ORDER BY timestamp ASC"
            params = (symbol, self._to_iso_format(start_date), self._to_iso_format(end_date))
            cursor.execute(query, params)
            rows = cursor.fetchall()
            return [
                {
                    "timestamp": self._from_iso_format(row["timestamp"]).timestamp() * 1000,
                    "symbol": row["symbol"],
                    "fundingRate": row["funding_rate"],
                }
                for row in rows
            ]
        except Exception as e:
            logger.error(f"Error retrieving funding rates: {e}", exc_info=True)
            return []

    def get_analysis_data_for_symbols(
        self, symbols: List[str], start_date: datetime, end_date: datetime
    ) -> List[Dict[str, Any]]:
        if not self.conn or not symbols:
            return []
        try:
            cursor = self.conn.cursor()
            query = """
                SELECT a.pub_date, ar.overall_polarity_score, ar.market_importance_score
                FROM analysis_results ar
                JOIN articles a ON ar.article_id = a.article_id
                JOIN entities e ON a.article_id = e.article_id
                WHERE e.entity_ticker IN ({seq}) AND a.pub_date BETWEEN ? AND ?
                ORDER BY a.pub_date ASC;
            """.format(seq=','.join(['?']*len(symbols)))

            params = symbols + [self._to_iso_format(start_date), self._to_iso_format(end_date)]
            
            cursor.execute(query, tuple(params))
            rows = cursor.fetchall()

            results = []
            for row in rows:
                results.append({
                    "timestamp": self._from_iso_format(row["pub_date"]),
                    "overall_polarity_score": row["overall_polarity_score"],
                    "market_importance_score": row["market_importance_score"]
                })
            
            logger.info(f"Retrieved {len(results)} analysis data points for symbols {symbols}.")
            return results

        except sqlite3.Error as e:
            logger.error(f"Error retrieving analysis data for symbols {symbols}: {e}", exc_info=True)
            return []
    
    def log_completed_trade(self, trade: Trade, strategy_used: str):
        if not self.conn:
            return
        try:
            cursor = self.conn.cursor()
            direction = "LONG" if trade.side == OrderSide.BUY else "SHORT"
            data_to_insert = (
                trade.id, trade.symbol, direction,
                trade.entry_price, trade.exit_price, trade.amount, trade.pnl,
                self._to_iso_format(trade.entry_timestamp),
                self._to_iso_format(trade.exit_timestamp),
                strategy_used
            )
            cursor.execute(
                """
                INSERT OR REPLACE INTO trades_log 
                (trade_id, symbol, direction, entry_price, exit_price, size, pnl, 
                 entry_timestamp, exit_timestamp, strategy_used)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                data_to_insert
            )
            self.conn.commit()
            logger.info(f"Logged completed trade {trade.id} for strategy {strategy_used}.")
        except sqlite3.Error as e:
            logger.error(f"Error logging completed trade {trade.id}: {e}", exc_info=True)

    def get_performance_by_strategy(self) -> Dict[str, Dict[str, Any]]:
        if not self.conn:
            return {}
        try:
            cursor = self.conn.cursor()
            query = """
                SELECT
                    strategy_used,
                    COUNT(*) AS total_trades,
                    SUM(CASE WHEN pnl > 0 THEN 1 ELSE 0 END) AS winning_trades,
                    SUM(pnl) AS total_pnl,
                    SUM(CASE WHEN pnl > 0 THEN pnl ELSE 0 END) AS gross_profit,
                    ABS(SUM(CASE WHEN pnl < 0 THEN pnl ELSE 0 END)) AS gross_loss
                FROM trades_log
                GROUP BY strategy_used;
            """
            cursor.execute(query)
            rows = cursor.fetchall()
            
            performance_data = {}
            for row in rows:
                strategy = row['strategy_used']
                gross_loss = row['gross_loss'] if row['gross_loss'] is not None else 0
                profit_factor = row['gross_profit'] / gross_loss if gross_loss > 0 else 0
                
                performance_data[strategy] = {
                    "total_trades": row['total_trades'],
                    "win_rate": row['winning_trades'] / row['total_trades'] if row['total_trades'] > 0 else 0,
                    "total_pnl": row['total_pnl'],
                    "profit_factor": profit_factor
                }
            return performance_data
        except sqlite3.Error as e:
            logger.error(f"Error getting performance by strategy: {e}", exc_info=True)
            return {}

    def close(self):
        if self.conn:
            self.conn.close()
            logger.info("Database connection closed.")
            self.conn = None

    def __del__(self):
        self.close()