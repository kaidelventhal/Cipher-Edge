import asyncio
import hashlib
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set

import aiohttp
import feedparser
from pydantic import BaseModel

from cipher_edge.ai_market_intelligence.processor import (FullLLMAnalysis,
                                                          NewsProcessor)
from cipher_edge.app_logger import get_logger
from cipher_edge.config.settings import settings
from cipher_edge.core.message_bus import MessageBus
from cipher_edge.core.models import (AnalysisCompleteMessage, AnalysisResult,
                                     Article, Emotion, Entity, Feed, Topic)
from cipher_edge.data_handling.database_manager import DatabaseManager

logger = get_logger(__name__)

class NewsAnalystAgent:
    """
    A comprehensive agent that:
    1. Performs a one-time historical fill of recent news on startup.
    2. Monitors RSS feeds for new articles.
    3. Scrapes, processes, and analyzes new articles using an LLM.
    4. Saves all raw and analyzed data to the database.
    5. Publishes a summary `AnalysisCompleteMessage` for other agents.
    """

    def __init__(self):
        if not settings:
            raise ValueError("Settings not loaded.")
        self.message_bus = MessageBus()
        self.db_manager = DatabaseManager()
        self.config = settings.get_strategy_params("NewsAnalystAgent")
        self.processor = NewsProcessor(model_name=self.config.get("llm_model", "qwen3:8b"))
        self.rss_feeds: List[Dict[str, str]] = settings.rss_feeds
        self.check_interval: int = self.config.get("check_interval_seconds", 600)
        self.seen_articles: Set[str] = set()
        self.session: Optional[aiohttp.ClientSession] = None
        self.processing_semaphore = asyncio.Semaphore(4)

    @staticmethod
    def _get_id_hash(url: str) -> str:
        return hashlib.sha256(url.encode("utf-8")).hexdigest()

    def _sync_feeds_to_db(self):
        try:
            feed_models = [
                Feed(feed_id=self._get_id_hash(feed["url"]), feed_url=feed["url"], title=feed["name"])
                for feed in self.rss_feeds
            ]
            self.db_manager.sync_feeds(feed_models)
        except Exception as e:
            logger.error(f"Failed to sync RSS feeds to the database: {e}")

    async def _fetch_feed_content(self, feed_info: Dict[str, str]) -> Optional[Dict]:
        """Fetches and parses a single RSS feed, returning the parsed content."""
        name, url = feed_info["name"], feed_info["url"]
        try:
            if not self.session or self.session.closed: return None
            headers = {"User-Agent": "CipherEdge/1.0"}
            async with self.session.get(url, timeout=20, headers=headers) as response:
                response.raise_for_status()
                content = await response.text()
            return feedparser.parse(content)
        except Exception as e:
            logger.error(f"Error fetching feed '{name}' ({url}): {e}", exc_info=False)
            return None

    async def _handle_new_article(self, entry: Any, feed_id: str, source_name: str):
        """Processes a single article entry from a feed, controlled by the semaphore."""
        async with self.processing_semaphore:
            article_id = self._get_id_hash(entry.link)
            if article_id in self.seen_articles:
                return

            self.seen_articles.add(article_id)
            publication_date = None
            if hasattr(entry, "published_parsed") and entry.published_parsed:
                try:
                    publication_date = datetime(*entry.published_parsed[:6], tzinfo=timezone.utc)
                except (TypeError, ValueError): pass

            db_article = Article(
                article_id=article_id, feed_id=feed_id,
                title=entry.title, pub_date=publication_date,
                link=entry.link, summary_rss=getattr(entry, "summary", None)
            )
            self.db_manager.add_article(db_article)
            logger.info(f"New article found & saved: '{entry.title}'")

            analysis_result = await self.processor.process_article(db_article)
            if analysis_result:
                await self._save_and_publish_analysis(article_id, source_name, analysis_result)

    async def _save_and_publish_analysis(self, article_id: str, source_name: str, analysis: FullLLMAnalysis):
        source_authority = self.processor.source_authority_map.get(source_name, 5)
        db_analysis = AnalysisResult(article_id=article_id, **analysis.dict())
        db_analysis.source_authority_score = source_authority

        db_entities = [Entity(article_id=article_id, **e.dict()) for e in analysis.entities]
        db_topics = [Topic(article_id=article_id, **t.dict()) for t in analysis.topics]
        db_emotions = [Emotion(article_id=article_id, **em.dict()) for em in analysis.emotions]

        self.db_manager.add_analysis_results(db_analysis, db_entities, db_topics, db_emotions)
        logger.info(f"Full analysis saved for article {article_id}")
        
        primary_symbol = "NONE"
        if analysis.entities:
            primary_entity = next((e for e in analysis.entities if e.is_primary_entity and e.entity_ticker), None)
            if not primary_entity and analysis.entities[0].entity_ticker:
                primary_entity = analysis.entities[0]
            if primary_entity:
                primary_symbol = primary_entity.entity_ticker

        complete_msg = AnalysisCompleteMessage(
            article_id=article_id, primary_symbol=primary_symbol,
            market_importance=analysis.market_importance_score, summary=analysis.summary
        )
        await self.message_bus.publish("analysis:complete", complete_msg)

    async def _initial_historical_fill(self):
        """On startup, fetch and process recent articles from all feeds concurrently but safely."""
        logger.info("News Analyst: Starting initial historical fill of recent articles...")
        logger.warning("This one-time process may take several minutes and will make many LLM calls.")
        
        fetch_tasks = [self._fetch_feed_content(feed) for feed in self.rss_feeds]
        parsed_feeds = await asyncio.gather(*fetch_tasks)

        processing_tasks = []
        for feed_content, feed_info in zip(parsed_feeds, self.rss_feeds):
            if not feed_content or not feed_content.entries:
                continue
            
            feed_id = self._get_id_hash(feed_info["url"])
            for entry in feed_content.entries[:10]:
                if hasattr(entry, "link") and hasattr(entry, "title"):
                    task = asyncio.create_task(self._handle_new_article(entry, feed_id, feed_info["name"]))
                    processing_tasks.append(task)
        
        await asyncio.gather(*processing_tasks)
        logger.info("Initial historical fill complete.")


    async def run(self):
        self.session = aiohttp.ClientSession()
        self._sync_feeds_to_db()
        
        self.seen_articles = self.db_manager.get_all_article_ids()
        logger.info(f"Initialized News Analyst with {len(self.seen_articles)} previously processed articles from DB.")

        await self._initial_historical_fill()

        logger.info(f"News Analyst started. Monitoring for new articles every {self.check_interval}s.")
        while True:
            try:
                for feed in self.rss_feeds:
                    parsed_feed = await self._fetch_feed_content(feed)
                    if parsed_feed and parsed_feed.entries:
                        feed_id = self._get_id_hash(feed["url"])
                        for entry in parsed_feed.entries:
                            if hasattr(entry, "link") and hasattr(entry, "title"):
                                await self._handle_new_article(entry, feed_id, feed["name"])
                
                await asyncio.sleep(self.check_interval)
            except asyncio.CancelledError:
                logger.info("News Analyst Agent task cancelled.")
                break
        
        if self.session and not self.session.closed:
            await self.session.close()
        self.db_manager.close()