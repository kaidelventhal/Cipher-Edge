import asyncio
import hashlib
from datetime import datetime, timezone
from typing import Awaitable, Callable, Dict, List, Optional, Set

import aiohttp
import feedparser

from cipher_edge.app_logger import get_logger
from cipher_edge.config.settings import settings
from cipher_edge.core.message_bus import MessageBus
from cipher_edge.core.models import Feed, NewArticleFoundMessage
from cipher_edge.data_handling.database_manager import DatabaseManager


logger = get_logger(__name__)


class NewsListener:
    """
    Asynchronously monitors multiple RSS feeds for new articles and publishes a
    message to the message bus when a new item is detected.
    """

    def __init__(self):
        if not settings:
            raise ValueError("Settings not loaded.")
        self.message_bus = MessageBus()
        self.rss_feeds: List[Dict[str, str]] = settings.rss_feeds
        self.check_interval: int = settings.config.getint('AI_NewsAnalysis', 'NewsListener_Check_Interval_Seconds', fallback=300)
        self.seen_articles: Set[str] = set()
        self.session: Optional[aiohttp.ClientSession] = None
        self._is_first_run = True

    @staticmethod
    def _get_id_hash(url: str) -> str:
        """Creates a consistent SHA256 hash for a URL to use as a unique ID."""
        return hashlib.sha256(url.encode("utf-8")).hexdigest()

    def _sync_feeds_to_db(self):
        db_manager = None
        try:
            db_manager = DatabaseManager()
            feed_models = [
                Feed(feed_id=self._get_id_hash(feed["url"]), feed_url=feed["url"], title=feed["name"])
                for feed in self.rss_feeds
            ]
            db_manager.sync_feeds(feed_models)
        except Exception as e:
            logger.error(f"Failed to sync RSS feeds to the database: {e}")
        finally:
            if db_manager:
                db_manager.close()

    async def _fetch_and_parse_feed(self, feed_info: Dict[str, str], is_initial_run: bool = False):
        name, url = feed_info["name"], feed_info["url"]
        try:
            if not self.session or self.session.closed: return
            headers = {"User-Agent": "CipherEdge/1.0"}
            async with self.session.get(url, timeout=15, headers=headers) as response:
                response.raise_for_status()
                content = await response.text()

            parsed_feed = feedparser.parse(content)
            feed_id = self._get_id_hash(url)

            for entry in parsed_feed.entries:
                if not hasattr(entry, "link") or not hasattr(entry, "title"): continue
                article_id = self._get_id_hash(entry.link)
                if article_id not in self.seen_articles:
                    self.seen_articles.add(article_id)
                    if not is_initial_run:
                        publication_date = None
                        if hasattr(entry, "published_parsed") and entry.published_parsed:
                            try:
                                publication_date = datetime(*entry.published_parsed[:6], tzinfo=timezone.utc)
                            except (TypeError, ValueError): pass

                        message = NewArticleFoundMessage(
                            article_id=article_id,
                            feed_id=feed_id,
                            source_name=name,
                            source_feed_url=url,
                            article_url=entry.link,
                            article_title=entry.title,
                            publication_date=publication_date,
                            summary_rss=getattr(entry, "summary", None),
                        )
                        await self.message_bus.publish("articles:new", message)
                        logger.info(f"Published new article from '{name}': {entry.title}")
        except Exception as e:
            logger.error(f"Error processing feed '{name}' ({url}): {e}", exc_info=False)

    async def run(self):
        """Continuously checks RSS feeds for new articles."""
        self.session = aiohttp.ClientSession()
        self._sync_feeds_to_db()

        if self._is_first_run:
            logger.info("NewsListener starting: Populating initial articles...")
            tasks = [self._fetch_and_parse_feed(feed, is_initial_run=True) for feed in self.rss_feeds]
            await asyncio.gather(*tasks)
            self._is_first_run = False
            logger.info(f"Initial population complete. Found {len(self.seen_articles)} articles.")

        logger.info(f"Starting to monitor {len(self.rss_feeds)} feeds every {self.check_interval}s.")
        while True:
            try:
                tasks = [self._fetch_and_parse_feed(feed) for feed in self.rss_feeds]
                await asyncio.gather(*tasks)
                await asyncio.sleep(self.check_interval)
            except asyncio.CancelledError:
                logger.info("NewsListener task cancelled.")
                break

    async def stop(self):
        if self.session and not self.session.closed:
            await self.session.close()
            logger.info("News listener's HTTP session has been closed.")