import asyncio
from cipher_edge.core.message_bus import MessageBus
from cipher_edge.core.models import (
    NewArticleFoundMessage,
    AnalysisCompleteMessage,
    Article,
    AnalysisResult,
    Entity,
    Topic,
    Emotion,
)
from cipher_edge.ai_market_intelligence.processor import NewsProcessor, FullLLMAnalysis
from cipher_edge.data_handling.database_manager import DatabaseManager
from cipher_edge.app_logger import get_logger

logger = get_logger(__name__)


class NewsIngestionAgent:
    """
    Subscribes to new article notifications, orchestrates their processing,
    and saves the raw article and its analysis to the database.
    """

    def __init__(self, model_name: str = "qwen3:8b"):
        self.message_bus = MessageBus()
        self.db_manager = DatabaseManager()
        self.processor = NewsProcessor(model_name=model_name)
        logger.info("NewsIngestionAgent initialized.")

    async def run(self):
        """Starts the agent's main loop to listen for and process articles."""
        logger.info("News Ingestion Agent is running and waiting for articles...")
        try:
            async for message in self.message_bus.subscribe("articles:new"):
                if isinstance(message, NewArticleFoundMessage):
                    await self._handle_new_article(message)
        except asyncio.CancelledError:
            logger.info("News Ingestion Agent task cancelled.")
        finally:
            self.db_manager.close()
            await self.processor.close()

    async def _handle_new_article(self, msg: NewArticleFoundMessage):
        """Processes a single new article message."""
        logger.info(f"Ingestion Agent received article: {msg.article_title}")

        # 1. Save the base article to the database first
        db_article = Article(
            article_id=msg.article_id,
            feed_id=msg.feed_id,
            title=msg.article_title,
            pub_date=msg.publication_date,
            link=msg.article_url,
            summary_rss=msg.summary_rss,
        )
        self.db_manager.add_article(db_article)

        # 2. Process the article to get full analysis
        analysis_result = await self.processor.process_article(db_article)

        if analysis_result:
            logger.info(f"Analysis complete for article: {msg.article_id}")
            await self._save_analysis(msg.article_id, msg.source_name, analysis_result)
        else:
            logger.warning(f"Analysis failed for article: {msg.article_id}")

    async def _save_analysis(self, article_id: str, source_name: str, analysis: FullLLMAnalysis):
        """Saves the structured analysis to the database."""
        source_authority = self.processor.source_authority_map.get(source_name, 5)

        db_analysis = AnalysisResult(article_id=article_id, **analysis.dict())
        db_analysis.source_authority_score = source_authority

        db_entities = [Entity(article_id=article_id, **e.dict()) for e in analysis.entities]
        db_topics = [Topic(article_id=article_id, **t.dict()) for t in analysis.topics]
        db_emotions = [Emotion(article_id=article_id, **em.dict()) for em in analysis.emotions]

        try:
            self.db_manager.add_analysis_results(db_analysis, db_entities, db_topics, db_emotions)
            
            # Publish a notification that analysis is complete for this article
            # For simplicity, we only include the most important details in the message
            primary_symbol = "NONE"
            if analysis.entities:
                 primary_symbol = next((e.entity_ticker for e in analysis.entities if e.is_primary_entity and e.entity_ticker), analysis.entities[0].entity_ticker or "NONE")

            complete_msg = AnalysisCompleteMessage(
                article_id=article_id,
                symbol=primary_symbol,
                market_importance=analysis.market_importance_score,
                summary=analysis.summary
            )
            await self.message_bus.publish("analysis:complete", complete_msg)

        except Exception as e:
            logger.error(f"Failed to save analysis for article {article_id}: {e}")