import aiohttp
from typing import Optional, Dict, List, Any

from bs4 import BeautifulSoup
from langchain_core.prompts import ChatPromptTemplate
# FIX: Updated Pydantic import to fix deprecation warning
from pydantic import BaseModel, Field
from langchain_ollama.chat_models import ChatOllama

from cipher_edge.app_logger import get_logger
# FIX: Changed import from the obsolete DiscoveredArticle to the correct Article model
from cipher_edge.core.models import Article

logger = get_logger(__name__)

# --- Pydantic Models for Structured LLM Output ---

class LLMEntity(BaseModel):
    entity_name: str = Field(description="The name of the entity (e.g., 'Bitcoin', 'SEC').")
    entity_ticker: Optional[str] = Field(description="The corresponding ticker symbol (e.g., 'BTC', 'ETH').")
    entity_polarity_score: float = Field(description="Sentiment score for this entity in the article, from -1.0 to 1.0.")
    is_primary_entity: bool = Field(description="True if this is the main subject of the article.")

class LLMTopic(BaseModel):
    topic_name: str = Field(description="The category or topic (e.g., 'Regulation', 'DeFi', 'Security Breach').")
    confidence_score: float = Field(description="The LLM's confidence in this topic, from 0.0 to 1.0.")

class LLMEmotion(BaseModel):
    emotion_label: str = Field(description="The emotion name (e.g., 'fear', 'greed', 'excitement', 'uncertainty').")
    emotion_score: float = Field(description="The strength of the emotion, from 0.0 to 1.0.")

class FullLLMAnalysis(BaseModel):
    """The complete structured output from the LLM for a news article."""
    overall_polarity_score: float = Field(description="Continuous value from -1.0 (very bearish) to 1.0 (very bullish).")
    subjectivity_score: float = Field(description="Continuous value from 0.0 (objective) to 1.0 (subjective opinion).")
    impact_score: int = Field(description="Integer from 1 (minor) to 10 (market-moving) rating the event's potential impact.")
    market_importance_score: int = Field(description="Synthesized integer score from 1 to 10, combining impact and source authority.")
    trade_action_recommendation: str = Field(description="ONE of: ['strong_buy', 'buy', 'watch', 'hold', 'sell', 'strong_sell'].")
    summary: str = Field(description="A concise, neutral summary of the article in 2-3 sentences.")
    entities: List[LLMEntity] = Field(description="A list of all identified entities.")
    topics: List[LLMTopic] = Field(description="A list of 2-4 key topics.")
    emotions: List[LLMEmotion] = Field(description="A list of detected emotions and their scores.")


class NewsProcessor:
    def __init__(self, model_name: str = "qwen3:8b"):
        llm_base = ChatOllama(model=model_name, temperature=0.1)
        self.structured_llm = llm_base.with_structured_output(FullLLMAnalysis)
        self.session: Optional[aiohttp.ClientSession] = None
        self.prompt_template = self._create_prompt_template()
        self.source_authority_map = {
            'Coindesk': 9, 'Cointelegraph': 8, 'The Defiant': 8,
            'Decrypt': 7, 'CryptoSlate': 7, 'Default': 5
        }
        logger.info(f"NewsProcessor initialized with structured output for model: {model_name}")

    def _create_prompt_template(self) -> ChatPromptTemplate:
        system_message = (
            "You are an expert, quantitative financial analyst specializing in the fast-paced cryptocurrency markets. "
            "Your analysis is objective, data-driven, and devoid of emotional language. You are tasked with analyzing "
            "a news article to produce a structured set of metrics for a trading algorithm. Adhere strictly to the "
            "defined scales and formats."
        )
        human_template = (
            "Analyze the following news article text. Based on the content and a pre-assigned Source Authority Score "
            "of {source_authority}/10, generate the required analytical values.\n\n"
            "**Article Text:**\n"
            '"""\n{article_text}\n"""\n\n'
            "--- \n"
            "**Analysis Task & Field Definitions:**\n"
            "1.  **subjectivity_score**: Rate the article's content on a continuous scale from 0.0 (purely objective fact) to 1.0 (purely speculative opinion).\n"
            "2.  **impact_score**: Rate the potential raw impact of the event described on a scale of 1 (minor) to 10 (market-moving). Ignore the source for this metric.\n"
            "3.  **market_importance_score**: Synthesize the event's `impact_score` with the provided `source_authority_score` of {source_authority}/10 into a single integer score from 1 to 10.\n"
            "4.  **overall_polarity_score**: Provide a single sentiment score for the article from -1.0 (extremely bearish) to 1.0 (extremely bullish).\n"
            "5.  **trade_action_recommendation**: Choose ONLY ONE from the following list: ['strong_buy', 'buy', 'watch', 'hold', 'sell', 'strong_sell'].\n"
            "6.  **summary**: A concise, neutral summary of the article in 2-3 sentences.\n"
            "7.  **entities**: A list of all identified financial or crypto entities.\n"
            "8.  **topics**: A list of 2-4 key topics.\n"
            "9.  **emotions**: A list of detected market emotions."
        )
        return ChatPromptTemplate.from_messages([("system", system_message), ("human", human_template)])

    async def _get_session(self) -> aiohttp.ClientSession:
        if self.session is None or self.session.closed:
            self.session = aiohttp.ClientSession(headers={"User-Agent": "CipherEdge/1.0"})
        return self.session

    def _extract_article_text(self, html_content: str) -> str:
        soup = BeautifulSoup(html_content, "html.parser")
        main_content = soup.find("article") or soup.find("main") or soup.body
        if not main_content: return ""
        paragraphs = main_content.find_all("p")
        return " ".join(p.get_text() for p in paragraphs).strip()

    async def process_article(self, article: Article) -> Optional[FullLLMAnalysis]:
        logger.info(f"Processing article: {article.link}")
        session = await self._get_session()
        try:
            # Re-assign to a mutable variable within the method scope
            article_content = article.full_content
            if not article_content:
                async with session.get(article.link, timeout=20) as response:
                    response.raise_for_status()
                    html = await response.text()
                article_content = self._extract_article_text(html)

            if not article_content or len(article_content) < 200:
                logger.warning(f"Extracted text for {article.link} is too short. Skipping LLM analysis.")
                return None

            chain = self.prompt_template | self.structured_llm
            # This part is tricky as source_name is not on the Article model. We'll need to fetch it.
            # For now, we'll pass a default. This can be improved by enriching the article object.
            source_authority = 5 # Defaulting as we don't have the feed name here.

            analysis_data: FullLLMAnalysis = await chain.ainvoke({
                "article_text": article_content[:8000],
                "source_authority": source_authority
            })

            logger.info(f"Successfully analyzed article: {article.title}")
            return analysis_data
        except Exception as e:
            logger.error(f"Failed to process article {article.link}: {e}", exc_info=False)
            return None

    async def close(self):
        if self.session and not self.session.closed:
            await self.session.close()
            logger.info("NewsProcessor HTTP session closed.")