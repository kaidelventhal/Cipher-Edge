# cipher_edge/ai_market_intelligence/cryptopanic_scraper.py
import asyncio
from typing import Optional, List, Dict, Any
from playwright.async_api import async_playwright, TimeoutError as PlaywrightTimeoutError, Page, Browser
from bs4 import BeautifulSoup
import urllib.parse

from cipher_edge.app_logger import get_logger

logger = get_logger(__name__)

class CryptoPanicScraper:
    """
    Uses a persistent headless browser instance to first scrape a list of recent
    articles from the CryptoPanic widget, and then visit each link to extract
    the full text from the original source article.
    """
    WIDGET_SCRIPT_URL = "https://static.cryptopanic.com/static/js/widgets.min.js"

    def __init__(self):
        self.browser: Optional[Browser] = None
        self.playwright = None
        logger.info("CryptoPanicScraper (v5 with click-based redirect) initialized.")

    async def start_browser(self):
        """Initializes the playwright instance and launches the browser."""
        if not self.browser:
            logger.info("Launching persistent headless browser for scraping...")
            self.playwright = await async_playwright().start()
            self.browser = await self.playwright.chromium.launch(headless=True)
            logger.info("Headless browser started successfully.")

    async def fetch_posts(self) -> List[Dict[str, Any]]:
        """
        Scrapes the CryptoPanic widget to get a list of recent news articles.
        """
        if not self.browser:
            await self.start_browser()

        page = await self.browser.new_page()
        posts = []
        try:
            widget_html = """
            <!DOCTYPE html><html><head><title>CipherEdge Scraper</title></head><body>
            <a href="https://cryptopanic.com/" target="_blank" data-news_feed="recent" data-posts-limit="50" class="CryptoPanicWidget">News</a>
            <script src="https://static.cryptopanic.com/static/js/widgets.min.js"></script>
            </body></html>
            """
            data_url = f"data:text/html,{urllib.parse.quote(widget_html)}"
            await page.goto(data_url, timeout=30000)

            news_item_selector = "div.CryptoPanicWidget-news-item"
            await page.wait_for_selector(news_item_selector, timeout=30000)

            content_html = await page.inner_html("div.CryptoPanicWidget-news")
            
            soup = BeautifulSoup(content_html, 'html.parser')
            news_items = soup.find_all('div', class_='CryptoPanicWidget-news-item')

            for item in news_items:
                title_element = item.find('a', class_='CryptoPanicWidget-news-item-link')
                date_element = item.find('div', class_='CryptoPanicWidget-news-date')
                
                if title_element and date_element:
                    date_text_parts = date_element.get_text(strip=True).split(' | ')
                    timestamp_str = date_text_parts[0].strip()
                    source_name = date_text_parts[1].strip() if len(date_text_parts) > 1 else "Unknown"
                    
                    posts.append({
                        "title": title_element.get_text(strip=True),
                        "link": title_element['href'],
                        "source_name": source_name,
                        "timestamp_str": timestamp_str
                    })
            logger.info(f"Successfully scraped {len(posts)} posts from CryptoPanic widget.")
        except Exception as e:
            logger.error(f"Error scraping CryptoPanic widget list: {e}", exc_info=True)
        finally:
            await page.close()
        return posts

    async def fetch_full_article_text(self, cryptopanic_url: str) -> Optional[str]:
        """
        Navigates to a CryptoPanic page, SIMULATES A CLICK on the title to
        trigger the redirect, and scrapes the full text from the original source.
        """
        if not self.browser:
            await self.start_browser()
        
        page = await self.browser.new_page()
        try:
            logger.info(f"Navigating to {cryptopanic_url} to find original source link...")
            await page.goto(cryptopanic_url, timeout=30000, wait_until="domcontentloaded")
            
            link_selector = "h1.post-title a[href]"
            
            # **FIX:** This block now simulates a click on the main title link
            # and waits for the resulting page navigation to complete. This correctly
            # handles JavaScript-based redirects.
            logger.info(f"Clicking link '{link_selector}' to trigger redirect...")
            async with page.expect_navigation(timeout=20000, wait_until="domcontentloaded"):
                await page.click(link_selector)

            final_url = page.url
            logger.info(f"Landed on final URL after click: {final_url}")

            if "cryptopanic.com" in final_url:
                logger.warning(f"Click did not redirect away from CryptoPanic for link: {cryptopanic_url}")
                return None

            html_content = await page.content()
            soup = BeautifulSoup(html_content, "html.parser")

            main_content = soup.find("article") or soup.find("main") or soup.find("div", role="main") or soup.body
            if main_content:
                paragraphs = main_content.find_all("p")
                full_text = " ".join(p.get_text(strip=True) for p in paragraphs if p.get_text(strip=True))
                logger.info(f"Extracted {len(full_text)} characters from {page.url}")
                return full_text
            return None

        except PlaywrightTimeoutError:
            logger.error(f"Timeout while processing article link: {cryptopanic_url}")
            return None
        except Exception as e:
            logger.error(f"Error fetching full article text from {cryptopanic_url}: {e}")
            return None
        finally:
            await page.close()

    async def close(self):
        """Closes the persistent browser instance."""
        if self.browser:
            await self.browser.close()
            if self.playwright:
                await self.playwright.stop()
            self.browser = None
            self.playwright = None
            logger.info("Persistent headless browser has been closed.")# cipher_edge/ai_market_intelligence/cryptopanic_scraper.py
import asyncio
from typing import Optional, List, Dict, Any
from playwright.async_api import async_playwright, TimeoutError as PlaywrightTimeoutError, Page, Browser
from bs4 import BeautifulSoup
import urllib.parse

from cipher_edge.app_logger import get_logger

logger = get_logger(__name__)

class CryptoPanicScraper:
    """
    Uses a persistent headless browser instance to first scrape a list of recent
    articles from the CryptoPanic widget, and then visit each link to extract
    the full text from the original source article.
    """
    WIDGET_SCRIPT_URL = "https://static.cryptopanic.com/static/js/widgets.min.js"

    def __init__(self):
        self.browser: Optional[Browser] = None
        self.playwright = None
        logger.info("CryptoPanicScraper (v5 with click-based redirect) initialized.")

    async def start_browser(self):
        """Initializes the playwright instance and launches the browser."""
        if not self.browser:
            logger.info("Launching persistent headless browser for scraping...")
            self.playwright = await async_playwright().start()
            self.browser = await self.playwright.chromium.launch(headless=True)
            logger.info("Headless browser started successfully.")

    async def fetch_posts(self) -> List[Dict[str, Any]]:
        """
        Scrapes the CryptoPanic widget to get a list of recent news articles.
        """
        if not self.browser:
            await self.start_browser()

        page = await self.browser.new_page()
        posts = []
        try:
            widget_html = """
            <!DOCTYPE html><html><head><title>CipherEdge Scraper</title></head><body>
            <a href="https://cryptopanic.com/" target="_blank" data-news_feed="recent" data-posts-limit="50" class="CryptoPanicWidget">News</a>
            <script src="https://static.cryptopanic.com/static/js/widgets.min.js"></script>
            </body></html>
            """
            data_url = f"data:text/html,{urllib.parse.quote(widget_html)}"
            await page.goto(data_url, timeout=30000)

            news_item_selector = "div.CryptoPanicWidget-news-item"
            await page.wait_for_selector(news_item_selector, timeout=30000)

            content_html = await page.inner_html("div.CryptoPanicWidget-news")
            
            soup = BeautifulSoup(content_html, 'html.parser')
            news_items = soup.find_all('div', class_='CryptoPanicWidget-news-item')

            for item in news_items:
                title_element = item.find('a', class_='CryptoPanicWidget-news-item-link')
                date_element = item.find('div', class_='CryptoPanicWidget-news-date')
                
                if title_element and date_element:
                    date_text_parts = date_element.get_text(strip=True).split(' | ')
                    timestamp_str = date_text_parts[0].strip()
                    source_name = date_text_parts[1].strip() if len(date_text_parts) > 1 else "Unknown"
                    
                    posts.append({
                        "title": title_element.get_text(strip=True),
                        "link": title_element['href'],
                        "source_name": source_name,
                        "timestamp_str": timestamp_str
                    })
            logger.info(f"Successfully scraped {len(posts)} posts from CryptoPanic widget.")
        except Exception as e:
            logger.error(f"Error scraping CryptoPanic widget list: {e}", exc_info=True)
        finally:
            await page.close()
        return posts

    async def fetch_full_article_text(self, cryptopanic_url: str) -> Optional[str]:
        """
        Navigates to a CryptoPanic page, SIMULATES A CLICK on the title to
        trigger the redirect, and scrapes the full text from the original source.
        """
        if not self.browser:
            await self.start_browser()
        
        page = await self.browser.new_page()
        try:
            logger.info(f"Navigating to {cryptopanic_url} to find original source link...")
            await page.goto(cryptopanic_url, timeout=30000, wait_until="domcontentloaded")
            
            link_selector = "h1.post-title a[href]"
            
            # **FIX:** This block now simulates a click on the main title link
            # and waits for the resulting page navigation to complete. This correctly
            # handles JavaScript-based redirects.
            logger.info(f"Clicking link '{link_selector}' to trigger redirect...")
            async with page.expect_navigation(timeout=20000, wait_until="domcontentloaded"):
                await page.click(link_selector)

            final_url = page.url
            logger.info(f"Landed on final URL after click: {final_url}")

            if "cryptopanic.com" in final_url:
                logger.warning(f"Click did not redirect away from CryptoPanic for link: {cryptopanic_url}")
                return None

            html_content = await page.content()
            soup = BeautifulSoup(html_content, "html.parser")

            main_content = soup.find("article") or soup.find("main") or soup.find("div", role="main") or soup.body
            if main_content:
                paragraphs = main_content.find_all("p")
                full_text = " ".join(p.get_text(strip=True) for p in paragraphs if p.get_text(strip=True))
                logger.info(f"Extracted {len(full_text)} characters from {page.url}")
                return full_text
            return None

        except PlaywrightTimeoutError:
            logger.error(f"Timeout while processing article link: {cryptopanic_url}")
            return None
        except Exception as e:
            logger.error(f"Error fetching full article text from {cryptopanic_url}: {e}")
            return None
        finally:
            await page.close()

    async def close(self):
        """Closes the persistent browser instance."""
        if self.browser:
            await self.browser.close()
            if self.playwright:
                await self.playwright.stop()
            self.browser = None
            self.playwright = None
            logger.info("Persistent headless browser has been closed.")