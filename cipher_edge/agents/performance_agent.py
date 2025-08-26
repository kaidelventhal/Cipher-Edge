import asyncio
from cipher_edge.app_logger import get_logger
from cipher_edge.core.message_bus import MessageBus
from cipher_edge.core.models import PerformanceReportMessage
from cipher_edge.data_handling.database_manager import DatabaseManager

logger = get_logger(__name__)

class PerformanceAgent:
    """
    Periodically analyzes the trade log to calculate performance metrics for each
    strategy and publishes a report.
    """

    def __init__(self, check_interval_seconds: int = 3600):
        self.message_bus = MessageBus()
        self.db_manager = DatabaseManager()
        self.check_interval = check_interval_seconds
        logger.info(f"PerformanceAgent initialized. Analysis will run every {check_interval_seconds} seconds.")

    async def run(self):
        """
        Main loop for the agent. Runs on a timer to analyze and report performance.
        """
        logger.info("Performance Agent started.")
        while True:
            try:
                await self.analyze_and_report()
                logger.info(f"Performance analysis complete. Next run in {self.check_interval} seconds.")
                await asyncio.sleep(self.check_interval)
            except asyncio.CancelledError:
                logger.info("Performance Agent task cancelled.")
                break
            except Exception as e:
                logger.error(f"Error in Performance Agent loop: {e}", exc_info=True)
                await asyncio.sleep(60) # Wait a minute before retrying on error
        
        self.db_manager.close()

    async def analyze_and_report(self):
        """
        Fetches performance data from the database, constructs a message, and publishes it.
        """
        logger.info("Running performance analysis...")
        performance_data = self.db_manager.get_performance_by_strategy()

        if not performance_data:
            logger.info("No performance data found in the trade log.")
            return

        report_message = PerformanceReportMessage(
            report_data=performance_data
        )

        await self.message_bus.publish("performance:report", report_message)
        logger.info(f"Published performance report for {len(performance_data)} strategies.")