"""
Scheduler service for processing delayed jobs.
Periodically checks delayed queue and moves ready jobs to main queue.
"""
import asyncio

from app.core.config import settings
from app.core.logging import logger
from app.services.queue_service import queue_service


class Scheduler:
    """
    Scheduler that periodically checks for delayed jobs ready to execute.
    Also recovers stale jobs stuck in the processing queue.
    """

    def __init__(self, check_interval: float | None = None):
        """
        Initialize scheduler.

        Args:
            check_interval: How often to check delayed queue (seconds)
        """
        self.check_interval = check_interval or settings.SCHEDULER_CHECK_INTERVAL
        self.running = False

    async def start(self):
        """Start the scheduler loop."""
        await queue_service.connect()
        self.running = True
        logger.info(
            "Scheduler started",
            extra={"check_interval": self.check_interval},
        )

        while self.running:
            try:
                await queue_service.move_ready_delayed_jobs()
                recovered = await queue_service.recover_stale_jobs()
                if recovered:
                    logger.info("Stale jobs recovered", extra={"count": recovered})
            except Exception as e:
                logger.error("Error in scheduler loop", extra={"error": str(e)})

            await asyncio.sleep(self.check_interval)

    async def stop(self):
        """Stop the scheduler loop."""
        self.running = False
        logger.info("Scheduler stopped")
