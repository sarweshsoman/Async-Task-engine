"""
Scheduler service for processing delayed jobs.
Periodically checks delayed queue and moves ready jobs to main queue.
"""
import asyncio
from datetime import datetime
from app.core.logging import logger
from app.services.queue_service import queue_service


class Scheduler:
    """
    Scheduler that periodically checks for delayed jobs ready to execute.
    Moves ready jobs from delayed_queue to job_queue.
    """
    
    def __init__(self, check_interval: float = 1.0):
        """
        Initialize scheduler.
        
        Args:
            check_interval: How often to check delayed queue (seconds)
        """
        self.check_interval = check_interval
        self.running = False
    
    async def start(self):
        """Start the scheduler loop."""
        await queue_service.connect()
        self.running = True
        logger.info("Scheduler started", extra={"check_interval": self.check_interval})
        
        while self.running:
            try:
                await self._process_delayed_jobs()
            except Exception as e:
                logger.error("Error in scheduler loop", extra={"error": str(e)})
            
            await asyncio.sleep(self.check_interval)
    
    async def stop(self):
        """Stop the scheduler loop."""
        self.running = False
        logger.info("Scheduler stopped")
    
    async def _process_delayed_jobs(self):
        """Check delayed queue and move ready jobs to main queue."""
        now = datetime.utcnow().timestamp()
        
        # Get all jobs ready to execute (score <= now)
        ready_jobs = await queue_service.redis.zrangebyscore(
            "delayed_queue",
            min=0,
            max=now
        )
        
        if not ready_jobs:
            return
        
        # Move ready jobs to main queue
        for job_id in ready_jobs:
            # Remove from delayed queue
            removed = await queue_service.redis.zrem("delayed_queue", job_id)
            if removed:
                # Add to main queue
                await queue_service.redis.lpush("job_queue", job_id)
                logger.info("Delayed job moved to queue", extra={"job_id": job_id})
