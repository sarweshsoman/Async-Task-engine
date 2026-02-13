"""
Retry handler for failed jobs.
Implements exponential backoff and retry logic.
"""
import asyncio
from datetime import datetime
from app.core.config import settings
from app.core.logging import logger
from app.models.job import Job, JobStatus
from app.services.queue_service import queue_service
from app.utils.backoff import exponential_backoff


class RetryHandler:
    """
    Handles retry logic for failed jobs.
    Uses exponential backoff to space out retry attempts.
    """
    
    def __init__(self, max_retries: int = None):
        self.max_retries = max_retries or settings.MAX_RETRIES
    
    async def should_retry(self, job: Job) -> bool:
        """
        Determine if a job should be retried.
        
        Args:
            job: Job instance to check
            
        Returns:
            True if job should be retried
        """
        return job.retry_count < self.max_retries
    
    async def schedule_retry(self, job: Job, error: str):
        """
        Schedule a job for retry with exponential backoff.
        
        Args:
            job: Job instance to retry
            error: Error message from failed attempt
        """
        if not await self.should_retry(job):
            # Max retries exceeded, mark as failed
            await queue_service.update_job_status(
                job.id,
                JobStatus.FAILED,
                error=f"Max retries exceeded. Last error: {error}"
            )
            logger.warning("Job failed after max retries", extra={
                "job_id": job.id,
                "retry_count": job.retry_count
            })
            return
        
        # Increment retry count
        retry_count = await queue_service.increment_retry_count(job.id)
        
        # Calculate backoff delay
        delay = exponential_backoff(retry_count - 1)
        
        # Update job with retry status
        job.retry_count = retry_count
        job.status = JobStatus.RETRYING
        job.error = error
        
        # Store updated job
        job_data = job.model_dump_json()
        await queue_service.redis.set(f"job:{job.id}", job_data)
        
        # Schedule retry in delayed queue
        execution_time = datetime.utcnow().timestamp() + delay
        await queue_service.redis.zadd("delayed_queue", {job.id: execution_time})
        
        logger.info("Job scheduled for retry", extra={
            "job_id": job.id,
            "retry_count": retry_count,
            "delay_seconds": delay
        })
