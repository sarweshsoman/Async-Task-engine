"""
Async worker service that processes jobs from the queue.
Supports configurable concurrency and proper async job execution.
"""
import asyncio
import sys
from typing import List
from app.core.config import settings
from app.core.logging import logger
from app.models.job import Job, JobStatus
from app.services.queue_service import queue_service
from app.services.retry_handler import RetryHandler
from app.services.scheduler import Scheduler


async def process_job(job: Job) -> bool:
    """
    Process a single job.
    
    This is a placeholder implementation. In production, this would:
    - Execute the actual job logic based on job type
    - Handle different job types (HTTP requests, data processing, etc.)
    - Return True on success, False on failure
    
    Args:
        job: Job instance to process
        
    Returns:
        True if job succeeded, False if it failed
    """
    try:
        # Simulate job processing
        # In production, this would execute actual job logic
        logger.info("Processing job", extra={
            "job_id": job.id,
            "payload": job.payload
        })
        
        # Example: simulate work
        await asyncio.sleep(0.1)
        
        # Example: check for failure condition in payload
        if job.payload.get("fail", False):
            raise Exception("Simulated job failure")
        
        logger.info("Job completed successfully", extra={"job_id": job.id})
        return True
        
    except Exception as e:
        error_msg = str(e)
        logger.error("Job processing failed", extra={
            "job_id": job.id,
            "error": error_msg
        })
        return False


class Worker:
    """
    Async worker that processes jobs from Redis queue.
    Uses asyncio tasks for concurrent job processing.
    """
    
    def __init__(self, concurrency: int = None):
        """
        Initialize worker.
        
        Args:
            concurrency: Number of concurrent jobs to process
        """
        self.concurrency = concurrency or settings.WORKER_CONCURRENCY
        self.retry_handler = RetryHandler()
        self.scheduler = Scheduler()
        self.running = False
        self.semaphore = asyncio.Semaphore(self.concurrency)
        self.tasks: List[asyncio.Task] = []
    
    async def start(self):
        """Start the worker and begin processing jobs."""
        await queue_service.connect()
        self.running = True
        
        logger.info("Worker started", extra={
            "concurrency": self.concurrency,
            "max_retries": settings.MAX_RETRIES
        })
        
        # Start scheduler for delayed jobs
        scheduler_task = asyncio.create_task(self.scheduler.start())
        self.tasks.append(scheduler_task)
        
        # Start worker tasks
        for i in range(self.concurrency):
            task = asyncio.create_task(self._worker_loop(f"worker-{i}"))
            self.tasks.append(task)
        
        # Wait for all tasks
        try:
            await asyncio.gather(*self.tasks)
        except asyncio.CancelledError:
            logger.info("Worker tasks cancelled")
    
    async def stop(self):
        """Stop the worker gracefully."""
        self.running = False
        await self.scheduler.stop()
        
        # Cancel all tasks
        for task in self.tasks:
            task.cancel()
        
        # Wait for tasks to finish
        await asyncio.gather(*self.tasks, return_exceptions=True)
        await queue_service.disconnect()
        
        logger.info("Worker stopped")
    
    async def _worker_loop(self, worker_name: str):
        """
        Main worker loop that continuously processes jobs.
        
        Args:
            worker_name: Identifier for this worker instance
        """
        logger.info("Worker loop started", extra={"worker_name": worker_name})
        
        while self.running:
            try:
                # Acquire semaphore to limit concurrency
                async with self.semaphore:
                    # Dequeue job (blocking with timeout)
                    job = await queue_service.dequeue_job(timeout=1.0)
                    
                    if job is None:
                        continue
                    
                    # Process job in background task (releases semaphore immediately)
                    asyncio.create_task(self._handle_job(job, worker_name))
            
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Error in worker loop", extra={
                    "worker_name": worker_name,
                    "error": str(e)
                })
                await asyncio.sleep(1)  # Brief pause before retrying
    
    async def _handle_job(self, job: Job, worker_name: str):
        """
        Handle a single job: update status, process, handle retries.
        
        Args:
            job: Job instance to process
            worker_name: Worker identifier
        """
        try:
            # Update status to processing
            await queue_service.update_job_status(job.id, JobStatus.PROCESSING)
            
            # Process job
            success = await process_job(job)
            
            if success:
                # Mark as completed
                await queue_service.update_job_status(job.id, JobStatus.COMPLETED)
            else:
                # Handle retry logic
                error = job.error or "Job processing failed"
                await self.retry_handler.schedule_retry(job, error)
        
        except Exception as e:
            logger.error("Error handling job", extra={
                "job_id": job.id,
                "worker_name": worker_name,
                "error": str(e)
            })
            await queue_service.update_job_status(
                job.id,
                JobStatus.FAILED,
                error=str(e)
            )


async def main():
    """Main entry point for worker process."""
    worker = Worker()
    
    try:
        await worker.start()
    except KeyboardInterrupt:
        logger.info("Received shutdown signal")
    finally:
        await worker.stop()


if __name__ == "__main__":
    asyncio.run(main())
