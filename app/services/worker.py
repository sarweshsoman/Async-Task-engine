"""
Async worker service that processes jobs from the queue.
Supports configurable concurrency and proper async job execution.
"""
import asyncio
import signal
from typing import List, Optional, Tuple

from app.core.config import settings
from app.core.logging import logger
from app.models.job import Job, JobStatus
from app.services.queue_service import queue_service
from app.services.retry_handler import RetryHandler
from app.services.scheduler import Scheduler


async def process_job(job: Job) -> Tuple[bool, Optional[str]]:
    """
    Process a single job.

    This is a placeholder implementation. In production, this would:
    - Execute the actual job logic based on job type
    - Handle different job types (HTTP requests, data processing, etc.)
    - Return success flag and optional error message

    Args:
        job: Job instance to process

    Returns:
        Tuple of (success, error_message)
    """
    try:
        logger.info(
            "Processing job",
            extra={"job_id": job.id, "payload": job.payload},
        )

        await asyncio.sleep(0.1)

        if job.payload.get("fail", False):
            raise RuntimeError("Simulated job failure")

        logger.info("Job completed successfully", extra={"job_id": job.id})
        return True, None

    except Exception as e:
        error_msg = str(e)
        logger.error(
            "Job processing failed",
            extra={"job_id": job.id, "error": error_msg},
        )
        return False, error_msg


class Worker:
    """
    Async worker that processes jobs from Redis queue.
    Uses asyncio tasks for concurrent job processing.
    """

    def __init__(self, concurrency: Optional[int] = None):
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

        logger.info(
            "Worker started",
            extra={
                "concurrency": self.concurrency,
                "max_retries": settings.MAX_RETRIES,
                "stale_job_timeout_seconds": settings.STALE_JOB_TIMEOUT_SECONDS,
            },
        )

        scheduler_task = asyncio.create_task(self.scheduler.start())
        self.tasks.append(scheduler_task)

        for i in range(self.concurrency):
            task = asyncio.create_task(self._worker_loop(f"worker-{i}"))
            self.tasks.append(task)

        try:
            await asyncio.gather(*self.tasks)
        except asyncio.CancelledError:
            logger.info("Worker tasks cancelled")

    async def stop(self):
        """Stop the worker gracefully."""
        self.running = False
        await self.scheduler.stop()

        for task in self.tasks:
            task.cancel()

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
                async with self.semaphore:
                    job = await queue_service.dequeue_job(timeout=1.0)
                    if job is None:
                        continue

                    await self._handle_job(job, worker_name)

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(
                    "Error in worker loop",
                    extra={"worker_name": worker_name, "error": str(e)},
                )
                await asyncio.sleep(1)

    async def _handle_job(self, job: Job, worker_name: str):
        """
        Handle a single job: update status, process, handle retries.

        Args:
            job: Job instance to process
            worker_name: Worker identifier
        """
        try:
            await queue_service.update_job_status(job.id, JobStatus.PROCESSING)

            success, error_message = await process_job(job)

            if success:
                await queue_service.update_job_status(job.id, JobStatus.COMPLETED)
                await queue_service.acknowledge_job(job.id)
            else:
                await self.retry_handler.schedule_retry(
                    job,
                    error_message or "Job processing failed",
                )

        except Exception as e:
            logger.error(
                "Error handling job",
                extra={
                    "job_id": job.id,
                    "worker_name": worker_name,
                    "error": str(e),
                },
            )
            await queue_service.update_job_status(
                job.id,
                JobStatus.FAILED,
                error=str(e),
            )
            await queue_service.move_to_dead_letter_queue(job.id)


async def main():
    """Main entry point for worker process."""
    worker = Worker()
    shutdown_event = asyncio.Event()

    def request_shutdown():
        logger.info("Received shutdown signal")
        shutdown_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, request_shutdown)
        except NotImplementedError:
            pass

    worker_task = asyncio.create_task(worker.start())

    try:
        await shutdown_event.wait()
    except KeyboardInterrupt:
        request_shutdown()
    finally:
        await worker.stop()
        if not worker_task.done():
            worker_task.cancel()
            await asyncio.gather(worker_task, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(main())
