"""
Redis-backed job queue service.
Handles job storage, retrieval, and state management.
"""
import asyncio
import json
from typing import Any, Dict, Optional

import redis.asyncio as aioredis

from app.core.config import settings
from app.core.logging import logger
from app.models.job import Job, JobStatus
from app.utils.time import utc_now


class QueueService:
    """
    Service for managing jobs in Redis.

    Uses separate Redis keys for:
    - job_queue: List of pending job IDs (LPUSH/BRPOPLPUSH)
    - processing_queue: In-flight job IDs for at-least-once delivery
    - job:{id}: String containing job data (JSON)
    - delayed_queue: Sorted set for delayed jobs (score = execution time)
    - dead_letter_queue: List of permanently failed job IDs
    """

    JOB_QUEUE = "job_queue"
    PROCESSING_QUEUE = "processing_queue"
    DELAYED_QUEUE = "delayed_queue"
    DEAD_LETTER_QUEUE = "dead_letter_queue"

    def __init__(self):
        self.redis: Optional[aioredis.Redis] = None
        self._connection_lock = asyncio.Lock()

    async def connect(self):
        """Establish Redis connection with connection pooling."""
        if self.redis is None:
            async with self._connection_lock:
                if self.redis is None:
                    self.redis = await aioredis.from_url(
                        f"redis://{settings.REDIS_HOST}:{settings.REDIS_PORT}/{settings.REDIS_DB}",
                        password=settings.REDIS_PASSWORD,
                        encoding="utf-8",
                        decode_responses=True,
                    )
                    logger.info(
                        "Connected to Redis",
                        extra={
                            "host": settings.REDIS_HOST,
                            "port": settings.REDIS_PORT,
                        },
                    )

    async def disconnect(self):
        """Close Redis connection."""
        if self.redis:
            await self.redis.close()
            self.redis = None
            logger.info("Disconnected from Redis")

    async def save_job(self, job: Job) -> None:
        """Persist a job record in Redis."""
        await self.connect()
        await self.redis.set(f"job:{job.id}", job.model_dump_json())

    async def enqueue_job(self, job: Job) -> str:
        """
        Add job to the queue.

        Args:
            job: Job instance to enqueue

        Returns:
            Job ID
        """
        await self.connect()
        await self.save_job(job)

        if job.delay_seconds > 0:
            await self.schedule_delayed_job(job.id, job.delay_seconds)
            logger.info(
                "Job enqueued with delay",
                extra={"job_id": job.id, "delay_seconds": job.delay_seconds},
            )
        else:
            await self.redis.lpush(self.JOB_QUEUE, job.id)
            logger.info("Job enqueued", extra={"job_id": job.id})

        return job.id

    async def schedule_delayed_job(self, job_id: str, delay_seconds: float) -> None:
        """Schedule a job to run after a delay."""
        await self.connect()
        execution_time = utc_now().timestamp() + delay_seconds
        await self.redis.zadd(self.DELAYED_QUEUE, {job_id: execution_time})

    async def move_ready_delayed_jobs(self) -> int:
        """Move ready delayed jobs into the main queue without duplicating work."""
        await self.connect()
        now = utc_now().timestamp()
        ready_jobs = await self.redis.zrangebyscore(
            self.DELAYED_QUEUE,
            min=0,
            max=now,
        )

        moved = 0
        for job_id in ready_jobs:
            removed = await self.redis.zrem(self.DELAYED_QUEUE, job_id)
            if removed:
                await self.redis.lpush(self.JOB_QUEUE, job_id)
                moved += 1

        if moved:
            logger.info("Delayed jobs moved to queue", extra={"count": moved})
        return moved

    async def dequeue_job(self, timeout: float = 1.0) -> Optional[Job]:
        """
        Atomically move a job from the main queue to the processing queue.

        Delayed jobs are handled exclusively by the scheduler to avoid races.

        Args:
            timeout: Blocking timeout in seconds

        Returns:
            Job instance or None if timeout
        """
        await self.connect()

        job_id = await self.redis.brpoplpush(
            self.JOB_QUEUE,
            self.PROCESSING_QUEUE,
            timeout=timeout,
        )

        if job_id is None:
            return None

        job = await self.get_job(job_id)
        if not job:
            logger.warning("Job data not found, removing from processing queue", extra={
                "job_id": job_id,
            })
            await self.acknowledge_job(job_id)
            return None

        return job

    async def acknowledge_job(self, job_id: str) -> None:
        """Remove a job from the processing queue after it finishes."""
        await self.connect()
        await self.redis.lrem(self.PROCESSING_QUEUE, 1, job_id)

    async def requeue_processing_job(self, job_id: str) -> None:
        """Return an in-flight job to the main queue."""
        await self.connect()
        await self.acknowledge_job(job_id)
        await self.redis.lpush(self.JOB_QUEUE, job_id)

    async def get_job(self, job_id: str) -> Optional[Job]:
        """
        Retrieve job by ID without removing it from queue.

        Args:
            job_id: Job identifier

        Returns:
            Job instance or None if not found
        """
        await self.connect()

        job_data = await self.redis.get(f"job:{job_id}")
        if not job_data:
            return None

        job_dict = json.loads(job_data)
        return Job(**job_dict)

    async def update_job_status(
        self,
        job_id: str,
        status: JobStatus,
        error: Optional[str] = None,
    ):
        """
        Update job status in Redis.

        Args:
            job_id: Job identifier
            status: New status
            error: Optional error message
        """
        await self.connect()

        job = await self.get_job(job_id)
        if not job:
            logger.warning("Job not found for status update", extra={"job_id": job_id})
            return

        job.status = status
        if error:
            job.error = error

        if status == JobStatus.PROCESSING and not job.started_at:
            job.started_at = utc_now()
        elif status in (JobStatus.COMPLETED, JobStatus.FAILED):
            job.completed_at = utc_now()

        await self.save_job(job)

        logger.info(
            "Job status updated",
            extra={"job_id": job_id, "status": status.value},
        )

    async def increment_retry_count(self, job_id: str) -> int:
        """
        Increment retry count for a job.

        Args:
            job_id: Job identifier

        Returns:
            New retry count
        """
        await self.connect()

        job = await self.get_job(job_id)
        if not job:
            return 0

        job.retry_count += 1
        await self.save_job(job)
        return job.retry_count

    async def update_job_for_retry(self, job: Job, error: str) -> None:
        """Persist retry metadata before scheduling the next attempt."""
        job.status = JobStatus.RETRYING
        job.error = error
        job.started_at = None
        await self.save_job(job)

    async def move_to_dead_letter_queue(self, job_id: str) -> None:
        """Move a permanently failed job to the dead letter queue."""
        await self.connect()
        await self.acknowledge_job(job_id)
        await self.redis.lpush(self.DEAD_LETTER_QUEUE, job_id)
        logger.warning("Job moved to dead letter queue", extra={"job_id": job_id})

    async def recover_stale_jobs(self) -> int:
        """
        Requeue jobs stuck in processing longer than the configured timeout.

        Returns:
            Number of jobs recovered
        """
        await self.connect()

        processing_job_ids = await self.redis.lrange(self.PROCESSING_QUEUE, 0, -1)
        if not processing_job_ids:
            return 0

        now = utc_now()
        recovered = 0

        for job_id in processing_job_ids:
            job = await self.get_job(job_id)
            if not job:
                await self.acknowledge_job(job_id)
                recovered += 1
                continue

            if job.status != JobStatus.PROCESSING or not job.started_at:
                continue

            started_at = job.started_at
            if started_at.tzinfo is None:
                started_at = started_at.replace(tzinfo=utc_now().tzinfo)

            age_seconds = (now - started_at).total_seconds()
            if age_seconds < settings.STALE_JOB_TIMEOUT_SECONDS:
                continue

            job.status = JobStatus.PENDING
            job.started_at = None
            job.error = "Recovered after worker timeout"
            await self.save_job(job)
            await self.requeue_processing_job(job_id)
            recovered += 1
            logger.warning(
                "Recovered stale job",
                extra={"job_id": job_id, "age_seconds": age_seconds},
            )

        return recovered

    async def get_queue_stats(self) -> Dict[str, Any]:
        """Return queue depth metrics for health checks and monitoring."""
        await self.connect()

        return {
            "pending": await self.redis.llen(self.JOB_QUEUE),
            "processing": await self.redis.llen(self.PROCESSING_QUEUE),
            "delayed": await self.redis.zcard(self.DELAYED_QUEUE),
            "dead_letter": await self.redis.llen(self.DEAD_LETTER_QUEUE),
        }

    async def requeue_job(self, job: Job):
        """
        Re-add a job to the queue immediately (for manual retries).

        Args:
            job: Job instance to requeue
        """
        await self.connect()

        job.status = JobStatus.RETRYING
        await self.save_job(job)
        await self.acknowledge_job(job.id)
        await self.redis.lpush(self.JOB_QUEUE, job.id)

        logger.info(
            "Job requeued for retry",
            extra={"job_id": job.id, "retry_count": job.retry_count},
        )


# Global queue service instance
queue_service = QueueService()
