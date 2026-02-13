"""
Redis-backed job queue service.
Handles job storage, retrieval, and state management.
"""
import json
import asyncio
from typing import Optional
from datetime import datetime
import redis.asyncio as aioredis
from app.core.config import settings
from app.core.logging import logger
from app.models.job import Job, JobStatus


class QueueService:
    """
    Service for managing jobs in Redis.
    
    Uses separate Redis keys for:
    - job_queue: List of pending job IDs (LPUSH/RPOP)
    - job:{id}: Hash containing job data
    - delayed_queue: Sorted set for delayed jobs (score = execution time)
    """
    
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
                        decode_responses=True
                    )
                    logger.info("Connected to Redis", extra={
                        "host": settings.REDIS_HOST,
                        "port": settings.REDIS_PORT
                    })
    
    async def disconnect(self):
        """Close Redis connection."""
        if self.redis:
            await self.redis.close()
            self.redis = None
            logger.info("Disconnected from Redis")
    
    async def enqueue_job(self, job: Job) -> str:
        """
        Add job to the queue.
        
        Args:
            job: Job instance to enqueue
            
        Returns:
            Job ID
        """
        await self.connect()
        
        # Serialize job to JSON
        job_data = job.model_dump_json()
        
        # Store job data
        await self.redis.set(f"job:{job.id}", job_data)
        
        # Add to appropriate queue
        if job.delay_seconds > 0:
            # Add to delayed queue (sorted set with score = execution time)
            execution_time = datetime.utcnow().timestamp() + job.delay_seconds
            await self.redis.zadd("delayed_queue", {job.id: execution_time})
            logger.info("Job enqueued with delay", extra={
                "job_id": job.id,
                "delay_seconds": job.delay_seconds
            })
        else:
            # Add to immediate queue
            await self.redis.lpush("job_queue", job.id)
            logger.info("Job enqueued", extra={"job_id": job.id})
        
        return job.id
    
    async def dequeue_job(self, timeout: float = 1.0) -> Optional[Job]:
        """
        Retrieve and remove a job from the queue (blocking).
        
        Args:
            timeout: Blocking timeout in seconds
            
        Returns:
            Job instance or None if timeout
        """
        await self.connect()
        
        # Check delayed queue for ready jobs
        now = datetime.utcnow().timestamp()
        ready_jobs = await self.redis.zrangebyscore(
            "delayed_queue",
            min=0,
            max=now,
            start=0,
            num=1
        )
        
        if ready_jobs:
            job_id = ready_jobs[0]
            await self.redis.zrem("delayed_queue", job_id)
            await self.redis.lpush("job_queue", job_id)
            logger.info("Delayed job moved to queue", extra={"job_id": job_id})
        
        # Try to get job from immediate queue
        job_id = await self.redis.brpop("job_queue", timeout=timeout)
        
        if job_id is None:
            return None
        
        # job_id is a tuple (list_name, value) from brpop
        job_id = job_id[1]
        
        # Retrieve job data
        job_data = await self.redis.get(f"job:{job_id}")
        if not job_data:
            logger.warning("Job data not found", extra={"job_id": job_id})
            return None
        
        # Deserialize and return
        job_dict = json.loads(job_data)
        return Job(**job_dict)
    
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
        error: Optional[str] = None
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
        
        # Update job fields
        job.status = status
        if error:
            job.error = error
        
        if status == JobStatus.PROCESSING and not job.started_at:
            job.started_at = datetime.utcnow()
        elif status in (JobStatus.COMPLETED, JobStatus.FAILED):
            job.completed_at = datetime.utcnow()
        
        # Persist updated job
        job_data = job.model_dump_json()
        await self.redis.set(f"job:{job_id}", job_data)
        
        logger.info("Job status updated", extra={
            "job_id": job_id,
            "status": status.value
        })
    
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
        job_data = job.model_dump_json()
        await self.redis.set(f"job:{job_id}", job_data)
        
        return job.retry_count
    
    async def requeue_job(self, job: Job):
        """
        Re-add a job to the queue (for retries).
        
        Args:
            job: Job instance to requeue
        """
        await self.connect()
        
        job.status = JobStatus.RETRYING
        job_data = job.model_dump_json()
        await self.redis.set(f"job:{job.id}", job_data)
        await self.redis.lpush("job_queue", job.id)
        
        logger.info("Job requeued for retry", extra={
            "job_id": job.id,
            "retry_count": job.retry_count
        })


# Global queue service instance
queue_service = QueueService()
