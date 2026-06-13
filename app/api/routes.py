"""
FastAPI routes for job submission and status checking.
"""
from fastapi import APIRouter, HTTPException, status

from app.core.logging import logger
from app.models.job import Job, JobCreate, JobResponse
from app.services.queue_service import queue_service

router = APIRouter()


@router.post("/jobs", response_model=dict, status_code=status.HTTP_201_CREATED)
async def create_job(job_create: JobCreate):
    """
    Submit a new job to the queue.

    Args:
        job_create: Job creation request with payload and optional delay

    Returns:
        Job ID and status
    """
    try:
        job = Job(
            payload=job_create.payload,
            delay_seconds=job_create.delay_seconds,
        )

        await queue_service.enqueue_job(job)

        logger.info(
            "Job created",
            extra={"job_id": job.id, "delay_seconds": job.delay_seconds},
        )

        return {
            "job_id": job.id,
            "status": job.status.value,
            "message": "Job submitted successfully",
        }

    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=str(e),
        )
    except Exception as e:
        logger.error("Error creating job", extra={"error": str(e)})
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to create job: {str(e)}",
        )


@router.get("/jobs/{job_id}", response_model=JobResponse)
async def get_job_status(job_id: str):
    """
    Get job status by ID.

    Args:
        job_id: Job identifier

    Returns:
        Job status and details
    """
    try:
        job = await queue_service.get_job(job_id)

        if not job:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Job {job_id} not found",
            )

        return JobResponse(
            id=job.id,
            status=job.status,
            created_at=job.created_at,
            started_at=job.started_at,
            completed_at=job.completed_at,
            retry_count=job.retry_count,
            error=job.error,
        )

    except HTTPException:
        raise
    except Exception as e:
        logger.error(
            "Error getting job status",
            extra={"job_id": job_id, "error": str(e)},
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to get job status: {str(e)}",
        )


@router.get("/health")
async def health_check():
    """
    Health check endpoint.
    Verifies Redis connectivity and reports queue depth.
    """
    try:
        await queue_service.connect()
        await queue_service.redis.ping()
        queue_stats = await queue_service.get_queue_stats()

        return {
            "status": "healthy",
            "service": "async-task-engine",
            "redis": "connected",
            "queues": queue_stats,
        }

    except Exception as e:
        logger.error("Health check failed", extra={"error": str(e)})
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Service unhealthy: {str(e)}",
        )
