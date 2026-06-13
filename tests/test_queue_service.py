import pytest
import fakeredis.aioredis

from app.models.job import Job, JobStatus
from app.services.queue_service import QueueService
from app.services.retry_handler import RetryHandler
from app.utils.time import utc_now


@pytest.fixture
async def queue_service():
    service = QueueService()
    service.redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    return service


@pytest.mark.asyncio
async def test_enqueue_and_dequeue_moves_job_to_processing(queue_service):
    job = Job(payload={"task": "demo"})
    await queue_service.enqueue_job(job)

    dequeued = await queue_service.dequeue_job(timeout=0.1)
    assert dequeued is not None
    assert dequeued.id == job.id

    stats = await queue_service.get_queue_stats()
    assert stats["pending"] == 0
    assert stats["processing"] == 1


@pytest.mark.asyncio
async def test_move_ready_delayed_jobs_is_atomic(queue_service):
    job = Job(payload={"task": "delayed"})
    await queue_service.save_job(job)
    past_time = utc_now().timestamp() - 10
    await queue_service.redis.zadd(queue_service.DELAYED_QUEUE, {job.id: past_time})

    moved = await queue_service.move_ready_delayed_jobs()
    assert moved == 1

    stats = await queue_service.get_queue_stats()
    assert stats["pending"] == 1
    assert stats["delayed"] == 0


@pytest.mark.asyncio
async def test_retry_handler_schedules_failed_job(queue_service, monkeypatch):
    monkeypatch.setattr("app.services.retry_handler.queue_service", queue_service)

    job = Job(payload={"task": "fail"})
    await queue_service.enqueue_job(job)
    dequeued = await queue_service.dequeue_job(timeout=0.1)

    handler = RetryHandler(max_retries=3)
    await handler.schedule_retry(dequeued, "boom")

    updated = await queue_service.get_job(job.id)
    assert updated.status == JobStatus.RETRYING
    assert updated.retry_count == 1
    assert updated.error == "boom"

    stats = await queue_service.get_queue_stats()
    assert stats["processing"] == 0
    assert stats["delayed"] == 1


@pytest.mark.asyncio
async def test_retry_handler_moves_to_dead_letter_after_max_retries(queue_service, monkeypatch):
    monkeypatch.setattr("app.services.retry_handler.queue_service", queue_service)

    job = Job(payload={"task": "fail"}, retry_count=3)
    await queue_service.save_job(job)
    await queue_service.redis.lpush(queue_service.PROCESSING_QUEUE, job.id)

    handler = RetryHandler(max_retries=3)
    await handler.schedule_retry(job, "final failure")

    updated = await queue_service.get_job(job.id)
    assert updated.status == JobStatus.FAILED

    stats = await queue_service.get_queue_stats()
    assert stats["dead_letter"] == 1
    assert stats["processing"] == 0
