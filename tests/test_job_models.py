import json

import pytest
from pydantic import ValidationError

from app.models.job import Job, JobCreate


def test_job_create_rejects_empty_payload():
    with pytest.raises(ValidationError):
        JobCreate(payload={})


def test_job_create_rejects_negative_delay():
    with pytest.raises(ValidationError):
        JobCreate(payload={"task": "x"}, delay_seconds=-1)


def test_job_create_rejects_oversized_payload(monkeypatch):
    monkeypatch.setattr("app.models.job.settings.MAX_PAYLOAD_BYTES", 32)

    with pytest.raises(ValidationError):
        JobCreate(payload={"data": "x" * 100})


def test_job_serializes_to_json():
    job = Job(payload={"task": "demo"})
    data = json.loads(job.model_dump_json())
    assert data["payload"]["task"] == "demo"
    assert data["status"] == "pending"
