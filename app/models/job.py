"""
Job models and data structures.
Defines the job state machine and job data format.
"""
import json
import uuid
from datetime import datetime
from enum import Enum
from typing import Any, Dict, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.core.config import settings
from app.utils.time import utc_now


class JobStatus(str, Enum):
    """Job state machine states."""
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRYING = "retrying"


class Job(BaseModel):
    """
    Job model representing a task to be processed.

    Attributes:
        id: Unique job identifier
        payload: User-provided job data
        status: Current job state
        created_at: Job creation timestamp
        started_at: When processing began
        completed_at: When processing finished
        retry_count: Number of retry attempts
        error: Error message if job failed
        delay_seconds: Optional delay before execution
    """
    model_config = ConfigDict(use_enum_values=False)

    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    payload: Dict[str, Any]
    status: JobStatus = JobStatus.PENDING
    created_at: datetime = Field(default_factory=utc_now)
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    retry_count: int = 0
    error: Optional[str] = None
    delay_seconds: int = 0


class JobCreate(BaseModel):
    """Request model for creating a new job."""
    payload: Dict[str, Any]
    delay_seconds: int = Field(default=0, ge=0, le=604800)

    @field_validator("payload")
    @classmethod
    def validate_payload(cls, value: Dict[str, Any]) -> Dict[str, Any]:
        if not value:
            raise ValueError("payload cannot be empty")

        payload_size = len(json.dumps(value, default=str).encode("utf-8"))
        if payload_size > settings.MAX_PAYLOAD_BYTES:
            raise ValueError(
                f"payload exceeds maximum size of {settings.MAX_PAYLOAD_BYTES} bytes"
            )

        return value


class JobResponse(BaseModel):
    """Response model for job status queries."""
    model_config = ConfigDict(use_enum_values=False)

    id: str
    status: JobStatus
    created_at: datetime
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    retry_count: int
    error: Optional[str] = None
