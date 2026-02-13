"""
Job models and data structures.
Defines the job state machine and job data format.
"""
from enum import Enum
from typing import Any, Dict, Optional
from pydantic import BaseModel, Field
from datetime import datetime
import uuid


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
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    payload: Dict[str, Any]
    status: JobStatus = JobStatus.PENDING
    created_at: datetime = Field(default_factory=datetime.utcnow)
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    retry_count: int = 0
    error: Optional[str] = None
    delay_seconds: int = 0
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }


class JobCreate(BaseModel):
    """Request model for creating a new job."""
    payload: Dict[str, Any]
    delay_seconds: int = 0


class JobResponse(BaseModel):
    """Response model for job status queries."""
    id: str
    status: JobStatus
    created_at: datetime
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    retry_count: int
    error: Optional[str] = None
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }
