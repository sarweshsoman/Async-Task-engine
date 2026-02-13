"""
FastAPI application entry point.
Sets up the API server and routes.
"""
from contextlib import asynccontextmanager
from fastapi import FastAPI
from app.api.routes import router
from app.core.logging import logger
from app.services.queue_service import queue_service


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Application lifespan manager.
    Handles startup and shutdown logic.
    """
    # Startup: Connect to Redis
    logger.info("Starting application")
    await queue_service.connect()
    
    yield
    
    # Shutdown: Disconnect from Redis
    logger.info("Shutting down application")
    await queue_service.disconnect()


# Create FastAPI app
app = FastAPI(
    title="Async Task Engine",
    description="Production-grade asynchronous job processing platform",
    version="1.0.0",
    lifespan=lifespan
)

# Include routes
app.include_router(router, prefix="/api/v1", tags=["jobs"])


@app.get("/")
async def root():
    """Root endpoint."""
    return {
        "service": "async-task-engine",
        "version": "1.0.0",
        "docs": "/docs"
    }
