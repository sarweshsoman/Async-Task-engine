# Async Task Engine

A production-grade asynchronous job processing platform built with Python, FastAPI, Redis, and asyncio. It is designed as a lightweight Celery/SQS-style worker system with clear, modular architecture.

Repository: [sarweshsoman/Async-Task-engine](https://github.com/sarweshsoman/Async-Task-engine)

## Features

- **REST API** for job submission and status checking
- **Redis-backed job queue** with persistent storage
- **Async worker pool** with configurable concurrency
- **Job state management** (pending, processing, completed, failed, retrying)
- **Retry logic** with exponential backoff
- **Delayed job scheduling** (execute after X seconds)
- **Clean architecture** with separation of concerns
- **Structured logging** (JSON format for production)
- **Dockerized setup** for easy deployment

## Documentation

- **[IMPLEMENTATION.md](IMPLEMENTATION.md)** — Line-by-line and function-by-function explanation of the codebase, plus real-world use cases (emails, exports, retries, delayed tasks, etc.).

## Architecture

### Components

1. **API Service** (`app/main.py`, `app/api/routes.py`)
   - FastAPI REST API for job submission
   - Health check endpoint
   - Job status queries

2. **Queue Service** (`app/services/queue_service.py`)
   - Redis-backed job storage
   - Separate queues for immediate and delayed jobs
   - Job state persistence

3. **Worker Service** (`app/services/worker.py`)
   - Async job processing with configurable concurrency
   - Pulls jobs from Redis queue
   - Updates job status throughout lifecycle

4. **Retry Handler** (`app/services/retry_handler.py`)
   - Exponential backoff strategy
   - Configurable max retries
   - Automatic retry scheduling

5. **Scheduler** (`app/services/scheduler.py`)
   - Processes delayed jobs
   - Moves ready jobs from delayed queue to main queue

### Data Flow

```
Client → API → Redis Queue → Worker → Process Job
                              ↓
                         Success/Failure
                              ↓
                    Retry Handler (if failed)
                              ↓
                    Update Status in Redis
```

### Redis Data Structure

- `job_queue`: List of pending job IDs (LPUSH/BRPOP)
- `job:{id}`: Redis string containing complete job data (JSON)
- `delayed_queue`: Sorted set for delayed jobs (score = execution timestamp)

## Quick Start

### Prerequisites

- Docker and Docker Compose
- (Optional) Python 3.12+ for local development

### Running with Docker Compose

1. **Clone and navigate to the project:**
   ```bash
   git clone https://github.com/sarweshsoman/Async-Task-engine.git
   cd Async-Task-engine
   ```

2. **Start all services:**
   ```bash
   docker compose up --build
   ```

   This starts:
   - Redis on port 6379
   - API server on port 8000
   - Worker service (configurable concurrency)

3. **Access the API:**
   - API: http://localhost:8000
   - Interactive docs: http://localhost:8000/docs
   - Health check: http://localhost:8000/api/v1/health

### Example Usage

**Submit a job:**
```bash
curl -X POST "http://localhost:8000/api/v1/jobs" \
  -H "Content-Type: application/json" \
  -d '{
    "payload": {"task": "process_data", "data": "example"},
    "delay_seconds": 0
  }'
```

**Check job status:**
```bash
curl "http://localhost:8000/api/v1/jobs/{job_id}"
```

**Submit a delayed job (executes after 10 seconds):**
```bash
curl -X POST "http://localhost:8000/api/v1/jobs" \
  -H "Content-Type: application/json" \
  -d '{
    "payload": {"task": "scheduled_task"},
    "delay_seconds": 10
  }'
```

## Configuration

### Environment Variables

Configure via environment variables or `.env` file:

```env
# Redis
REDIS_HOST=localhost
REDIS_PORT=6379
REDIS_DB=0
REDIS_PASSWORD=

# Worker
WORKER_CONCURRENCY=4
MAX_RETRIES=3

# Application
LOG_LEVEL=INFO
```

### Docker Compose Overrides

Edit `docker-compose.yml` to customize:

- **Worker concurrency**: Set `WORKER_CONCURRENCY` in worker service
- **Max retries**: Set `MAX_RETRIES` in worker service
- **API port**: Modify ports mapping in api service

## Scaling Workers

### Horizontal Scaling

Run multiple worker containers:

```bash
docker compose up --scale worker=5
```

This starts 5 worker instances, each processing jobs concurrently.

### Vertical Scaling

Increase concurrency per worker:

```yaml
# In docker-compose.yml
worker:
  environment:
    - WORKER_CONCURRENCY=10  # Process 10 jobs concurrently per worker
```

### Recommended Setup

- **Light load**: 1-2 workers, 4 concurrency each
- **Medium load**: 3-5 workers, 8 concurrency each
- **Heavy load**: 10+ workers, 16+ concurrency each

Monitor Redis queue length and adjust accordingly.

## Benchmarking

### Simple Load Test

**1. Install Apache Bench (ab) or use curl in a loop:**
```bash
# Submit 100 jobs
for i in {1..100}; do
  curl -X POST "http://localhost:8000/api/v1/jobs" \
    -H "Content-Type: application/json" \
    -d "{\"payload\": {\"task\": $i}, \"delay_seconds\": 0}" &
done
wait
```

**2. Monitor job processing:**
```bash
# Watch Redis queue length
docker compose exec redis redis-cli LLEN job_queue

# Check worker logs
docker compose logs -f worker
```

**3. Measure throughput:**
- Count jobs completed per second from logs
- Monitor API response times
- Track Redis queue length over time

### Performance Metrics

- **Throughput**: Jobs processed per second
- **Latency**: Time from submission to completion
- **Queue depth**: Number of pending jobs
- **Error rate**: Failed jobs / total jobs

### Optimization Tips

1. **Increase worker concurrency** for CPU-bound tasks
2. **Scale horizontally** for I/O-bound tasks
3. **Tune Redis** memory settings for large queues
4. **Monitor** queue depth to prevent backlog
5. **Adjust retry delays** based on failure patterns

## Development

### Local Development (without Docker)

1. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

2. **Start Redis:**
   ```bash
   redis-server
   ```

3. **Run API:**
   ```bash
   uvicorn app.main:app --reload
   ```

4. **Run worker:**
   ```bash
   python -m app.services.worker
   ```

### Project Structure

```
async-task-engine/
├── app/
│   ├── main.py              # FastAPI application
│   ├── api/
│   │   └── routes.py        # API endpoints
│   ├── core/
│   │   ├── config.py        # Configuration
│   │   └── logging.py       # Logging setup
│   ├── models/
│   │   └── job.py           # Job data models
│   ├── services/
│   │   ├── queue_service.py # Redis queue operations
│   │   ├── worker.py        # Worker implementation
│   │   ├── scheduler.py     # Delayed job scheduler
│   │   └── retry_handler.py # Retry logic
│   └── utils/
│       └── backoff.py       # Exponential backoff
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
└── README.md
```

## Design Decisions

### Why asyncio?

- Non-blocking I/O for Redis operations
- Efficient concurrent job processing
- Scales well for I/O-bound workloads
- Native Python async/await support

### Why Redis?

- Fast in-memory operations
- Built-in data structures (lists, sorted sets)
- Persistence options (AOF)
- Widely used and battle-tested

### Why Separate Queues?

- **job_queue**: Immediate processing (LPUSH/RPOP)
- **delayed_queue**: Sorted set for time-based scheduling
- **job:{id}**: Persistent job state storage

This separation allows efficient processing of both immediate and delayed jobs.

### Retry Strategy

- **Exponential backoff**: Prevents overwhelming failing services
- **Jitter**: Randomizes retry times to prevent thundering herd
- **Configurable max retries**: Prevents infinite retry loops

## Production Considerations

### Monitoring

- Set up log aggregation (ELK, Datadog, etc.)
- Monitor Redis memory usage
- Track job success/failure rates
- Alert on queue depth thresholds

### High Availability

- Run multiple API instances behind a load balancer
- Use Redis Sentinel or Cluster for Redis HA
- Distribute workers across multiple machines
- Implement graceful shutdown handling

### Security

- Use Redis password authentication
- Implement API authentication/authorization
- Validate and sanitize job payloads
- Use HTTPS in production

### Persistence

- Enable Redis AOF (Append Only File) for durability
- Consider Redis RDB snapshots for backups
- Implement job result archival for long-term storage

## License

MIT

## Contributing

Contributions welcome! Please ensure:
- Code follows existing patterns
- All async operations are non-blocking
- Logging is structured and informative
- Tests are included for new features

## Notes

- `process_job()` in `app/services/worker.py` is intentionally a placeholder to demonstrate orchestration flow. In production, replace it with your domain-specific task handlers.
