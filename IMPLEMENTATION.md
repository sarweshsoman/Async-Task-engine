# Async Task Engine — Implementation Guide

This document explains what the project does, how each part works (file by file and function by function), and the **real-world use cases** it is designed for.

---

## Table of Contents

1. [What This Project Is and Real Use Cases](#1-what-this-project-is-and-real-use-cases)
2. [Project Structure](#2-project-structure)
3. [Root Files](#3-root-files)
4. [app/main.py](#4-appmainpy)
5. [app/core/config.py](#5-appcoreconfigpy)
6. [app/core/logging.py](#6-appcoreloggingpy)
7. [app/models/job.py](#7-appmodelsjobpy)
8. [app/utils/backoff.py](#8-apputilsbackoffpy)
9. [app/services/queue_service.py](#9-appservicesqueue_servicepy)
10. [app/services/retry_handler.py](#10-appservicesretry_handlerpy)
11. [app/services/scheduler.py](#11-appservicesschedulerpy)
12. [app/services/worker.py](#12-appservicesworkerpy)
13. [app/api/routes.py](#13-appapiroutespy)

---

## 1. What This Project Is and Real Use Cases

**What it is:** A small, production-style **asynchronous job queue**: you submit work (jobs) via an HTTP API, and one or more **workers** process them in the background. Jobs can run immediately or after a delay, and failed jobs are retried with exponential backoff.

**Real use cases:**

| Use case | What you do | Why this project helps |
|----------|-------------|-------------------------|
| **Email / notifications** | User signs up → you enqueue “send welcome email”. API returns immediately; worker sends the email later. | Keeps HTTP response fast; avoids timeouts and blocking. |
| **Image/video processing** | User uploads a file → API enqueues “resize thumbnail” or “transcode video”. Client polls job status until `completed`. | Heavy work runs in background; you can scale workers independently. |
| **Scheduled tasks** | “Send daily digest at 9am” or “remind me in 30 minutes”. You submit a job with `delay_seconds`. | Delayed queue runs the job after the delay. |
| **Calling external APIs** | Each “notify Slack” or “sync to CRM” is a job. If the external service is down, the job fails and is retried with backoff. | Retries and backoff avoid hammering failing services; you get eventual success or clear failure. |
| **Data exports / reports** | User clicks “Export CSV”. API creates a job and returns a job ID. Worker generates the file; user polls status and then downloads when `completed`. | Long-running work doesn’t block the web server. |
| **Order processing** | Payment succeeds → enqueue “fulfill order” (inventory, shipping, emails). | Decouples payment from fulfillment; failures can be retried without re-charging the user. |

In all cases, the **API** only enqueues work and returns a **job ID**; the **worker** does the actual work and updates **job status** (pending → processing → completed/failed). Clients can **poll** `GET /jobs/{job_id}` to know when a job is done.

---

## 2. Project Structure

```
async-task-engine/
├── app/
│   ├── main.py              # FastAPI app and lifespan
│   ├── api/routes.py        # HTTP endpoints: create job, get status, health
│   ├── core/
│   │   ├── config.py        # Settings from environment
│   │   └── logging.py       # JSON logging setup
│   ├── models/job.py        # Job, JobStatus, JobCreate, JobResponse
│   ├── services/
│   │   ├── queue_service.py # Redis: enqueue, dequeue, get job, update status
│   │   ├── worker.py        # Worker loop and job execution
│   │   ├── scheduler.py     # Move delayed jobs to main queue
│   │   └── retry_handler.py # Retry with exponential backoff
│   └── utils/backoff.py     # Exponential backoff + jitter
├── docker-compose.yml       # Redis, API, Worker
├── Dockerfile
├── requirements.txt
├── .gitignore
├── .env.example
├── LICENSE
├── README.md
└── IMPLEMENTATION.md        # This file
```

---

## 3. Root Files

### requirements.txt

- **fastapi** — Web framework for the REST API (submit job, get status, health).
- **uvicorn** — ASGI server that runs the FastAPI app.
- **redis** — Async Redis client; all queue and job state live in Redis.
- **pydantic** — Data validation and serialization (request/response and job models).
- **pydantic-settings** — Load config from environment (e.g. `REDIS_HOST`, `WORKER_CONCURRENCY`).
- **python-json-logger** — Structured JSON logs for production (e.g. for log aggregators).

**Use case:** In production you’d pin exact versions (as here) for reproducible builds and security.

---

### Dockerfile

- **FROM python:3.12-slim** — Base image with Python 3.12.
- **WORKDIR /app** — All commands run under `/app`.
- **apt-get install gcc** — Sometimes needed to build Python packages that have C extensions.
- **COPY requirements.txt** and **pip install** — Install dependencies so Docker can cache this layer.
- **COPY app/** — Application code.
- **ENV PYTHONPATH=/app** — So `from app.xxx` works when running `uvicorn` or `python -m app.services.worker`.
- **CMD** — Default: run the API with uvicorn; `docker-compose` overrides this for the worker container.

**Use case:** Same image for both API and worker; only the command changes. Simplifies CI and deployment.

---

### docker-compose.yml

- **redis** — Redis 7 with a volume for persistence (`redis_data`). Healthcheck ensures Redis is up before API/worker start.
- **api** — Builds from the Dockerfile, exposes 8000, sets `REDIS_HOST=redis`, waits for Redis healthy, runs uvicorn.
- **worker** — Same image, different command: `python -m app.services.worker`; env vars set concurrency and max retries.
- **volumes: redis_data** — So the queue and job data survive container restarts.

**Use case:** One command (`docker-compose up`) runs the whole system; no need to install Redis or Python on the host.

---

### .gitignore

Excludes: bytecode (`__pycache__`), virtualenvs (`venv/`, `.venv/`), `.env` (secrets), IDE dirs, test/coverage artifacts, build outputs, OS cruft. **Use case:** Keeps the repo clean and avoids committing secrets or local envs.

---

### .env.example

Lists every config key the app reads (Redis, worker concurrency, max retries, log level, etc.) with safe defaults. No real passwords. **Use case:** New developers copy to `.env` and adjust; documents what can be configured.

---

## 4. app/main.py

**Role:** Create the FastAPI app, wire the router, and manage startup/shutdown (Redis connect/disconnect).

- **lifespan(app)** (async context manager):
  - **On enter:** Log “Starting application”, call `queue_service.connect()`. So the API has a working Redis connection for every request.
  - **yield:** App runs (handle requests).
  - **On exit:** Log “Shutting down”, call `queue_service.disconnect()` to close the Redis connection cleanly.

- **FastAPI(..., lifespan=lifespan)** — Registers that lifespan so startup/shutdown run automatically under uvicorn.

- **app.include_router(router, prefix="/api/v1", tags=["jobs"])** — All routes in `routes.py` are mounted under `/api/v1` (e.g. `/api/v1/jobs`, `/api/v1/health`).

- **root()** — `GET /` returns service name, version, and a link to `/docs`. **Use case:** Quick “is the API up?” and a pointer to Swagger UI.

---

## 5. app/core/config.py

**Role:** Single place for all configuration; reads from environment (and optional `.env`).

- **Settings(BaseSettings)** — Pydantic model; each attribute is a setting:
  - **REDIS_*** — Host, port, db, optional password. **Use case:** Point to local Redis or a managed Redis (e.g. ElastiCache) without code changes.
  - **WORKER_CONCURRENCY** — How many jobs one worker process can handle at once. **Use case:** Tune for CPU vs I/O; more for I/O-bound tasks.
  - **MAX_RETRIES** — After this many retries, a job is marked failed. **Use case:** Avoid infinite retry loops; 3–5 is common.
  - **LOG_LEVEL**, **API_HOST**, **API_PORT** — Standard app and logging config.

- **class Config: env_file = ".env"** — Pydantic loads `.env` so you don’t need to export every variable in the shell.

- **settings = Settings()** — One global instance; the rest of the app imports `settings` from here. **Use case:** No scattered `os.getenv`; validation and defaults in one place.

---

## 6. app/core/logging.py

**Role:** Configure logging so that all log records are JSON (one object per line). Production log aggregators (Datadog, ELK, etc.) can parse them by field.

- **setup_logging()**:
  - **StreamHandler(sys.stdout)** — Logs go to stdout; Docker/Kubernetes capture stdout. **Use case:** No need to manage log files; same pattern in containers.
  - **JsonFormatter** — Formats each log record as JSON (timestamp, name, level, message, and any `extra` dict you pass). **Use case:** Query by `job_id`, `error`, etc. in your logging backend.
  - **getattr(logging, settings.LOG_LEVEL.upper())** — Level comes from config (e.g. INFO in prod, DEBUG in dev).
  - **getLogger("uvicorn.access").setLevel(WARNING)** — Reduces noise from every HTTP request. **Use case:** In production you often only want app-level and error logs at INFO.

- **logger = setup_logging()** — Called on import; the root logger is configured once. Other modules use `from app.core.logging import logger` and call `logger.info(..., extra={...})` for structured fields.

---

## 7. app/models/job.py

**Role:** Define the shape of a job (data + state) and the API request/response models. This is the “contract” for the queue and the HTTP API.

- **JobStatus(str, Enum)** — Allowed states: `PENDING`, `PROCESSING`, `COMPLETED`, `FAILED`, `RETRYING`. **Use case:** Clients and operators can show “pending”, “running”, “done”, “failed”, “retrying” in UI or dashboards.

- **Job(BaseModel)**:
  - **id** — UUID, default_factory so each new Job gets a unique ID. **Use case:** Stable identifier to poll status and for idempotency.
  - **payload** — Dict; the actual “task” data (e.g. `{"type": "send_email", "to": "...", "template": "welcome"}`). **Use case:** Worker reads this to know what to do; you don’t hardcode job types in the engine.
  - **status** — One of `JobStatus`; starts as `PENDING`.
  - **created_at**, **started_at**, **completed_at** — Timestamps. **Use case:** Latency metrics (time in queue, processing time) and auditing.
  - **retry_count** — Number of retries so far. **Use case:** “We’ve retried 2 times” and to enforce MAX_RETRIES.
  - **error** — Last error message when failed/retrying. **Use case:** Show users or support why a job failed.
  - **delay_seconds** — If > 0, job goes to the delayed queue and runs later. **Use case:** “Run this in 5 minutes” or “remind in 1 hour”.
  - **Config.json_encoders** — So `datetime` is serialized to ISO strings in JSON. **Use case:** Clean API responses and Redis storage.

- **JobCreate** — Request body for “create job”: `payload` (required), `delay_seconds` (default 0). **Use case:** API validates input and only allows these two knobs.

- **JobResponse** — What we return from “get job status”: id, status, timestamps, retry_count, error. No full payload. **Use case:** Clients get status and diagnostics without exposing internal payload details.

---

## 8. app/utils/backoff.py

**Role:** Compute how long to wait before the next retry. Exponential backoff + optional jitter so retries don’t all fire at once (thundering herd).

- **exponential_backoff(retry_count, base_delay=1.0, max_delay=60.0, exponential_base=2.0, jitter=True)**:
  - **delay = base_delay * (exponential_base ** retry_count)** — 1s, 2s, 4s, 8s, … **Use case:** Give a failing service (e.g. payment gateway) time to recover; avoid constant hammering.
  - **delay = min(delay, max_delay)** — Cap so you don’t wait hours. **Use case:** Bounded delay even after many retries.
  - **jitter** — Add ±25% random. **Use case:** If 100 workers all retry at the same time, jitter spreads load; avoids synchronized spikes.
  - Returns **float** (seconds). **Use case:** Retry handler uses this to schedule the job in the delayed queue for “now + delay” seconds.

---

## 9. app/services/queue_service.py

**Role:** All Redis access for the queue and job state. Implements the actual queue semantics (immediate list + delayed sorted set).

**Redis keys:**
- **job_queue** — List of job IDs to process now (LPUSH at enqueue, BRPOP at dequeue). **Use case:** FIFO processing; workers block on BRPOP so they don’t busy-loop.
- **job:{id}** — Redis string containing the full Job in JSON format. **Use case:** Persist job payload and status; survive restarts.
- **delayed_queue** — Sorted set; score = Unix time when the job should run. **Use case:** “Run at time T” without polling; scheduler and dequeue logic use ZRANGEBYSCORE to find ready jobs.

- **__init__** — `redis = None`, `_connection_lock = asyncio.Lock()`. **Use case:** Lazy connection and thread-safe singleton (double-checked lock in `connect()`).

- **connect()** — If not connected, take the lock, create `aioredis.from_url(...)` with host/port/db/password from settings, set `decode_responses=True` so we get strings not bytes. **Use case:** API and worker both call `connect()`; only one connection is created per process; first request doesn’t block others after connect.

- **disconnect()** — Close Redis and set to None. **Use case:** Clean shutdown in lifespan and worker stop.

- **enqueue_job(job)** — Connect; serialize job to JSON; `SET job:{id} job_data`; if `delay_seconds > 0`, `ZADD delayed_queue score id` with score = now + delay_seconds; else `LPUSH job_queue id`. Returns job id. **Use case:** Submitting a job (immediate or delayed) is one call; API uses this after creating a `Job` instance.

- **dequeue_job(timeout=1.0)** — Connect; get current time; `ZRANGEBYSCORE delayed_queue 0 now LIMIT 0 1`; if any, remove from delayed_queue and LPUSH to job_queue (so delayed jobs become “ready”); then `BRPOP job_queue timeout`; if we got an id, GET job data, parse JSON, return Job else None. **Use case:** Worker calls this in a loop; it blocks up to `timeout` seconds; when a job is ready (immediate or delayed), it’s returned and removed from the queue so only one worker gets it.

- **get_job(job_id)** — GET job:{id}, parse JSON, return Job or None. **Use case:** “Get status” endpoint and internal updates (e.g. before updating status).

- **update_job_status(job_id, status, error=None)** — Get job; set status (and error if given); if PROCESSING set started_at if not set; if COMPLETED or FAILED set completed_at; serialize and SET. **Use case:** Worker marks processing/completed/failed; retry handler marks failed after max retries.

- **increment_retry_count(job_id)** — Get job, increment retry_count, save, return new count. **Use case:** Retry handler calls this before scheduling the next attempt so backoff and MAX_RETRIES use the updated count.

- **requeue_job(job)** — Set status RETRYING, save job, LPUSH job_queue. **Use case:** Alternative to delayed retry (this codebase uses delayed retry via delayed_queue instead; this function is available if you want immediate requeue).

- **queue_service = QueueService()** — Single shared instance. **Use case:** API and worker both use the same interface; in tests you could inject a different implementation.

---

## 10. app/services/retry_handler.py

**Role:** When a job fails, decide whether to retry or mark failed; if retry, increment count, compute backoff, and re-insert into the delayed queue.

- **__init__(max_retries=None)** — Use settings.MAX_RETRIES if not provided. **Use case:** One place to cap retries; tests can pass a smaller value.

- **should_retry(job)** — Return `job.retry_count < self.max_retries`. **Use case:** After N retries we give up and mark the job failed so it doesn’t loop forever.

- **schedule_retry(job, error)**:
  - If not should_retry: update job status to FAILED with “Max retries exceeded…”, log, return. **Use case:** User or operator sees final failure and error message.
  - Else: increment_retry_count in Redis; compute delay = exponential_backoff(retry_count - 1); set job.retry_count, status=RETRYING, error; save job; ZADD delayed_queue with score = now + delay. **Use case:** Job will be moved to job_queue by scheduler/worker when time comes; next attempt is delayed so external services can recover.

---

## 11. app/services/scheduler.py

**Role:** Periodically look at the delayed queue and move any job whose execution time has passed into the main job_queue so workers can pick them up.

- **__init__(check_interval=1.0)** — How often to run the check (seconds). **Use case:** Balance between “run on time” and “don’t hammer Redis”; 1s is a reasonable default.

- **start()** — Connect to Redis; set running=True; loop: call _process_delayed_jobs(), sleep check_interval. **Use case:** Runs inside the worker process as a background task; no separate scheduler process.

- **stop()** — Set running=False so the loop exits. **Use case:** Graceful shutdown with the worker.

- **_process_delayed_jobs()** — now = current Unix time; ZRANGEBYSCORE delayed_queue 0 now (all members with score ≤ now); for each, ZREM then LPUSH job_queue. **Use case:** Delayed jobs become visible to workers exactly when their delay has elapsed; workers don’t need to know about “delayed” vs “immediate”.

---

## 12. app/services/worker.py

**Role:** Pull jobs from the queue, mark them processing, run the job logic, then mark completed or schedule retry/fail. Also runs the scheduler for delayed jobs.

- **process_job(job)** — Placeholder “task” implementation:
  - Log “Processing job” with job_id and payload; sleep 0.1s (simulated work); if payload has `fail: true`, raise; else return True. On exception, log and return False. **Use case:** In production you’d branch on payload (e.g. type or task name) and call real code (send email, resize image, call API). This demonstrates success vs failure and triggers retry logic.

- **Worker __init__(concurrency=None)** — concurrency from settings; create RetryHandler and Scheduler; semaphore(concurrency); tasks list. **Use case:** Limit how many jobs run at once per process so you don’t overload DB or external APIs.

- **start()** — Connect to Redis; set running=True; start scheduler as a task; start `concurrency` tasks each running _worker_loop; await asyncio.gather(*tasks). **Use case:** One process runs N concurrent “worker loops” plus one scheduler; all share the same queue.

- **stop()** — running=False; scheduler.stop(); cancel all tasks; gather with return_exceptions; disconnect Redis. **Use case:** Ctrl+C or SIGTERM stops the worker cleanly.

- **_worker_loop(worker_name)** — While running: acquire semaphore; dequeue_job(timeout=1.0); if job, create_task(_handle_job(job, worker_name)) so we release the semaphore and process in background; on CancelledError break; on other exception log and sleep 1. **Use case:** Each loop only holds the semaphore while waiting for a job; actual work runs in a separate task so other loops can dequeue more jobs. Timeout 1.0 allows the loop to check `running` periodically.

- **_handle_job(job, worker_name)** — update_job_status(PROCESSING); call process_job(job); if success update COMPLETED else call retry_handler.schedule_retry(job, error); on exception update FAILED with error. **Use case:** Status always reflects reality; failures go through retry logic; unexpected exceptions don’t leave jobs stuck in PROCESSING.

- **main()** — Create Worker, start(), on KeyboardInterrupt log and then stop() in finally. **Use case:** `python -m app.services.worker` is the entrypoint in the worker container.

---

## 13. app/api/routes.py

**Role:** HTTP API: create job, get job status, health check.

- **router = APIRouter()** — All routes are added to this router; main.py mounts it at `/api/v1`.

- **create_job(job_create: JobCreate)** — POST /jobs:
  - Build Job(payload=job_create.payload, delay_seconds=job_create.delay_seconds).
  - queue_service.enqueue_job(job).
  - Return 201 with job_id, status, message. On exception return 500 with detail. **Use case:** Client submits work and gets a job ID to poll; no need to wait for the work to finish.

- **get_job_status(job_id)** — GET /jobs/{job_id}:
  - queue_service.get_job(job_id); if None return 404; else return JobResponse(...). On other errors 500. **Use case:** Polling: “Is my export/email/processing done?” and show status/error to the user.

- **health_check()** — GET /health:
  - queue_service.connect(); redis.ping(). Return 200 with status healthy and redis connected. On failure 503. **Use case:** Load balancer or orchestrator checks “is this instance and its Redis connection OK?” before sending traffic.

---

## End-to-end flow (use case: “Send welcome email”)

1. **Client** — POST /api/v1/jobs with `{"payload": {"type": "email", "to": "u@example.com", "template": "welcome"}, "delay_seconds": 0}`.
2. **API (routes.create_job)** — Creates Job, calls queue_service.enqueue_job; job is SET in Redis and ID is LPUSHed to job_queue; returns job_id.
3. **Worker** — One of the _worker_loop tasks does dequeue_job; gets the job; _handle_job updates status to PROCESSING, calls process_job (in a real app this would send the email), then updates to COMPLETED.
4. **Client** — GET /api/v1/jobs/{job_id} until status is "completed" (or "failed"); then shows “Email sent” or the error.

For **delayed** jobs (e.g. “remind in 30 minutes”), the job is ZADDed to delayed_queue with score = now + 1800. The scheduler periodically moves it to job_queue when the time comes; the worker then processes it as above. For **failed** jobs, the retry handler increments retry_count, computes backoff, and ZADDs to delayed_queue so the job is retried later; after MAX_RETRIES it’s marked FAILED.

This implementation guide covers every file and function and how they support these real use cases. For running and deploying, see README.md.
