# async-task-processor

A production-ready microservices system for async task processing using **Python**, **FastAPI**, **Redis Streams**, and **asyncio**.

## Architecture

```
┌─────────────────┐     POST /tasks      ┌──────────────────┐
│                 │ ──────────────────►  │                  │
│     Client      │                      │   API Service    │
│                 │ ◄──────────────────  │   (FastAPI)      │
└─────────────────┘    task_id + status  └────────┬─────────┘
                                                  │
                                         XADD to stream
                                                  │
                                                  ▼
                                        ┌─────────────────┐
                                        │  Redis Streams  │
                                        │  tasks:stream   │
                                        └────────┬────────┘
                                                 │
                               XREADGROUP (consumer group)
                                    ┌────────────┴────────────┐
                                    ▼                         ▼
                          ┌─────────────────┐      ┌─────────────────┐
                          │   Worker #1     │      │   Worker #2     │
                          │                 │      │                 │
                          │ asyncio event   │      │ asyncio event   │
                          │ loop            │      │ loop            │
                          │ Semaphore(10)   │      │ Semaphore(10)   │
                          │       │         │      │       │         │
                          │ ThreadPool(4)   │      │ ThreadPool(4)   │
                          └────────┬────────┘      └────────┬────────┘
                                   │                        │
                          ┌────────▼────────────────────────▼────────┐
                          │           Task Handlers                   │
                          │  handle_image | handle_email | handle_dp  │
                          └───────────────────┬───────────────────────┘
                                              │
                                     result saved to Redis
                                              │
                                    GET /tasks/{id} ◄─── Client polls
```

## Key Concepts

### Why Redis Streams (not Pub/Sub)?
| Feature | Pub/Sub | Streams |
|---|---|---|
| Message persistence | ❌ | ✅ |
| Consumer groups | ❌ | ✅ |
| At-least-once delivery | ❌ | ✅ |
| Replay messages | ❌ | ✅ |

### Concurrency Model
```
asyncio event loop          — handles I/O concurrently (Redis reads/writes)
asyncio.Semaphore           — caps max parallel tasks per worker
ThreadPoolExecutor          — runs CPU-bound handlers without blocking the loop
asyncio.gather              — processes each batch concurrently
```

### Fault Tolerance
- **Crash recovery** — on startup, worker re-processes all unACK'd messages
- **Dead messages** — failed tasks are stored with `status: failed` and an error message
- **Horizontal scaling** — add more workers with `docker compose up --scale worker=N`; Redis consumer groups guarantee each message is processed by exactly one worker

## Getting Started

### Prerequisites
- Docker + Docker Compose

### Run

```bash
git clone https://github.com/YOUR_USERNAME/async-task-processor
cd async-task-processor

docker compose up --build
```

API is available at http://localhost:8000  
Interactive docs: http://localhost:8000/docs

### Scale workers

```bash
docker compose up --scale worker=4
```

## API Reference

### Submit a task

```bash
# Image processing
curl -X POST http://localhost:8000/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "type": "image",
    "payload": {"url": "https://example.com/photo.jpg", "width": 1200, "height": 800, "quality": 80}
  }'

# Email notification
curl -X POST http://localhost:8000/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "type": "email",
    "payload": {"to": "user@example.com", "subject": "Your order is ready", "template": "order_ready"}
  }'

# Data pipeline
curl -X POST http://localhost:8000/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "type": "data_pipeline",
    "payload": {"source": "s3://my-bucket/orders.csv", "destination": "postgresql://db/orders", "batch_size": 5000}
  }'
```

**Response:**
```json
{
  "task_id": "3f2a1b4c-...",
  "status": "pending",
  "created_at": "2025-01-01T12:00:00"
}
```

### Poll task result

```bash
curl http://localhost:8000/tasks/3f2a1b4c-...
```

**Response (completed):**
```json
{
  "task_id": "3f2a1b4c-...",
  "type": "image",
  "status": "completed",
  "result": {
    "output_url": "https://cdn.example.com/processed/abc123.jpg",
    "compressed_size_kb": 312,
    "compression_ratio": 0.18
  },
  "created_at": "2025-01-01T12:00:00",
  "completed_at": "2025-01-01T12:00:01.823"
}
```

## Project Structure

```
async-task-processor/
├── api_service/
│   ├── main.py           # FastAPI app, routes, Redis Stream producer
│   ├── Dockerfile
│   └── requirements.txt
├── worker_service/
│   ├── worker.py         # asyncio event loop, consumer group, semaphore
│   ├── handlers.py       # business logic for each task type
│   ├── Dockerfile
│   └── requirements.txt
├── docker-compose.yml
└── README.md
```

## Configuration

Worker environment variables:

| Variable | Default | Description |
|---|---|---|
| `MAX_CONCURRENT_TASKS` | `10` | Max tasks processed simultaneously per worker |
| `THREAD_POOL_SIZE` | `4` | Threads for CPU-bound handlers |
| `BATCH_SIZE` | `5` | Messages read per Redis poll |
| `CONSUMER_NAME` | `worker-1` | Unique name for consumer group tracking |

## Tech Stack

- **FastAPI** — async REST API
- **Redis Streams** — persistent message queue with consumer groups
- **asyncio** — non-blocking I/O, event loop
- **ThreadPoolExecutor** — CPU-bound task isolation
- **Docker Compose** — local orchestration
