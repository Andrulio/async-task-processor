import uuid
import json
import asyncio
from datetime import datetime
from typing import Optional, Literal

import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI(title="Task Processor API", version="1.0.0")

REDIS_URL = "redis://redis:6379"
STREAM_NAME = "tasks:stream"
RESULTS_PREFIX = "tasks:result:"
CONSUMER_GROUP = "workers"

# ─── Schemas ──────────────────────────────────────────────────────────────────

class TaskRequest(BaseModel):
    type: Literal["image", "email", "data_pipeline"]
    payload: dict

class TaskResponse(BaseModel):
    task_id: str
    status: str
    created_at: str

class TaskResult(BaseModel):
    task_id: str
    type: str
    status: str
    result: Optional[dict] = None
    error: Optional[str] = None
    created_at: str
    completed_at: Optional[str] = None

# ─── Redis connection ──────────────────────────────────────────────────────────

async def get_redis() -> aioredis.Redis:
    return await aioredis.from_url(REDIS_URL, decode_responses=True)

# ─── Startup: ensure consumer group exists ────────────────────────────────────

@app.on_event("startup")
async def startup():
    redis = await get_redis()
    try:
        await redis.xgroup_create(STREAM_NAME, CONSUMER_GROUP, id="0", mkstream=True)
    except Exception:
        pass  # group already exists
    await redis.aclose()

# ─── Routes ───────────────────────────────────────────────────────────────────

@app.post("/tasks", response_model=TaskResponse, status_code=202)
async def submit_task(task: TaskRequest):
    task_id = str(uuid.uuid4())
    created_at = datetime.utcnow().isoformat()

    redis = await get_redis()

    # Store initial status
    await redis.set(
        f"{RESULTS_PREFIX}{task_id}",
        json.dumps({
            "task_id": task_id,
            "type": task.type,
            "status": "pending",
            "created_at": created_at,
        }),
        ex=3600,  # TTL 1 hour
    )

    # Push to Redis Stream
    await redis.xadd(STREAM_NAME, {
        "task_id": task_id,
        "type": task.type,
        "payload": json.dumps(task.payload),
        "created_at": created_at,
    })

    await redis.aclose()

    return TaskResponse(task_id=task_id, status="pending", created_at=created_at)


@app.get("/tasks/{task_id}", response_model=TaskResult)
async def get_task(task_id: str):
    redis = await get_redis()
    raw = await redis.get(f"{RESULTS_PREFIX}{task_id}")
    await redis.aclose()

    if not raw:
        raise HTTPException(status_code=404, detail="Task not found")

    return TaskResult(**json.loads(raw))


@app.get("/health")
async def health():
    return {"status": "ok", "service": "api"}
