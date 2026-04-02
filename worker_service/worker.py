"""
Worker Service
==============
Reads tasks from Redis Streams using consumer groups.
Processes tasks concurrently with asyncio + ThreadPoolExecutor for CPU-bound work.

Architecture:
  Redis Stream → Consumer Group → asyncio task pool → handlers
                                        ↓
                               ThreadPoolExecutor (CPU-bound tasks)
"""

import asyncio
import json
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import redis.asyncio as aioredis

from handlers import handle_image, handle_email, handle_data_pipeline

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] worker-%(process)d: %(message)s",
)
log = logging.getLogger(__name__)

# ─── Config ───────────────────────────────────────────────────────────────────

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379")
STREAM_NAME = "tasks:stream"
CONSUMER_GROUP = "workers"
CONSUMER_NAME = os.getenv("CONSUMER_NAME", "worker-1")
RESULTS_PREFIX = "tasks:result:"

MAX_CONCURRENT_TASKS = int(os.getenv("MAX_CONCURRENT_TASKS", "10"))
THREAD_POOL_SIZE = int(os.getenv("THREAD_POOL_SIZE", "4"))
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "5"))
BLOCK_MS = 2000  # wait up to 2s for new messages

TASK_HANDLERS = {
    "image": handle_image,
    "email": handle_email,
    "data_pipeline": handle_data_pipeline,
}

# ─── Core worker logic ────────────────────────────────────────────────────────

async def process_task(
    redis: aioredis.Redis,
    executor: ThreadPoolExecutor,
    semaphore: asyncio.Semaphore,
    msg_id: str,
    data: dict,
) -> None:
    task_id = data.get("task_id", "unknown")
    task_type = data.get("type", "unknown")
    payload = json.loads(data.get("payload", "{}"))

    async with semaphore:
        log.info(f"[{task_id}] Starting {task_type} task")
        started_at = datetime.utcnow().isoformat()

        # Mark as processing
        await _update_status(redis, task_id, task_type, "processing", started_at=started_at)

        try:
            handler = TASK_HANDLERS.get(task_type)
            if not handler:
                raise ValueError(f"Unknown task type: {task_type}")

            loop = asyncio.get_event_loop()

            # CPU-bound handlers run in thread pool to avoid blocking the event loop
            result = await loop.run_in_executor(executor, handler, payload)

            completed_at = datetime.utcnow().isoformat()
            await _update_status(
                redis, task_id, task_type, "completed",
                result=result, completed_at=completed_at
            )
            log.info(f"[{task_id}] ✓ Completed {task_type}")

        except Exception as exc:
            log.error(f"[{task_id}] ✗ Failed: {exc}")
            await _update_status(
                redis, task_id, task_type, "failed",
                error=str(exc),
                completed_at=datetime.utcnow().isoformat()
            )

        finally:
            # ACK the message so it won't be redelivered
            await redis.xack(STREAM_NAME, CONSUMER_GROUP, msg_id)


async def _update_status(
    redis: aioredis.Redis,
    task_id: str,
    task_type: str,
    status: str,
    result: dict = None,
    error: str = None,
    started_at: str = None,
    completed_at: str = None,
) -> None:
    key = f"{RESULTS_PREFIX}{task_id}"
    raw = await redis.get(key)
    data = json.loads(raw) if raw else {"task_id": task_id, "type": task_type}

    data["status"] = status
    if result is not None:
        data["result"] = result
    if error is not None:
        data["error"] = error
    if completed_at is not None:
        data["completed_at"] = completed_at

    await redis.set(key, json.dumps(data), ex=3600)


# ─── Main event loop ──────────────────────────────────────────────────────────

async def run_worker():
    log.info(f"Worker '{CONSUMER_NAME}' starting | concurrency={MAX_CONCURRENT_TASKS}")

    redis = await aioredis.from_url(REDIS_URL, decode_responses=True)
    executor = ThreadPoolExecutor(max_workers=THREAD_POOL_SIZE, thread_name_prefix="task-worker")
    semaphore = asyncio.Semaphore(MAX_CONCURRENT_TASKS)

    # Recover pending (unacknowledged) messages from previous crashes
    await recover_pending(redis, executor, semaphore)

    log.info("Listening for new tasks...")

    while True:
        try:
            # XREADGROUP: blocking read from consumer group
            messages = await redis.xreadgroup(
                groupname=CONSUMER_GROUP,
                consumername=CONSUMER_NAME,
                streams={STREAM_NAME: ">"},  # ">" = only new messages
                count=BATCH_SIZE,
                block=BLOCK_MS,
            )

            if not messages:
                continue

            tasks = []
            for stream, entries in messages:
                for msg_id, data in entries:
                    task = asyncio.create_task(
                        process_task(redis, executor, semaphore, msg_id, data)
                    )
                    tasks.append(task)

            # Fire and forget — semaphore controls max concurrency
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)

        except aioredis.ConnectionError:
            log.warning("Redis connection lost, retrying in 3s...")
            await asyncio.sleep(3)
        except Exception as exc:
            log.exception(f"Unexpected error: {exc}")
            await asyncio.sleep(1)


async def recover_pending(
    redis: aioredis.Redis,
    executor: ThreadPoolExecutor,
    semaphore: asyncio.Semaphore,
):
    """Re-process messages that were claimed but never ACK'd (e.g. after crash)."""
    log.info("Checking for pending messages...")
    pending = await redis.xreadgroup(
        groupname=CONSUMER_GROUP,
        consumername=CONSUMER_NAME,
        streams={STREAM_NAME: "0"},  # "0" = pending messages for this consumer
        count=100,
    )
    count = sum(len(entries) for _, entries in pending) if pending else 0
    if count:
        log.warning(f"Recovering {count} pending messages")
        tasks = []
        for stream, entries in pending:
            for msg_id, data in entries:
                tasks.append(
                    asyncio.create_task(
                        process_task(redis, executor, semaphore, msg_id, data)
                    )
                )
        await asyncio.gather(*tasks, return_exceptions=True)
    else:
        log.info("No pending messages")


if __name__ == "__main__":
    asyncio.run(run_worker())
