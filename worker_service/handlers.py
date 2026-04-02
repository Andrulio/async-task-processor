"""
Task Handlers
=============
Each handler runs in a ThreadPoolExecutor thread (CPU-bound simulation).
In production these would call real libraries: Pillow, SMTP, pandas, etc.
"""

import time
import random
import hashlib
import logging

log = logging.getLogger(__name__)


def handle_image(payload: dict) -> dict:
    """
    Simulates image processing: resize + compress + generate hash.
    In production: use Pillow (PIL) for actual image manipulation.
    """
    url = payload.get("url", "no-url")
    target_width = payload.get("width", 800)
    target_height = payload.get("height", 600)
    quality = payload.get("quality", 85)

    log.info(f"Processing image: {url} → {target_width}x{target_height}")

    # Simulate CPU-bound work (e.g. compression)
    time.sleep(random.uniform(0.5, 2.0))

    # Simulate output
    fake_hash = hashlib.md5(url.encode()).hexdigest()
    original_size_kb = random.randint(500, 5000)
    compressed_size_kb = int(original_size_kb * (quality / 100) * 0.6)

    return {
        "original_url": url,
        "output_url": f"https://cdn.example.com/processed/{fake_hash}.jpg",
        "dimensions": f"{target_width}x{target_height}",
        "original_size_kb": original_size_kb,
        "compressed_size_kb": compressed_size_kb,
        "compression_ratio": round(compressed_size_kb / original_size_kb, 2),
        "format": "JPEG",
    }


def handle_email(payload: dict) -> dict:
    """
    Simulates sending an email notification.
    In production: use smtplib, sendgrid, or boto3 SES.
    """
    to = payload.get("to", "user@example.com")
    subject = payload.get("subject", "(no subject)")
    template = payload.get("template", "default")

    log.info(f"Sending email to {to}: '{subject}'")

    # Simulate SMTP latency
    time.sleep(random.uniform(0.1, 0.8))

    # Simulate occasional soft failures (5% chance) with retry logic
    if random.random() < 0.05:
        raise ConnectionError(f"SMTP timeout for {to}")

    message_id = hashlib.sha1(f"{to}{subject}".encode()).hexdigest()[:16]

    return {
        "to": to,
        "subject": subject,
        "template": template,
        "message_id": message_id,
        "provider": "sendgrid",
        "status": "delivered",
    }


def handle_data_pipeline(payload: dict) -> dict:
    """
    Simulates a data pipeline: read CSV → validate → transform → load to DB.
    In production: use pandas + SQLAlchemy.
    """
    source = payload.get("source", "s3://bucket/data.csv")
    destination = payload.get("destination", "postgresql://db/table")
    batch_size = payload.get("batch_size", 1000)

    log.info(f"Running pipeline: {source} → {destination}")

    # Simulate multi-stage pipeline
    stages = ["read", "validate", "transform", "load"]
    stage_times = {}

    for stage in stages:
        t = random.uniform(0.2, 1.0)
        time.sleep(t)
        stage_times[stage] = round(t, 3)
        log.info(f"  Stage '{stage}' done in {t:.2f}s")

    total_rows = random.randint(batch_size, batch_size * 10)
    invalid_rows = random.randint(0, int(total_rows * 0.02))  # up to 2% invalid

    return {
        "source": source,
        "destination": destination,
        "rows_read": total_rows,
        "rows_valid": total_rows - invalid_rows,
        "rows_invalid": invalid_rows,
        "stage_durations_sec": stage_times,
        "total_duration_sec": round(sum(stage_times.values()), 3),
    }
