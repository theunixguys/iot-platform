

import asyncio
import json
import logging
import math
import time
import alerts
import configuration
import availability

from datetime import datetime, timezone
from pathlib import Path
from contextlib import asynccontextmanager
from typing import Any, Literal

import httpx

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

import os
import hmac

from fastapi import Header

import storage
import metrics as persistent_metrics
from monitoring import Monitor
monitor = Monitor()
from hardening import Circuit, drain
influx_circuit = Circuit()
monitor.circuit = influx_circuit
from contextlib import suppress


# ====================================
# Application configuration
# ====================================

VERSION = "1.0.0"
BASE_DIR = Path(__file__).resolve().parent
START_TIME = time.monotonic()

config = configuration.load_config(
    BASE_DIR / "config.json"
)

influx_config = config["influxdb"]
device_config = config["devices"]
defaults = config["defaults"]
storage.LIMITS.update(config.get("queue_limits", {}))
availability_config = config.get(
    "availability",
    {}
)


# ====================================
# Logging
# ====================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

logging.getLogger("httpx").setLevel(
    logging.WARNING
)

logging.getLogger("httpcore").setLevel(
    logging.WARNING
)

logger = logging.getLogger("iot-collector")


# ====================================
# Application state
# ====================================

devices = {}
device_locks = {}
availability_states = {}
availability_last_seen = {}

metrics = {
    "queue_capacity_rejections": 0,
    "stale_boot_messages": 0,
    "alerts_triggered": 0,
    "alerts_queued": 0,
    "alerts_suppressed": 0,
    "discord_delivered": 0,
    "discord_delivery_failures": 0,
    "messages_received": 0,
    "messages_accepted": 0,
    "messages_rejected": 0,
    "duplicate_messages": 0,
    "out_of_order_messages": 0,
    "device_reboots": 0,
    "influx_write_requests": 0,
    "influx_points_written": 0,
    "influx_write_failures": 0,
    "presence_transitions": 0,
    "sqlite_commit_failures": 0,
    "queue_items_delivered": 0,
    "queue_delivery_failures": 0,
    "availability_transitions": 0,
    "device_offline_events": 0,
    "device_recovery_events": 0,
    "sensor_degraded_events": 0,
    "sensor_recovery_events": 0,
    "availability_commit_failures": 0,
    "availability_worker_errors": 0,
    "metrics_checkpoint_failures": 0,
    "metrics_publish_failures": 0,
    "metrics_publish_successes": 0,
    "monitor_sample_failures": 0,
    "monitor_publish_failures": 0,
    "monitor_publish_successes": 0,
    "monitor_alert_failures": 0,
    "monitor_alert_successes": 0
}

influx_client = None


# ====================================
# Application lifecycle
# ====================================

def record_availability_events(events):

    metric_names = {
        "offline":
            "device_offline_events",

        "recovery":
            "device_recovery_events",

        "sensor_degraded":
            "sensor_degraded_events",

        "sensor_recovered":
            "sensor_recovery_events"
    }

    for event in events:

        metrics["availability_transitions"] += 1

        event_type = event["event_type"]

        metric_name = metric_names.get(
            event_type
        )

        if metric_name:

            metrics[metric_name] += 1

        log = (
            logger.warning
            if event_type in (
                "offline",
                "sensor_degraded"
            )
            else logger.info
        )

        log(
            "AVAILABILITY CHANGE: "
            "%s component=%s %s -> %s "
            "previous_duration=%.1fs",
            event["device_id"],
            event["component"],
            event["old_state"],
            event["new_state"],
            event["previous_duration_seconds"]
        )

def restore_availability():

    restored = storage.load_availability()

    now_wall = time.time()
    now_mono = time.monotonic()

    availability_states.clear()
    availability_last_seen.clear()

    for device_id, settings in device_config.items():

        if not settings.get("enabled", True):
            continue

        state = restored.get(device_id)

        if state is None:

            state = availability.new_state(
                device_id,
                now=now_wall
            )

            # Migrate previously known devices
            # from the existing telemetry state.

            previous = devices.get(device_id)

            if previous is not None:

                last_seen = datetime.fromisoformat(
                    previous["last_seen"]
                ).timestamp()

                state, _ = (
                    availability.process_heartbeat(
                        state,
                        previous,
                        now=last_seen
                    )
                )

            storage.save_availability(state)

        availability_states[device_id] = state

        last_seen = state["last_seen"]

        if last_seen is not None:

            elapsed = max(
                0,
                now_wall - last_seen
            )

            availability_last_seen[device_id] = (
                now_mono - elapsed
            )

        logger.info(
            "AVAILABILITY RESTORED: "
            "%s device=%s sensor=%s",
            device_id,
            state["device_state"],
            state["sensor_state"]
        )

@asynccontextmanager
async def lifespan(app: FastAPI):

    global influx_client

    for device_id, settings in device_config.items():
        if settings.get("enabled", True) and not os.getenv(settings["api_key_env"]):
            raise RuntimeError(f"Missing API key environment variable for {device_id}")
    storage.initialize()
    persistent_metrics.initialize(metrics)

    # Restore device state from SQLite.

    now_wall = time.time()
    now_mono = time.monotonic()

    for device_id, record in storage.load_devices().items():

        last_seen = record["last_seen"]
        last_write = record["last_write"]

        devices[device_id] = {
            **record["payload"],

            "last_seen": datetime.fromtimestamp(
                last_seen,
                timezone.utc
            ).isoformat(),

            "_last_seen_monotonic": (
                now_mono -
                max(0, now_wall - last_seen)
            ),

            "_last_write_monotonic": (
                now_mono -
                max(0, now_wall - last_write)
                if last_write is not None
                else None
            )
        }

    influx_client = httpx.AsyncClient(
        base_url=influx_config["url"],
        timeout=influx_config.get(
            "timeout_seconds",
            3
        )
    )

    logger.info(
        "IoT Collector v%s starting",
        VERSION
    )

    logger.info(
        "Registered devices: %s",
        ", ".join(device_config.keys())
    )

    logger.info(
        "Restored %d devices from SQLite",
        len(devices)
    )

    logger.info(
        "Storage status: %s",
        storage.stats()
    )

    restore_availability()

    workers = []
    def start_worker(name, function, stale_after):
        monitor.register(name, stale_after)
        task = asyncio.create_task(function(), name=name)
        monitor.workers[name]['task'] = task
        workers.append(task)

    start_worker('influxdb', influx_worker, 30)
    start_worker('discord', discord_worker, 30)
    start_worker('metrics', metrics_worker, 45)
    if availability_config.get('enabled', True):
        start_worker('availability', availability_worker,
                     max(30, availability_config.get('startup_grace_seconds', 60)+15,
                         availability_config.get('check_interval_seconds', 5)+15))
    start_worker('monitor', monitor_worker, 45)

    try:

        yield

    finally:

        for worker in workers:
            worker.cancel()

        await asyncio.gather(
            *workers,
            return_exceptions=True
        )

        try:
            persistent_metrics.checkpoint(metrics)
        except Exception:
            logger.exception("Final metrics checkpoint failed")
        finally:
            await influx_client.aclose()


app = FastAPI(
    title="IoT Collector",
    version=VERSION,
    lifespan=lifespan
)


# ====================================
# Telemetry schema
# ====================================

class Telemetry(BaseModel):

    schema_version: Literal[1]

    device_id: str = Field(
        min_length=1,
        max_length=64,
        pattern=r"^[a-zA-Z0-9_-]+$"
    )

    device_type: str = Field(
        min_length=1,
        max_length=32
    )

    firmware_version: str
    boot_id: str

    sequence: int = Field(ge=0)
    uptime_seconds: int = Field(ge=0)

    wifi_rssi: int | None = None

    data: dict[str, Any]


# ====================================
# InfluxDB line protocol
# ====================================

def escape_measurement(value):

    return (
        str(value)
        .replace("\\", "\\\\")
        .replace(",", "\\,")
        .replace(" ", "\\ ")
    )


def escape_key(value):

    return (
        escape_measurement(value)
        .replace("=", "\\=")
    )


def encode_field(value):

    if isinstance(value, bool):
        return "true" if value else "false"

    if isinstance(value, int):
        if -(2**63) <= value < 2**63:
            return f"{value}i"
        return None

    if isinstance(value, float):
        if math.isfinite(value):
            return repr(value)
        return None

    if isinstance(value, str):

        if "\n" in value or "\r" in value:
            return None

        escaped = (
            value
            .replace("\\", "\\\\")
            .replace('"', '\\"')
        )

        return f'"{escaped}"'

    # Null values and nested objects are omitted.

    return None


def line_protocol(measurement, tags, fields, timestamp):

    tag_parts = []

    for key, value in sorted(tags.items()):

        if value is not None:

            tag_parts.append(
                f"{escape_key(key)}={escape_key(value)}"
            )

    field_parts = []

    for key, value in fields.items():

        if not key or "\n" in key or "\r" in key:
            continue

        encoded = encode_field(value)

        if encoded is not None:

            field_parts.append(
                f"{escape_key(key)}={encoded}"
            )

    if not field_parts:
        return None

    prefix = escape_measurement(measurement)

    if tag_parts:
        prefix += "," + ",".join(tag_parts)

    return (
        prefix + " " +
        ",".join(field_parts) +
        " " + str(timestamp)
    )


# ====================================
# InfluxDB writer
# ====================================

async def write_influx(lines, retention_policy):

    lines = [line for line in lines if line]

    if not lines:
        return True

    if not influx_config.get("enabled", True):
        return True

    metrics["influx_write_requests"] += 1

    try:

        response = await influx_client.post(
            "/write",
            params={
                "db": influx_config["database"],
                "rp": retention_policy,
                "precision": "ns"
            },
            content="\n".join(lines).encode("utf-8"),
            headers={
                "Content-Type": "text/plain"
            }
        )

        if response.status_code != 204:

            raise RuntimeError(
                f"HTTP {response.status_code}: "
                f"{response.text}"
            )

        metrics["influx_points_written"] += len(lines)

        return True

    except Exception as exc:

        metrics["influx_write_failures"] += 1

        logger.error(
            "INFLUX WRITE FAILED: %s",
            exc
        )

        return False

async def send_batch(lines, rp):
    if not influx_config.get("enabled", True):
        return "ok"
    started = time.monotonic()
    metrics["influx_write_requests"] += 1
    result = "retry"
    try:
        response = await influx_client.post("/write", params={"db":influx_config["database"], "rp":rp, "precision":"ns"}, content="\n".join(lines).encode(), headers={"Content-Type":"text/plain"})
        if response.status_code == 204:
            result = "ok"
            metrics["influx_points_written"] += len(lines)
        elif response.status_code == 413 or (response.status_code == 400 and any(marker in response.text.lower() for marker in ("unable to parse", "field type conflict", "partial write"))):
            result = "invalid"
        else:
            logger.warning("Influx delivery HTTP %s", response.status_code)
    except httpx.HTTPError:
        logger.warning("Influx delivery transport failure")
    monitor.delivery("influxdb", started, result == "ok")
    if result != "ok":
        metrics["influx_write_failures"] += 1
        metrics["queue_delivery_failures"] += 1
    return result


def count_delivered(count):
    metrics["queue_items_delivered"] += count


async def influx_worker():
    # Release legacy per-item backoff on upgrade/restart; timestamps stay intact.
    storage.release_influx_retries()
    while True:
        try:
            monitor.tick("influxdb")
            if influx_circuit.state != "closed":
                if not influx_circuit.ready():
                    await asyncio.sleep(0.5)
                    continue
                influx_circuit.state = "half-open"
                try:
                    ok = (await influx_client.get("/ping")).status_code == 204
                except httpx.HTTPError:
                    ok = False
                if not ok:
                    influx_circuit.fail()
                    continue
                storage.release_influx_retries()
                influx_circuit.recover()
            items = storage.get_pending("influxdb", limit=100)
            await drain(items, send_batch, storage, influx_circuit, count_delivered)
            await asyncio.sleep(0.05 if items else 0.5)
        except asyncio.CancelledError:
            raise
        except Exception:
            monitor.error("influxdb")
            logger.exception("InfluxDB worker error")
            influx_circuit.fail()
            await asyncio.sleep(1)


async def discord_worker():

    logger.info("Discord delivery worker started")

    async with httpx.AsyncClient(
        timeout=10
    ) as client:

        while True:

            try:

                monitor.tick("discord")
                items = storage.get_pending(
                    "discord",
                    limit=10
                )

                for item in items:

                    notification = item["payload"]

                    monitor.tick("discord")
                    started = time.monotonic()
                    success, error, retry_after, permanent = (
                        await alerts.deliver_notification_detailed(
                            client,
                            notification
                        )
                    )

                    monitor.delivery("discord", started, success)
                    if success:

                        storage.acknowledge(
                            item["id"]
                        )

                        metrics[
                            "discord_delivered"
                        ] += 1

                        logger.info(
                            "DISCORD DELIVERED: "
                            "%s rule=%s",
                            notification["device_id"],
                            notification["rule_id"]
                        )

                    else:

                        if permanent:
                            storage.quarantine(item["id"], error)
                        else:
                            storage.retry(item["id"], error, retry_after)
                            if retry_after:
                                # Conservative destination-wide pause; keep worker heartbeat alive.
                                until = time.monotonic() + retry_after
                                while time.monotonic() < until:
                                    monitor.tick("discord")
                                    await asyncio.sleep(min(1, max(0, until-time.monotonic())))

                        metrics[
                            "discord_delivery_failures"
                        ] += 1

                        logger.warning(
                            "DISCORD DELIVERY FAILED: "
                            "%s rule=%s error=%s",
                            notification["device_id"],
                            notification["rule_id"],
                            error
                        )

                        break

                await asyncio.sleep(
                    0.25 if items else 1
                )

            except asyncio.CancelledError:
                raise

            except Exception:

                monitor.error("discord")
                logger.exception(
                    "Discord worker error"
                )

                await asyncio.sleep(5)


async def availability_worker():

    interval = availability_config.get(
        "check_interval_seconds",
        5
    )

    startup_grace = availability_config.get(
        "startup_grace_seconds",
        60
    )

    logger.info(
        "Availability worker started: "
        "interval=%ss startup_grace=%ss",
        interval,
        startup_grace
    )

    await asyncio.sleep(startup_grace)
    monitor.workers["availability"]["stale_after"] = max(30, interval+15)

    while True:

        try:

            monitor.tick("availability")
            for device_id, settings in (
                device_config.items()
            ):

                if not settings.get(
                    "enabled",
                    True
                ):
                    continue

                lock = device_locks.setdefault(
                    device_id,
                    asyncio.Lock()
                )

                async with lock:

                    state = availability_states.get(
                        device_id
                    )

                    if state is None:
                        continue

                    if state["device_state"] != "online":
                        continue

                    last_seen_mono = (
                        availability_last_seen.get(
                            device_id
                        )
                    )

                    if last_seen_mono is None:
                        continue

                    timeout = settings.get(
                        "offline_timeout_seconds",
                        defaults.get(
                            "offline_timeout_seconds",
                            30
                        )
                    )

                    elapsed = max(
                        0,
                        time.monotonic() - last_seen_mono
                    )

                    if elapsed < timeout:
                        continue

                    now_wall = time.time()

                    # Timeout was established using
                    # monotonic time. Use wall time
                    # for persistent event timestamps.

                    next_state = state.copy()
                    events = []

                    availability.transition(
                        next_state,
                        "device",
                        "offline",
                        now_wall,
                        events
                    )

                    availability.transition(
                        next_state,
                        "sensor",
                        "unknown",
                        now_wall,
                        events
                    )

                    try:

                        
                        queued_writes, notifications = (
                            build_availability_deliveries(
                                next_state,
                                events,
                                settings,
                                time.time_ns()
                            )
                        )

                        notifications_queued = (
                            storage.commit_availability(
                                next_state,
                                queued_writes,
                                notifications
                            )
                        )


                    except Exception:

                        metrics[
                            "availability_commit_failures"
                        ] += 1

                        logger.exception(
                            "AVAILABILITY COMMIT FAILED: %s",
                            device_id
                        )

                        continue

                    metrics["alerts_triggered"] += (
                        len(notifications)
                    )

                    metrics["alerts_queued"] += (
                        notifications_queued
                    )

                    metrics["alerts_suppressed"] += (
                        len(notifications)
                        - notifications_queued
                    )

                    availability_states[device_id] = (
                        next_state
                    )

                    record_availability_events(
                        events
                    )

            await asyncio.sleep(interval)

        except asyncio.CancelledError:

            raise

        except Exception:

            monitor.error("availability")
            metrics[
                "availability_worker_errors"
            ] += 1

            logger.exception(
                "Availability worker error"
            )

            await asyncio.sleep(5)


# ====================================
# Sensor telemetry writer
# ====================================

def build_telemetry(payload, settings, timestamp):

    measurement = settings.get(
        "measurement",
        payload.device_type
    )

    sensor_line = line_protocol(
        measurement,
        {
            "device_id": payload.device_id
        },
        payload.data,
        timestamp
    )

    health_line = line_protocol(
        "device_health",
        {
            "device_id": payload.device_id,
            "device_type": payload.device_type
        },
        {
            "wifi_rssi": payload.wifi_rssi,
            "uptime_seconds": payload.uptime_seconds,
            "firmware_version": payload.firmware_version,
            "boot_id": payload.boot_id,
            "sequence": payload.sequence,
            "online": True
        },
        timestamp
    )

    return (
        "influxdb",
        {
            "retention_policy":
                influx_config["retention_policy"],

            "lines": [
                line
                for line in [sensor_line, health_line]
                if line
            ]
        }
    )


# ====================================
# Event writer
# ====================================

def build_event(payload, event_type,
                      message, timestamp, extra=None):

    fields = {
        "message": message,
        "boot_id": payload.boot_id,
        "sequence": payload.sequence
    }

    if extra:
        fields.update(extra)

    line = line_protocol(
        "events",
        {
            "device_id": payload.device_id,
            "device_type": payload.device_type,
            "event_type": event_type
        },
        fields,
        timestamp
    )

    return (
        "influxdb",
        {
            "retention_policy":
                influx_config["event_retention_policy"],

            "lines": [line] if line else []
        }
    )


# ====================================
# Presence state helper
# ====================================

def get_presence(data):

    if data.get("zone_valid") is not True:
        return None

    value = data.get("zone_presence")

    if type(value) is bool:
        return value

    return None


# ====================================
# Telemetry processing
# ====================================

async def process_telemetry(payload: Telemetry):

    metrics["messages_received"] += 1

    device_id = payload.device_id
    settings = device_config.get(device_id)

    if not settings:

        metrics["messages_rejected"] += 1

        raise HTTPException(
            status_code=403,
            detail="Device not registered"
        )

    if not settings.get("enabled", True):

        metrics["messages_rejected"] += 1

        raise HTTPException(
            status_code=403,
            detail="Device disabled"
        )

    if settings["type"] != payload.device_type:

        metrics["messages_rejected"] += 1

        raise HTTPException(
            status_code=400,
            detail="Device type mismatch"
        )

    if payload.device_type == "presence":

        valid = payload.data.get("zone_valid")
        presence = payload.data.get("zone_presence")

        if type(valid) is not bool or (
            valid and type(presence) is not bool
        ):

            metrics["messages_rejected"] += 1

            raise HTTPException(
                status_code=422,
                detail="Invalid presence state"
            )

    lock = device_locks.setdefault(
        device_id,
        asyncio.Lock()
    )

    async with lock:

        return await process_device(
            payload,
            settings
        )



def build_availability_deliveries(
    state,
    events,
    settings,
    timestamp
):

    queued_writes = []
    notifications = []

    if not events:
        return queued_writes, notifications

    device_id = state["device_id"]
    device_type = settings["type"]

    tags = {
        "device_id": device_id,
        "device_type": device_type
    }

    # Historical availability measurement.

    availability_line = line_protocol(

        "device_availability",

        tags,

        {
            "device_state":
                state["device_state"],

            "sensor_state":
                state["sensor_state"],

            "online":
                state["device_state"] == "online",

            "device_state_code": {
                "unknown": 0,
                "online": 1,
                "offline": 2
            }[state["device_state"]],

            "sensor_state_code": {
                "unknown": 0,
                "healthy": 1,
                "degraded": 2
            }[state["sensor_state"]],

            "offline_count":
                state["offline_count"],

            "degraded_count":
                state["degraded_count"]
        },

        timestamp
    )

    health_lines = [availability_line]

    # Explicitly mark device health offline.
    # Do not write stale sensor readings.

    if state["device_state"] == "offline":

        health_lines.append(
            line_protocol(
                "device_health",
                tags,
                {
                    "online": False
                },
                timestamp
            )
        )

    queued_writes.append((

        "influxdb",

        {
            "retention_policy":
                influx_config["event_retention_policy"],

            "lines": [
                line for line in health_lines[:1]
                if line
            ]
        }
    ))

    if len(health_lines) > 1:

        queued_writes.append((

            "influxdb",

            {
                "retention_policy":
                    influx_config["retention_policy"],

                "lines": [
                    line for line in health_lines[1:]
                    if line
                ]
            }
        ))

    # Individual transition events.

    event_lines = []

    for index, event in enumerate(events):

        event_type = event["event_type"]

        event_tags = {
            **tags,
            "event_type": event_type
        }

        fields = {

            "component":
                event["component"],

            "old_state":
                event["old_state"],

            "new_state":
                event["new_state"],

            "previous_duration_seconds":
                event["previous_duration_seconds"],

            "message": (
                f"{device_id}: "
                f"{event['component']} "
                f"{event['old_state']} -> "
                f"{event['new_state']}"
            )
        }

        event_lines.append(
            line_protocol(
                "events",
                event_tags,
                fields,
                timestamp + 100 + index
            )
        )

        notification = (
            alerts.build_availability_notification(
                event,
                state,
                settings
            )
        )

        if notification is not None:

            notifications.append(
                notification
            )

    queued_writes.append((

        "influxdb",

        {
            "retention_policy":
                influx_config["event_retention_policy"],

            "lines": [
                line for line in event_lines
                if line
            ]
        }
    ))

    return queued_writes, notifications


async def process_device(payload, settings):

    device_id = payload.device_id
    previous = devices.get(device_id)

    now_wall = time.time()
    now_monotonic = time.monotonic()
    timestamp = time.time_ns()

    now = datetime.fromtimestamp(
        now_wall,
        timezone.utc
    )

    new_device = previous is None

    reboot = (
        previous is not None and
        previous["boot_id"] != payload.boot_id
    )

    if reboot and storage.is_retired_boot(device_id, payload.boot_id):
        metrics["stale_boot_messages"] += 1
        return {"status": "stale_boot", "device_id": device_id, "sequence": payload.sequence}

    if previous and not reboot:

        if payload.sequence == previous["sequence"]:

            metrics["duplicate_messages"] += 1

            return {
                "status": "duplicate",
                "device_id": device_id,
                "sequence": payload.sequence
            }

        if payload.sequence < previous["sequence"]:

            metrics["out_of_order_messages"] += 1

            return {
                "status": "out_of_order",
                "device_id": device_id,
                "sequence": payload.sequence
            }


    # --------------------------------
    # Evaluate device availability
    # --------------------------------

    current_availability = (
        availability_states.get(device_id)
    )

    if current_availability is None:

        current_availability = (
            availability.new_state(
                device_id,
                now=now_wall
            )
        )

    next_availability, availability_events = (
        availability.process_heartbeat(
            current_availability,
            payload.model_dump(),
            now=now_wall
        )
    )

    # --------------------------------
    # Detect presence transitions
    # --------------------------------

    presence_changed = False
    event = None

    if payload.device_type == "presence":

        old_presence = (
            get_presence(previous["data"])
            if previous else None
        )

        new_presence = get_presence(
            payload.data
        )

        presence_changed = (
            new_presence is not old_presence
        )

        if presence_changed:

            if new_presence is True:
                event_type = "presence_detected"

            elif new_presence is False:
                event_type = "presence_clear"

            else:
                event_type = "presence_unknown"

            event = {
                "type": event_type,
                "message": (
                    f"{device_id}: "
                    f"{old_presence} -> {new_presence}"
                ),
                "fields": {
                    "old_state": str(old_presence),
                    "new_state": str(new_presence),
                    "presence_event_count":
                        payload.data.get(
                            "presence_event_count"
                        )
                }
            }

    # --------------------------------
    # Determine whether to queue data
    # --------------------------------

    write_interval = settings.get(
        "write_interval_seconds",
        defaults.get("write_interval_seconds", 5)
    )

    last_write = (
        previous.get("_last_write_monotonic")
        if previous else None
    )

    should_write = (
        new_device or
        reboot or
        presence_changed or
        last_write is None or
        now_monotonic - last_write >= write_interval
    )
    if availability_events:
        should_write = True

    queued_writes = []

    telemetry_queued = False
    event_queued = False

    if should_write:

        queued_writes.append(
            build_telemetry(
                payload,
                settings,
                timestamp
            )
        )

        queued_writes[-1][1]["critical"] = bool(new_device or reboot or presence_changed or availability_events)
        telemetry_queued = True
        last_write = now_monotonic

    if event:

        queued_writes.append(
            build_event(
                payload,
                event["type"],
                event["message"],
                timestamp,
                event["fields"]
            )
        )

        event_queued = True

    if reboot:

        queued_writes.append(
            build_event(
                payload,
                "device_reboot",
                f"{device_id} rebooted",
                timestamp + 1
            )
        )

    # --------------------------------
    # Evaluate configured alert rules
    # --------------------------------

    
    # Avoid comparing presence against stale
    # readings from before an outage.

    alert_previous = previous

    if (
        current_availability["device_state"] != "online"
        or
        current_availability["sensor_state"] == "degraded"
    ):

        alert_previous = None

    if reboot:
        alert_previous = None
    notifications = alerts.evaluate_rules(
        payload.model_dump(),
        alert_previous,
        settings
    )

    availability_writes, availability_notifications = (
        build_availability_deliveries(
            next_availability,
            availability_events,
            settings,
            timestamp
        )
    )

    queued_writes.extend(
        availability_writes
    )

    notifications.extend(
        availability_notifications
    )

    if reboot:

        reboot_event = {
            "device_id": device_id,
            "event_type": "reboot",
            "component": "device",
            "old_state": "online",
            "new_state": "online",
            "previous_duration_seconds": (
                previous["uptime_seconds"]
            ),
            "timestamp": now_wall
        }

        reboot_notification = (
            alerts.build_availability_notification(
                reboot_event,
                next_availability,
                settings
            )
        )

        if reboot_notification is not None:

            notifications.append(
                reboot_notification
            )



    # Any alert requires an associated
    # telemetry sample in InfluxDB.

    if notifications and not telemetry_queued:

        queued_writes.append(
            build_telemetry(
                payload,
                settings,
                timestamp
            )
        )

        telemetry_queued = True
        last_write = now_monotonic

    # --------------------------------
    # Convert timestamps for storage
    # --------------------------------

    last_write_wall = (
        now_wall -
        (now_monotonic - last_write)
        if last_write is not None
        else None
    )

    # --------------------------------
    # Atomic SQLite transaction
    # --------------------------------

    try:

        notifications_queued = storage.commit_telemetry(
            device_id=device_id,
            payload=payload.model_dump(),
            last_seen=now_wall,
            last_write=last_write_wall,
            queued_writes=queued_writes,
            notifications=notifications,
            availability_state=next_availability,
            retired_boot=previous["boot_id"] if reboot else None
        )

    except storage.QueueFull:
        metrics["queue_capacity_rejections"] += 1
        raise HTTPException(status_code=503, detail="Delivery queue full", headers={"Retry-After":"5"})
    except Exception:

        metrics["sqlite_commit_failures"] += 1

        logger.exception(
            "SQLITE COMMIT FAILED: %s",
            device_id
        )

        raise HTTPException(
            status_code=503,
            detail="Telemetry storage unavailable"
        )

    availability_states[device_id] = (
        next_availability
    )

    availability_last_seen[device_id] = (
        now_monotonic
    )

    record_availability_events(
        availability_events
    )

    # --------------------------------
    # Update in-memory state
    # Only after successful commit
    # --------------------------------

    devices[device_id] = {
        **payload.model_dump(),
        "last_seen": now.isoformat(),
        "_last_seen_monotonic": now_monotonic,
        "_last_write_monotonic": last_write
    }

    metrics["messages_accepted"] += 1

    metrics["alerts_triggered"] += len(notifications)

    metrics["alerts_queued"] += notifications_queued

    metrics["alerts_suppressed"] += (
        len(notifications) - notifications_queued
    )

    if notifications_queued:

        logger.info(
            "ALERTS QUEUED: %s count=%d",
            device_id,
            notifications_queued
        )


    if new_device:

        logger.info(
            "NEW DEVICE: %s type=%s firmware=%s",
            device_id,
            payload.device_type,
            payload.firmware_version
        )

    if reboot:

        metrics["device_reboots"] += 1

        logger.info(
            "DEVICE REBOOT: %s",
            device_id
        )

    if presence_changed:

        metrics["presence_transitions"] += 1

        logger.info(
            "PRESENCE CHANGE: %s",
            event["message"]
        )

    return {
        "status": "accepted",
        "device_id": device_id,
        "device_state": next_availability["device_state"],
        "sensor_state": next_availability["sensor_state"],
        "availability_events": [
            event["event_type"]
            for event in availability_events
        ],
        "sequence": payload.sequence,
        "persisted": True,
        "telemetry_queued": telemetry_queued,
        "event_queued": event_queued,
        "notifications_queued": notifications_queued,
        "presence_changed": presence_changed
    }


# ====================================
# Device status helper
# ====================================

def device_status(device):

    result = device.copy()

    last_seen = result.pop(
        "_last_seen_monotonic"
    )

    last_write = result.pop(
        "_last_write_monotonic",
        None
    )

    result["seconds_since_last_seen"] = round(
        time.monotonic() - last_seen,
        1
    )

    result["seconds_since_last_write"] = (
        round(time.monotonic() - last_write, 1)
        if last_write is not None
        else None
    )

    return result

def authenticate_device(device_id, api_key):

    settings = device_config.get(device_id)

    if not settings:
        raise HTTPException(
            status_code=401,
            detail="Unauthorized device"
        )

    env_name = settings.get("api_key_env")

    expected_key = os.environ.get(env_name, "") if env_name else ""

    if not expected_key:
        logger.error(
            "API key not configured for %s",
            device_id
        )

        raise HTTPException(
            status_code=503,
            detail="Device authentication unavailable"
        )

    if not api_key or not hmac.compare_digest(
        api_key.encode("utf-8"),
        expected_key.encode("utf-8")
    ):

        logger.warning(
            "AUTHENTICATION FAILED: %s",
            device_id
        )

        raise HTTPException(
            status_code=401,
            detail="Invalid API key"
        )


def availability_summary():

    summary = {

        "device_states": {
            "unknown": 0,
            "online": 0,
            "offline": 0
        },

        "sensor_states": {
            "unknown": 0,
            "healthy": 0,
            "degraded": 0
        }
    }

    for state in availability_states.values():

        summary["device_states"][
            state["device_state"]
        ] += 1

        summary["sensor_states"][
            state["sensor_state"]
        ] += 1

    return summary


def availability_status(device_id):

    state = availability_states[
        device_id
    ].copy()

    settings = device_config[device_id]

    now = time.time()

    for field in (
        "device_state_since",
        "sensor_state_since",
        "last_seen"
    ):

        value = state[field]

        if value is not None:

            state[field] = datetime.fromtimestamp(
                value,
                timezone.utc
            ).isoformat()

    original = availability_states[device_id]

    state["device_state_duration_seconds"] = round(
        max(
            0,
            now - original["device_state_since"]
        ),
        1
    )

    state["sensor_state_duration_seconds"] = round(
        max(
            0,
            now - original["sensor_state_since"]
        ),
        1
    )

    last_seen_mono = availability_last_seen.get(
        device_id
    )

    state["seconds_since_last_seen"] = (
        round(
            max(
                0,
                time.monotonic() - last_seen_mono
            ),
            1
        )
        if last_seen_mono is not None
        else None
    )

    state["offline_timeout_seconds"] = (
        settings.get(
            "offline_timeout_seconds",
            defaults.get(
                "offline_timeout_seconds",
                30
            )
        )
    )

    state["effective_presence"] = None

    if (
        state["device_state"] == "online"
        and state["sensor_state"] == "healthy"
        and settings["type"] == "presence"
    ):

        device = devices.get(device_id)

        if device is not None:

            state["effective_presence"] = (
                get_presence(device["data"])
            )

    return state


@app.get("/availability")
async def list_availability():

    return {
        device_id: availability_status(device_id)

        for device_id in availability_states
    }


@app.get("/availability/{device_id}")
async def get_availability(device_id: str):

    if device_id not in availability_states:

        raise HTTPException(
            status_code=404,
            detail="Unknown device"
        )

    return availability_status(device_id)


# ====================================
# HTTP endpoints
# ====================================


@app.post("/ingest")
async def ingest(
    payload: Telemetry,
    x_api_key: str | None = Header(default=None)
):

    authenticate_device(
        payload.device_id,
        x_api_key
    )

    return await process_telemetry(payload)

@app.get("/health")
async def health():

    influx_status = "disabled"

    if influx_config.get("enabled", True):

        try:

            response = await influx_client.get("/ping")

            influx_status = (
                "ok"
                if response.status_code == 204
                else "error"
            )

        except Exception:
            influx_status = "unreachable"

    return {
        "status": (
            "ok"
            if influx_status in ("ok", "disabled") and monitor.status()["status"] != "degraded"
            else "degraded"
        ),
        "version": VERSION,
        "uptime_seconds": int(
            time.monotonic() - START_TIME
        ),
        "registered_devices": len(device_config),
        "known_devices": len(devices),
        "influxdb": influx_status,
        "collector_monitoring": monitor.status()["status"],
        "collector_issues": monitor.status()["issues"],
        "availability_monitoring": (
            availability_config.get("enabled", True)
        ),
        "availability": availability_summary()
    }


@app.get("/devices")
async def list_devices():

    return {
        device_id: device_status(device)
        for device_id, device in devices.items()
    }


@app.get("/devices/{device_id}")
async def get_device(device_id: str):

    if device_id not in devices:

        raise HTTPException(
            status_code=404,
            detail="Unknown device"
        )

    return device_status(devices[device_id])


@app.get("/metrics")
async def get_metrics():

    return metrics.copy()

@app.get("/storage")
async def storage_status():

    return storage.stats()



@app.get("/metrics/lifetime")
async def get_lifetime_metrics():
    return persistent_metrics.lifetime(metrics)


async def metrics_worker():
    next_publish = time.monotonic() + 30
    while True:
        await asyncio.sleep(10)
        monitor.tick("metrics")
        try:
            persistent_metrics.checkpoint(metrics)
            monitor.checkpoint_ok = True
        except Exception:
            monitor.checkpoint_ok = False
            metrics["metrics_checkpoint_failures"] += 1
            logger.exception("Metrics checkpoint failed")
        if time.monotonic() < next_publish:
            continue
        next_publish = time.monotonic() + 30
        if not influx_config.get("enabled", True):
            continue
        try:
            timestamp = time.time_ns()
            points = [line_protocol(
                "collector_metrics", {"scope": scope},
                {**counters, "collector_version": VERSION,
                 "process_uptime_seconds": int(time.monotonic() - START_TIME)},
                timestamp
            ) for scope, counters in (("process", metrics.copy()),
                ("lifetime", persistent_metrics.lifetime(metrics)))]
            response = await influx_client.post(
                "/write", params={"db": influx_config["database"],
                "rp": influx_config["retention_policy"], "precision": "ns"},
                content="\n".join(points).encode("utf-8"),
                headers={"Content-Type": "text/plain"})
            if response.status_code != 204:
                raise RuntimeError(f"HTTP {response.status_code}")
            metrics["metrics_publish_successes"] += 1
        except Exception:
            metrics["metrics_publish_failures"] += 1
            logger.exception("Metrics publication failed")


@app.get("/monitoring")
async def get_monitoring():
    return monitor.status()


async def monitor_worker():
    # Independent best-effort alert path: do not depend on Influx or the queue.
    webhook = os.getenv("IOT_COLLECTOR_WEBHOOK") or os.getenv("DISCORD_IOT_WEBHOOK")
    announced = False
    bad_since = None
    good_since = None
    last_attempt = -float("inf")
    next_publish = 0.0
    async with httpx.AsyncClient(timeout=5) as client:
        while True:
            monitor.tick("monitor")
            try:
                monitor.collect(storage)
            except Exception:
                monitor.error("monitor")
                metrics["monitor_sample_failures"] += 1
                logger.exception("Operational sample failed")
            if influx_config.get("enabled", True):
                try:
                    monitor.influx_ok = (await influx_client.get("/ping")).status_code == 204
                except Exception:
                    monitor.influx_ok = False
            now = time.monotonic()
            status = monitor.status()
            bad = status["status"] == "degraded"
            if bad:
                bad_since = now if bad_since is None else bad_since
                good_since = None
            else:
                good_since = now if good_since is None else good_since
                bad_since = None
            notify = (bad and not announced and now-bad_since >= 60) or (not bad and announced and now-good_since >= 30)
            if notify and now-last_attempt >= 60:
                last_attempt = now
                if webhook:
                    try:
                        response = await client.post(webhook, params={"wait":"true"}, json={"content": "IoT collector degraded: " + ", ".join(status["issues"]) if bad else "IoT collector operational health recovered", "allowed_mentions":{"parse":[]}})
                        if not 200 <= response.status_code < 300:
                            raise RuntimeError("Webhook rejected")
                        announced = bad
                        metrics["monitor_alert_successes"] += 1
                    except Exception:
                        metrics["monitor_alert_failures"] += 1
                        logger.warning("Collector operational alert delivery failed")
                else:
                    logger.warning("Collector operational state: %s", status["issues"] or "recovered")
                    announced = bad
            if now >= next_publish and influx_config.get("enabled", True):
                next_publish = now+30
                try:
                    fields = monitor.fields()
                    if fields:
                        point = line_protocol("collector_health", {"collector":"iot"}, fields, time.time_ns())
                        response = await influx_client.post("/write", params={"db":influx_config["database"], "rp":influx_config["retention_policy"], "precision":"ns"}, content=point.encode(), headers={"Content-Type":"text/plain"})
                        if response.status_code != 204:
                            raise RuntimeError("Operational metrics write rejected")
                        metrics["monitor_publish_successes"] += 1
                except Exception:
                    metrics["monitor_publish_failures"] += 1
                    logger.warning("Collector operational metrics publication failed")
            await asyncio.sleep(10)
