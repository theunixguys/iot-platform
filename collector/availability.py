
import time


def new_state(device_id, now=None):

    if now is None:
        now = time.time()

    return {
        "device_id": device_id,
        "device_state": "unknown",
        "sensor_state": "unknown",
        "device_state_since": now,
        "sensor_state_since": now,
        "last_seen": None,
        "offline_count": 0,
        "degraded_count": 0
    }


def sensor_status(payload):

    device_type = payload["device_type"]
    data = payload["data"]

    # Future devices can explicitly report
    # their sensor health.

    if "sensor_healthy" in data:

        value = data["sensor_healthy"]

        if value is True:
            return "healthy"

        if value is False:
            return "degraded"

        return "unknown"

    # Presence radar compatibility.

    if device_type == "presence":

        if data.get("zone_valid") is True:
            return "healthy"

        if data.get("zone_valid") is False:
            return "degraded"

    return "unknown"


def transition(
    state,
    component,
    new_value,
    now,
    events
):

    state_key = f"{component}_state"
    since_key = f"{component}_state_since"

    old_value = state[state_key]

    if old_value == new_value:
        return

    duration = max(
        0,
        now - state[since_key]
    )

    state[state_key] = new_value
    state[since_key] = now

    event_type = None

    if component == "device":

        if new_value == "offline":

            event_type = "offline"
            state["offline_count"] += 1

        elif new_value == "online":

            if old_value == "offline":
                event_type = "recovery"

            elif old_value == "unknown":
                event_type = "device_online"

    elif component == "sensor":

        if new_value == "degraded":

            event_type = "sensor_degraded"
            state["degraded_count"] += 1

        elif new_value == "healthy":

            if old_value == "degraded":
                event_type = "sensor_recovered"

            elif old_value == "unknown":
                event_type = "sensor_healthy"

        elif new_value == "unknown":

            event_type = "sensor_unknown"

    if event_type:

        events.append({
            "device_id": state["device_id"],
            "event_type": event_type,
            "component": component,
            "old_state": old_value,
            "new_state": new_value,
            "previous_duration_seconds": round(
                duration,
                1
            ),
            "timestamp": now
        })


def process_heartbeat(
    state,
    payload,
    now=None
):

    if now is None:
        now = time.time()

    # Never modify the caller's state directly.

    state = state.copy()
    events = []

    transition(
        state,
        "device",
        "online",
        now,
        events
    )

    transition(
        state,
        "sensor",
        sensor_status(payload),
        now,
        events
    )

    state["last_seen"] = now

    return state, events


def check_timeout(
    state,
    timeout_seconds,
    now=None
):

    if now is None:
        now = time.time()

    state = state.copy()
    events = []

    # Never-seen devices remain unknown.

    if state["last_seen"] is None:
        return state, events

    # Already offline: do not generate
    # duplicate offline events.

    if state["device_state"] != "online":
        return state, events

    elapsed = max(
        0,
        now - state["last_seen"]
    )

    if elapsed < timeout_seconds:
        return state, events

    transition(
        state,
        "device",
        "offline",
        now,
        events
    )

    # Sensor availability cannot be determined
    # while the device is unreachable.

    transition(
        state,
        "sensor",
        "unknown",
        now,
        events
    )

    return state, events

