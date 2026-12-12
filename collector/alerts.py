
import os
import logging
import math

from datetime import datetime, timezone

import httpx


logger = logging.getLogger("iot-alerts")


SEVERITY_COLORS = {
    "info": 0x3498DB,
    "warning": 0xF59E0B,
    "critical": 0xE74C3C,
    "recovery": 0x2ECC71
}


def get_field(data, field):

    if not data:
        return None

    # Do not evaluate invalid presence readings.

    if field == "zone_presence":

        if data.get("zone_valid") is not True:
            return None

    return data.get(field)


def is_number(value):

    return (
        type(value) in (int, float)
        and math.isfinite(value)
    )


def condition_matches(rule, old_value, new_value):

    condition = rule["condition"]
    threshold = rule.get("threshold")

    if new_value is None:
        return False

    if condition == "rising_edge":

        return (
            old_value is False
            and new_value is True
        )

    if condition == "falling_edge":

        return (
            old_value is True
            and new_value is False
        )

    if condition == "greater_than":

        if not (
            is_number(new_value)
            and is_number(threshold)
        ):
            return False

        return (
            new_value > threshold
            and (
                old_value is None
                or (
                    is_number(old_value)
                    and old_value <= threshold
                )
            )
        )

    if condition == "less_than":

        if not (
            is_number(new_value)
            and is_number(threshold)
        ):
            return False

        return (
            new_value < threshold
            and (
                old_value is None
                or (
                    is_number(old_value)
                    and old_value >= threshold
                )
            )
        )

    if condition == "equals":

        return (
            new_value == threshold
            and old_value != threshold
        )

    logger.warning(
        "Unsupported alert condition: %s",
        condition
    )

    return False


def build_notification(payload, settings, rule):

    severity = rule.get(
        "severity",
        "info"
    ).lower()

    fields = [
        {
            "name": "Device",
            "value": payload["device_id"],
            "inline": True
        },
        {
            "name": "Severity",
            "value": severity.upper(),
            "inline": True
        }
    ]

    data = payload["data"]

    display_fields = {
        "moving_distance_cm":
            ("Moving distance", " cm"),

        "moving_energy":
            ("Moving energy", " / 100"),

        "stationary_distance_cm":
            ("Stationary distance", " cm"),

        "stationary_energy":
            ("Stationary energy", " / 100"),

        "presence_event_count":
            ("Presence event", ""),

        "temperature_c":
            ("Temperature", " °C"),

        "humidity_pct":
            ("Humidity", "%"),

        "leak_detected":
            ("Leak detected", "")
    }

    for key, (label, suffix) in display_fields.items():

        value = data.get(key)

        if value is not None:

            fields.append({
                "name": label,
                "value": f"{value}{suffix}",
                "inline": True
            })

    rssi = payload.get("wifi_rssi")

    if rssi is not None:

        fields.append({
            "name": "Wi-Fi signal",
            "value": f"{rssi} dBm",
            "inline": True
        })

    grafana_url = settings.get("grafana_url")

    if grafana_url:

        fields.append({
            "name": "Dashboard",
            "value": (
                f"[View Grafana Dashboard]"
                f"({grafana_url})"
            ),
            "inline": False
        })

    return {
        "username": "IoT Monitor",
        "allowed_mentions": {
            "parse": []
        },
        "embeds": [
            {
                "title": rule.get(
                    "title",
                    "IoT Alert"
                ),
                "description": rule.get(
                    "message",
                    "An alert condition was triggered."
                ),
                "color": SEVERITY_COLORS.get(
                    severity,
                    SEVERITY_COLORS["info"]
                ),
                "fields": fields,
                "timestamp": datetime.now(
                    timezone.utc
                ).isoformat(),
                "footer": {
                    "text":
                        "IoT Collector v1.0.0 | Vault"
                }
            }
        ]
    }


def evaluate_rules(payload, previous, settings):

    notifications = []

    old_data = (
        previous.get("data", {})
        if previous else {}
    )

    new_data = payload["data"]

    for rule in settings.get("alerts", []):

        if not rule.get("enabled", True):
            continue

        field = rule["field"]

        old_value = get_field(
            old_data,
            field
        )

        new_value = get_field(
            new_data,
            field
        )

        if previous is None and settings.get("alert_on_initial_state", False):
            if rule["condition"] == "rising_edge": old_value = False
            if rule["condition"] == "falling_edge": old_value = True

        if not condition_matches(
            rule,
            old_value,
            new_value
        ):
            continue

        notifications.append({
            "rule_id": rule["id"],
            "device_id": payload["device_id"],
            "webhook_env": rule["webhook_env"],
            "cooldown_seconds": rule.get(
                "cooldown_seconds",
                0
            ),
            "body": build_notification(
                payload,
                settings,
                rule
            )
        })

    return notifications


async def deliver_notification(client, notification):

    env_name = notification["webhook_env"]

    webhook_url = os.environ.get(env_name)

    if not webhook_url:

        return (
            False,
            f"Webhook not configured: {env_name}"
        )

    try:

        response = await client.post(
            webhook_url,
            params={"wait": "true"},
            json=notification["body"],
            timeout=10
        )

        if 200 <= response.status_code < 300:

            return True, None

        return (
            False,
            f"Discord HTTP {response.status_code}"
        )

    except httpx.HTTPError as exc:

        # Avoid logging the secret webhook URL.

        return (
            False,
            f"Discord transport error: "
            f"{type(exc).__name__}"
        )


def build_availability_notification(
    event,
    state,
    settings
):

    event_type = event["event_type"]

    availability_alerts = settings.get(
        "availability_alerts",
        {}
    )

    if not availability_alerts.get(
        event_type,
        False
    ):
        return None

    definitions = {

        "offline": (
            "IoT Device Offline",
            "The collector has stopped receiving "
            "telemetry from this device.",
            "critical"
        ),

        "recovery": (
            "IoT Device Recovered",
            "The device has resumed communication.",
            "recovery"
        ),

        "sensor_degraded": (
            "IoT Sensor Degraded",
            "The device is communicating, but "
            "its sensor data is invalid.",
            "warning"
        ),

        "sensor_recovered": (
            "IoT Sensor Recovered",
            "The device is reporting valid "
            "sensor data again.",
            "recovery"
        ),

        "reboot": (
            "IoT Device Rebooted",
            "A new device boot identifier "
            "has been detected.",
            "info"
        )
    }

    if event_type not in definitions:
        return None

    title, description, severity = (
        definitions[event_type]
    )

    fields = [

        {
            "name": "Device",
            "value": event["device_id"],
            "inline": True
        },

        {
            "name": "Device status",
            "value": state["device_state"].upper(),
            "inline": True
        },

        {
            "name": "Sensor status",
            "value": state["sensor_state"].upper(),
            "inline": True
        },

        {
            "name": "Previous state duration",
            "value": (
                f"{event['previous_duration_seconds']:.1f}"
                " seconds"
            ),
            "inline": True
        },

        {
            "name": "Offline events",
            "value": str(state["offline_count"]),
            "inline": True
        },

        {
            "name": "Sensor degradation events",
            "value": str(state["degraded_count"]),
            "inline": True
        }
    ]

    if state["last_seen"] is not None:

        last_seen = datetime.fromtimestamp(
            state["last_seen"],
            timezone.utc
        )

        fields.append({
            "name": "Last heartbeat",
            "value": last_seen.isoformat(),
            "inline": False
        })

    grafana_url = settings.get("grafana_url")

    if grafana_url:

        fields.append({
            "name": "Dashboard",
            "value": (
                f"[View Grafana Dashboard]"
                f"({grafana_url})"
            ),
            "inline": False
        })

    return {

        "rule_id": f"availability:{event_type}",

        "device_id": event["device_id"],

        "webhook_env":
            availability_alerts["webhook_env"],

        "cooldown_seconds": 0,

        "body": {

            "username": "IoT Monitor",

            "allowed_mentions": {
                "parse": []
            },

            "embeds": [{

                "title": title,

                "description": description,

                "color": SEVERITY_COLORS[severity],

                "fields": fields,

                "timestamp": datetime.fromtimestamp(
                    event["timestamp"],
                    timezone.utc
                ).isoformat(),

                "footer": {
                    "text":
                        "IoT Collector v1.0.0 | Vault"
                }
            }]
        }
    }




async def deliver_notification_detailed(client, notification):
    url = os.environ.get(notification["webhook_env"])
    if not url:
        return False, "Webhook not configured", 0, True
    try:
        response = await client.post(url, params={"wait":"true"}, json=notification["body"], timeout=10)
        code = response.status_code
        if 200 <= code < 300:
            return True, None, 0, False
        delay = 0
        if code == 429:
            try:
                delay = float(response.headers.get("Retry-After", response.json().get("retry_after", 5)))
                if not math.isfinite(delay) or delay < 0: delay = 5
            except (ValueError, TypeError, AttributeError):
                delay = 5
            delay = max(1, delay)
        return False, f"Discord HTTP {code}", delay, 400 <= code < 500 and code not in (408, 429)
    except httpx.HTTPError as exc:
        return False, f"Discord transport error: {type(exc).__name__}", 0, False
