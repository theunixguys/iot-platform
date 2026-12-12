
import json
import math
import re

from urllib.parse import urlparse


class ConfigurationError(ValueError):
    pass


SUPPORTED_CONDITIONS = {
    "rising_edge",
    "falling_edge",
    "greater_than",
    "less_than",
    "equals"
}


SUPPORTED_SEVERITIES = {
    "info",
    "warning",
    "critical",
    "recovery"
}


def reject_duplicate_keys(pairs):

    result = {}

    for key, value in pairs:

        if key in result:

            raise ConfigurationError(
                f"Duplicate JSON key: {key}"
            )

        result[key] = value

    return result


def reject_constant(value):

    raise ConfigurationError(
        f"Invalid JSON constant: {value}"
    )


def require(condition, message):

    if not condition:
        raise ConfigurationError(message)


def is_number(value):

    return (
        type(value) in (int, float)
        and math.isfinite(value)
    )


def is_nonempty_string(value):

    return (
        isinstance(value, str)
        and bool(value.strip())
    )


def valid_url(value):

    if not is_nonempty_string(value):
        return False

    try:

        parsed = urlparse(value)

        return (
            parsed.scheme in ("http", "https")
            and bool(parsed.hostname)
        )

    except ValueError:
        return False


def valid_env_name(value):

    return (
        isinstance(value, str)
        and re.fullmatch(
            r"[A-Za-z_][A-Za-z0-9_]*",
            value
        ) is not None
    )


def validate_number(value, minimum, maximum, path):

    require(
        is_number(value)
        and minimum <= value <= maximum,
        f"{path} must be between "
        f"{minimum} and {maximum}"
    )


def validate_alert(rule, path):

    require(
        isinstance(rule, dict),
        f"{path} must be an object"
    )

    require(
        is_nonempty_string(rule.get("id")),
        f"{path}.id is required"
    )

    require(
        type(rule.get("enabled", True)) is bool,
        f"{path}.enabled must be boolean"
    )

    require(
        is_nonempty_string(rule.get("field")),
        f"{path}.field is required"
    )

    condition = rule.get("condition")

    require(
        isinstance(condition, str)
        and condition in SUPPORTED_CONDITIONS,
        f"{path}.condition is unsupported: "
        f"{condition}"
    )

    severity = rule.get("severity", "info")

    require(
        isinstance(severity, str)
        and severity in SUPPORTED_SEVERITIES,
        f"{path}.severity is invalid"
    )

    validate_number(
        rule.get("cooldown_seconds", 0),
        0,
        86400,
        f"{path}.cooldown_seconds"
    )

    require(
        valid_env_name(rule.get("webhook_env")),
        f"{path}.webhook_env is invalid"
    )

    if condition in (
        "greater_than",
        "less_than"
    ):

        require(
            is_number(rule.get("threshold")),
            f"{path}.threshold must be numeric"
        )

    elif condition == "equals":

        require(
            "threshold" in rule
            and rule["threshold"] is not None
            and type(rule["threshold"]) in (
                bool, int, float, str
            ),
            f"{path}.threshold is required "
            "and must be a scalar"
        )


def validate_config(config):

    require(
        isinstance(config, dict),
        "Configuration must be a JSON object"
    )

    for section in (
        "listener",
        "influxdb",
        "defaults",
        "devices"
    ):

        require(
            isinstance(config.get(section), dict),
            f"Missing or invalid section: {section}"
        )

    # Listener configuration

    listener = config["listener"]

    require(
        is_nonempty_string(listener.get("address")),
        "listener.address is required"
    )

    port = listener.get("port")

    require(
        type(port) is int
        and 1 <= port <= 65535,
        "listener.port must be a valid TCP port"
    )

    # InfluxDB configuration

    influx = config["influxdb"]

    require(
        type(influx.get("enabled", True)) is bool,
        "influxdb.enabled must be boolean"
    )

    require(
        valid_url(influx.get("url")),
        "influxdb.url is invalid"
    )

    for key in (
        "database",
        "retention_policy",
        "event_retention_policy"
    ):

        require(
            is_nonempty_string(influx.get(key)),
            f"influxdb.{key} is required"
        )

    validate_number(
        influx.get("timeout_seconds", 3),
        0.1,
        60,
        "influxdb.timeout_seconds"
    )

    # Default device settings

    defaults = config["defaults"]

    validate_number(
        defaults.get("write_interval_seconds", 5),
        0.1,
        86400,
        "defaults.write_interval_seconds"
    )

    validate_number(
        defaults.get("offline_timeout_seconds", 30),
        5,
        86400,
        "defaults.offline_timeout_seconds"
    )

    # Availability monitoring settings

    availability = config.get("availability", {})

    require(
        isinstance(availability, dict),
        "availability must be an object"
    )

    require(
        type(availability.get("enabled", True)) is bool,
        "availability.enabled must be boolean"
    )

    validate_number(
        availability.get("check_interval_seconds", 5),
        1,
        300,
        "availability.check_interval_seconds"
    )

    validate_number(
        availability.get("startup_grace_seconds", 60),
        0,
        3600,
        "availability.startup_grace_seconds"
    )

    limits = config.get("queue_limits", {})
    require(isinstance(limits, dict), "queue_limits must be an object")
    for key, default in (("max_items",100000),("reserved_items",10000),("min_free_bytes",536870912)):
        require(type(limits.get(key,default)) is int and limits.get(key,default)>=0, f"Invalid queue_limits.{key}")
    require(limits.get("max_items",100000)>limits.get("reserved_items",10000), "Queue reserve must be smaller than capacity")

    # Individual devices

    for device_id, device in config["devices"].items():

        path = f"devices.{device_id}"

        require(
            re.fullmatch(
                r"[a-zA-Z0-9_-]{1,64}",
                device_id
            ) is not None,
            f"Invalid device ID: {device_id}"
        )

        require(
            isinstance(device, dict),
            f"{path} must be an object"
        )

        require(
            type(device.get("enabled", True)) is bool,
            f"{path}.enabled must be boolean"
        )

        for key in ("type", "measurement"):

            require(
                is_nonempty_string(device.get(key)),
                f"{path}.{key} is required"
            )

        require(
            valid_env_name(device.get("api_key_env")),
            f"{path}.api_key_env is invalid"
        )

        validate_number(
            device.get(
                "write_interval_seconds",
                defaults.get("write_interval_seconds", 5)
            ),
            0.1,
            86400,
            f"{path}.write_interval_seconds"
        )

        validate_number(
            device.get(
                "offline_timeout_seconds",
                defaults.get("offline_timeout_seconds", 30)
            ),
            5,
            86400,
            f"{path}.offline_timeout_seconds"
        )

        grafana_url = device.get("grafana_url", "")

        require(
            grafana_url == ""
            or valid_url(grafana_url),
            f"{path}.grafana_url is invalid"
        )

        # Device availability notifications

        availability_alerts = device.get(
            "availability_alerts",
            {}
        )

        require(
            isinstance(availability_alerts, dict),
            f"{path}.availability_alerts must be an object"
        )

        for key in (
            "offline",
            "recovery",
            "sensor_degraded",
            "sensor_recovered",
            "reboot"
        ):

            require(
                type(
                    availability_alerts.get(key, False)
                ) is bool,
                f"{path}.availability_alerts."
                f"{key} must be boolean"
            )

        if any(
            availability_alerts.get(key, False)
            for key in (
                "offline",
                "recovery",
                "sensor_degraded",
                "sensor_recovered",
                "reboot"
            )
        ):

            require(
                valid_env_name(
                    availability_alerts.get("webhook_env")
                ),
                f"{path}.availability_alerts."
                "webhook_env is required"
            )

        require(type(device.get("alert_on_initial_state",False)) is bool, f"{path}.alert_on_initial_state must be boolean")

        # Generic alert rules

        rules = device.get("alerts", [])

        require(
            isinstance(rules, list),
            f"{path}.alerts must be an array"
        )

        rule_ids = set()

        for index, rule in enumerate(rules):

            rule_path = f"{path}.alerts[{index}]"

            validate_alert(rule, rule_path)

            rule_id = rule["id"]

            require(
                rule_id not in rule_ids,
                f"{path}: duplicate alert ID {rule_id}"
            )

            rule_ids.add(rule_id)

    return config


def load_config(path):

    try:

        with open(path) as f:

            config = json.load(
                f,
                object_pairs_hook=reject_duplicate_keys,
                parse_constant=reject_constant
            )

    except (OSError, ValueError) as exc:

        raise ConfigurationError(
            f"Cannot load {path}: {exc}"
        ) from exc

    return validate_config(config)


if __name__ == "__main__":

    import sys

    from pathlib import Path

    path = (
        Path(sys.argv[1])
        if len(sys.argv) > 1
        else Path(__file__).resolve().parent / "config.json"
    )

    try:

        config = load_config(path)

        print("Configuration validation passed.")
        print(
            f"Registered devices: "
            f"{len(config['devices'])}"
        )

        for device_id in config["devices"]:
            print(f"  {device_id}")

    except ConfigurationError as exc:

        print(
            f"CONFIGURATION ERROR: {exc}",
            file=sys.stderr
        )

        sys.exit(1)

