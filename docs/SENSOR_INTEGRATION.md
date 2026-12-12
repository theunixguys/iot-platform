# Sensor integration contract | Collector 1.0.0

Protocol schema version 1. Any platform capable of HTTP POST over a reachable network can participate. Wi-Fi is optional; Ethernet works too. No inbound sensor port is required.

## Provisioning
Administrator adds a unique device to `config.json` under `devices`, sets its API key environment variable in the service environment, validates configuration and restarts collector. Example device entry (merge into existing devices):

```json
{"freezer-01":{"enabled":true,"type":"temperature","measurement":"temperature","api_key_env":"IOT_KEY_FREEZER_01","write_interval_seconds":5,"offline_timeout_seconds":30,"alerts":[]}}
```
Generate a unique secret with `openssl rand -hex 32`. Keep secrets outside source control. The private LAN HTTP deployment transmits keys in plaintext; do not expose it publicly.

## Request
POST `http://192.0.2.10:8090/ingest` (example deployment address). Headers `Content-Type: application/json`, `X-API-Key: <device secret>`.

```json
{"schema_version":1,"device_id":"freezer-01","device_type":"temperature","firmware_version":"1.0.0","boot_id":"unique-per-boot-uuid","sequence":1,"uptime_seconds":10,"wifi_rssi":-60,"data":{"sensor_healthy":true,"temperature_c":-18.5}}
```
All envelope fields except wifi_rssi are required. Device ID 1–64 ASCII letters/digits/underscore/hyphen; device type 1–32 characters and must match configuration. Firmware and boot IDs are strings. Use a fresh random UUID each boot; nonnegative integer sequence increases for each new sample, uptime is nonnegative seconds. RSSI optional integer dBm or null. Data is a flat object; use booleans, signed 64-bit integers, finite floats or single-line strings. Null and nested values are omitted from Influx. Keep field types stable across devices sharing a measurement. Collector timestamps at receipt, not acquisition.

Presence devices must send boolean zone_valid and boolean zone_presence when valid; when invalid send null zone_presence. Explicit sensor_healthy true/false indicates healthy/degraded; absent generic health is unknown. Presence falls back to zone_valid when sensor_healthy absent. Never report absence as a substitute for failed sensing.

## Lifecycle and delivery
Send heartbeat even when readings unchanged; recommended 1–5 seconds for 30-second offline timeout. Send important transitions promptly, in order. Sampling and HTTP transport should be independent. Keep a bounded local queue, prioritize transitions, retry identical boot ID/sequence/body after timeout or 503 with exponential backoff and jitter; honor Retry-After. Do not send newer sequence ahead of a pending important transition. Do not replay prior-boot messages after a new boot has been accepted. Retired boot IDs observed since upgrade are rejected; previously unseen old IDs cannot be distinguished from new boots.

HTTP 200 JSON status accepted means SQLite committed device state and any required queue items; it does not guarantee Influx or Discord delivery. duplicate means current sequence already accepted; out_of_order and stale_boot mean discard, not accepted. Inspect JSON status, not only HTTP status. 401 key/registration error, 403 disabled, 400 type mismatch, 422 invalid schema/state: fix configuration or payload. 503 temporary storage/authentication/capacity problem: retry. Collector can reject routine samples before full capacity to reserve event space; sensor must decide how to buffer or discard. No exactly-once Discord guarantee. Offline duration is based on accepted new messages, not duplicate retries. Collector throttles routine Influx writes independently of heartbeat frequency; transitions and alerts force writes. Generic threshold rules operate on crossings; boolean edges require previous opposite state unless alert_on_initial_state enabled. No remote configuration protocol yet.

## Minimal clients
```bash
curl -sS -H "X-API-Key: $IOT_KEY_FREEZER_01" -H 'Content-Type: application/json' --data @sample.json http://192.0.2.10:8090/ingest
```
Save the example request as sample.json, replacing boot ID with a real UUID.

```python
import json, os, uuid, urllib.request
boot = str(uuid.uuid4())
payload = dict(schema_version=1, device_id='freezer-01', device_type='temperature', firmware_version='1.0.0', boot_id=boot, sequence=1, uptime_seconds=0, data={'sensor_healthy': True, 'temperature_c': -18.5})
req = urllib.request.Request('http://192.0.2.10:8090/ingest', data=json.dumps(payload).encode(), headers={'Content-Type':'application/json','X-API-Key':os.environ['IOT_KEY_FREEZER_01']})
with urllib.request.urlopen(req, timeout=10) as response:
    print(json.load(response))
```
Arduino ESP32 transport fragment (after Wi-Fi association; body is serialized envelope):
```cpp
WiFiClient client;
HTTPClient http;
http.begin(client, collectorUrl);
http.addHeader("Content-Type", "application/json");
http.addHeader("X-API-Key", apiKey);
int status = http.POST(body);
String response = http.getString();
http.end();
// Parse response status and apply retry rules above.
```
These are single-request examples, not complete reliable firmware.

## Acceptance
Use a separate test device ID. Verify accepted response, duplicate response on identical retry, latest state via GET /devices/freezer-01, availability via GET /availability/freezer-01, Influx measurement and device_health, configured alert crossing, offline/recovery, and retries during temporary collector failure. Never simulate using a live sensor identity.
