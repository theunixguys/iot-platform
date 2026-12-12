# Configuration

Copy `collector/config.example.json` to `config.json` alongside collector.py. Each device has a unique ID, type, measurement and environment variable for its API key. Set write interval, offline timeout, alert conditions and cooldown per device. Keep secrets in `.env`, not JSON. The listener address and port must also match the Uvicorn command. Queue limits and initial alert behavior are described in RELEASE_NOTES.md. Restart the collector after changes. Use separate IDs for tests.
