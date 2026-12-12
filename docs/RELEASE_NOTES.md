# Collector 1.0.0 release candidate

Eight original modules plus offline dead-letter utility, tests and integration specification. Existing config.json, .env, database, systemd unit and dependencies stay in place. No API security or firmware changes.

## Upgrade
Stage files in a separate directory. Stop iot-collector, back up all current Python files and config/.env securely, and use `sqlite3 /home/iot/data/collector.db '.backup /home/iot/collector-pre-v1.db'` as iot. Copy the eight modules and deadletters.py into /home/iot, preserving ownership. Run `/home/iot/venv/bin/python /home/iot/configuration.py /home/iot/config.json`, start service and inspect journal, /health, /storage, /metrics. Do not replace production config with a sample. Run tests only in staging: `python -m unittest -v test_release`.

Optional config root `queue_limits`: {"max_items":100000,"reserved_items":10000,"min_free_bytes":536870912}. Optional per-device `alert_on_initial_state`: false (default); true enables initial/recovery boolean edge alerts. Reboots reset alert baseline; numeric thresholds retain existing initial behavior. Unknown generic sensor health is supported. Queue reserve rejects whole routine transactions with 503, not silent eviction. Critical transactions can also be rejected when full. Conservative admission counts notifications before cooldown. Limits count rows, not bytes; dead letters and retired boot history are not capped. Existing backlog is retained. Availability timeout transitions retry if capacity unavailable. Queue capacity rejection and stale boot counters are additive metrics.

Discord 429 honors numeric retry delay with a conservative global queued-worker pause; permanent 4xx except 408/429 quarantined. Operational best-effort alerts remain separate and unchanged. Retry scheduling is durable per item; global pause is process-local. No exactly-once guarantee.

## Dead letters
`python deadletters.py list` or `show ID`. Stop collector before mutation, then `ack ID --confirm` archives record, `purge ID --confirm` deletes, `replay ID --confirm` requeues Influx records with original timestamps. Review/fix cause first. Discord replay intentionally blocked because original dependency graph is no longer available. Acknowledged archive retained in SQLite. CLI uses default capacity limits; check actual production limits before replay.

## Rollback
Stop service, restore original Python files; additive tables do not require removal. If restoring database snapshot too, all post-backup state and pending deliveries are lost; prefer retaining current database when compatible. Restart and verify. Keep backup private.

## Acceptance gates
Local tests cover queue reservation/atomic rollback, retired boot persistence, dependency quarantine and mocked 429. Before declaring production-ready, verify actual service startup, live ingestion and Grafana, simulated queue pressure with separate test device/staging database, stale boot HTTP response, recovery alert behavior, Discord permanent failure and retry, backup restore, and independent cron watchdog. No live Vault access was used.
