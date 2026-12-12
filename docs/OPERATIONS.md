# Operations

Use `systemctl status iot-collector`, `journalctl -u iot-collector -f`, and GET endpoints `/health`, `/monitoring`, `/metrics`, `/metrics/lifetime`, `/storage`, `/devices`, `/availability`. Monitor queue depth, age, disk capacity and dead letters. Stop the service before copying SQLite data for a consistent offline backup or mutating dead letters. Back up configuration and secrets securely, separately from source. See RELEASE_NOTES.md for replay, rollback and limitations. A stopped host cannot report its own failure; use independent monitoring.
