
import json
import sqlite3
import time
import shutil

from pathlib import Path
from contextlib import contextmanager


DB_PATH = (
    Path(__file__).resolve().parent
    / "data"
    / "collector.db"
)


@contextmanager
def connection():

    conn = sqlite3.connect(
        DB_PATH,
        timeout=5
    )

    conn.row_factory = sqlite3.Row

    try:

        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA synchronous=FULL")

        yield conn

        conn.commit()

    except Exception:

        conn.rollback()
        raise

    finally:

        conn.close()


class QueueFull(RuntimeError):
    pass

LIMITS = dict(max_items=100000, reserved_items=10000, min_free_bytes=536870912)

def initialize():

    DB_PATH.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with connection() as conn:

        conn.execute("PRAGMA journal_mode=WAL")

        conn.executescript("""
            CREATE TABLE IF NOT EXISTS retired_boots (
                device_id TEXT NOT NULL, boot_id TEXT NOT NULL,
                PRIMARY KEY(device_id, boot_id)
            );
            CREATE TABLE IF NOT EXISTS dead_letters (
                original_id INTEGER PRIMARY KEY, destination TEXT NOT NULL,
                payload TEXT NOT NULL, created_at REAL NOT NULL,
                quarantined_at REAL NOT NULL, reason TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS collector_counters (
                name TEXT PRIMARY KEY,
                value INTEGER NOT NULL CHECK (value >= 0)
            );

            CREATE TABLE IF NOT EXISTS device_state (
                device_id TEXT PRIMARY KEY,
                payload TEXT NOT NULL,
                last_seen REAL NOT NULL,
                last_write REAL
            );

            CREATE TABLE IF NOT EXISTS device_availability (
                device_id TEXT PRIMARY KEY,

                device_state TEXT NOT NULL DEFAULT 'unknown'
                    CHECK (device_state IN (
                        'unknown', 'online', 'offline'
                    )),

                sensor_state TEXT NOT NULL DEFAULT 'unknown'
                    CHECK (sensor_state IN (
                        'unknown', 'healthy', 'degraded'
                    )),

                device_state_since REAL NOT NULL,
                sensor_state_since REAL NOT NULL,

                last_seen REAL,

                offline_count INTEGER NOT NULL DEFAULT 0,
                degraded_count INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS write_queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                destination TEXT NOT NULL,
                payload TEXT NOT NULL,
                created_at REAL NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt REAL NOT NULL DEFAULT 0,
                last_error TEXT
            );

            CREATE INDEX IF NOT EXISTS
                idx_write_queue_pending
            ON write_queue (
                destination,
                next_attempt,
                id
            );
            CREATE TABLE IF NOT EXISTS queue_dependencies (
                queue_id INTEGER NOT NULL,
                depends_on INTEGER NOT NULL,
                PRIMARY KEY (queue_id, depends_on)
            );

            CREATE INDEX IF NOT EXISTS idx_queue_dependencies_parent
            ON queue_dependencies (depends_on);

            CREATE TABLE IF NOT EXISTS alert_state (
                device_id TEXT NOT NULL,
                rule_id TEXT NOT NULL,
                last_triggered REAL NOT NULL,
                PRIMARY KEY (device_id, rule_id)
            );
        """)



def queue_deliveries(
    conn,
    device_id,
    queued_writes,
    notifications=None
):

    now = time.time()
    # Reserve capacity for event/alert transactions. Never evict dependencies.
    critical = bool(notifications) or any(item.get("critical", True) for _, item in queued_writes)
    count = conn.execute("SELECT COUNT(*) FROM write_queue").fetchone()[0]
    needed = len(queued_writes) + len(notifications or [])
    limit = LIMITS["max_items"] - (0 if critical else LIMITS["reserved_items"])
    if needed and (count + needed > limit or shutil.disk_usage(DB_PATH.parent).free < LIMITS["min_free_bytes"]):
        raise QueueFull("Delivery queue capacity reached")

    influx_ids = []
    notifications_queued = 0

    # Queue InfluxDB writes first.

    for destination, item in queued_writes:

        cursor = conn.execute("""
            INSERT INTO write_queue (
                destination,
                payload,
                created_at,
                next_attempt
            )
            VALUES (?, ?, ?, ?)
        """, (
            destination,
            json.dumps(item),
            now,
            now
        ))

        if destination == "influxdb":
            influx_ids.append(cursor.lastrowid)

    # Queue notifications and dependencies.

    for notification in notifications or []:

        rule_id = notification["rule_id"]

        cooldown = notification.get(
            "cooldown_seconds",
            0
        )

        row = conn.execute("""
            SELECT last_triggered
            FROM alert_state
            WHERE device_id = ?
              AND rule_id = ?
        """, (
            device_id,
            rule_id
        )).fetchone()

        if row is not None:

            elapsed = now - row["last_triggered"]

            if elapsed < cooldown:
                continue

        cursor = conn.execute("""
            INSERT INTO write_queue (
                destination,
                payload,
                created_at,
                next_attempt
            )
            VALUES (?, ?, ?, ?)
        """, (
            "discord",
            json.dumps(notification),
            now,
            now
        ))

        notification_id = cursor.lastrowid

        for influx_id in influx_ids:

            conn.execute("""
                INSERT INTO queue_dependencies (
                    queue_id,
                    depends_on
                )
                VALUES (?, ?)
            """, (
                notification_id,
                influx_id
            ))

        conn.execute("""
            INSERT INTO alert_state (
                device_id,
                rule_id,
                last_triggered
            )
            VALUES (?, ?, ?)

            ON CONFLICT(device_id, rule_id)
            DO UPDATE SET
                last_triggered =
                    excluded.last_triggered
        """, (
            device_id,
            rule_id,
            now
        ))

        notifications_queued += 1

    return notifications_queued


def commit_telemetry(
    device_id,
    payload,
    last_seen,
    last_write,
    queued_writes,
    notifications=None,
    availability_state=None,
    retired_boot=None
):

    with connection() as conn:
        if retired_boot is not None:
            conn.execute("INSERT OR IGNORE INTO retired_boots VALUES (?,?)", (device_id, retired_boot))

        conn.execute("""
            INSERT INTO device_state (
                device_id,
                payload,
                last_seen,
                last_write
            )
            VALUES (?, ?, ?, ?)

            ON CONFLICT(device_id)
            DO UPDATE SET
                payload = excluded.payload,
                last_seen = excluded.last_seen,
                last_write = excluded.last_write
        """, (
            device_id,
            json.dumps(payload),
            last_seen,
            last_write
        ))

        if availability_state is not None:

            write_availability(
                conn,
                availability_state
            )

        return queue_deliveries(
            conn,
            device_id,
            queued_writes,
            notifications
        )


def commit_availability(
    state,
    queued_writes,
    notifications=None
):

    with connection() as conn:

        write_availability(
            conn,
            state
        )

        return queue_deliveries(
            conn,
            state["device_id"],
            queued_writes,
            notifications
        )


def load_devices():

    with connection() as conn:

        rows = conn.execute("""
            SELECT *
            FROM device_state
        """).fetchall()

    return {
        row["device_id"]: {
            "payload": json.loads(row["payload"]),
            "last_seen": row["last_seen"],
            "last_write": row["last_write"]
        }
        for row in rows
    }


def enqueue(destination, payload):

    now = time.time()

    with connection() as conn:

        cursor = conn.execute("""
            INSERT INTO write_queue (
                destination,
                payload,
                created_at,
                next_attempt
            )
            VALUES (?, ?, ?, ?)
        """, (
            destination,
            json.dumps(payload),
            now,
            now
        ))

        return cursor.lastrowid



def get_pending(destination, limit=100):

    with connection() as conn:

        rows = conn.execute("""
            SELECT q.*
            FROM write_queue AS q

            WHERE q.destination = ?
              AND q.next_attempt <= ?

              AND NOT EXISTS (
                  SELECT 1
                  FROM queue_dependencies AS d
                  JOIN write_queue AS parent
                    ON parent.id = d.depends_on
                  WHERE d.queue_id = q.id
              )

            ORDER BY q.id
            LIMIT ?
        """, (
            destination,
            time.time(),
            limit
        )).fetchall()

    results = []

    for row in rows:

        item = dict(row)

        item["payload"] = json.loads(
            item["payload"]
        )

        results.append(item)

    return results



def acknowledge(queue_id):

    with connection() as conn:

        conn.execute("""
            DELETE FROM queue_dependencies
            WHERE queue_id = ?
               OR depends_on = ?
        """, (
            queue_id,
            queue_id
        ))

        conn.execute("""
            DELETE FROM write_queue
            WHERE id = ?
        """, (
            queue_id,
        ))


def retry(queue_id, error, minimum_delay=0):

    with connection() as conn:

        row = conn.execute("""
            SELECT attempts
            FROM write_queue
            WHERE id = ?
        """, (queue_id,)).fetchone()

        if row is None:
            return

        attempts = row["attempts"] + 1

        delay = min(
            300,
            2 ** min(attempts, 9)
        )

        conn.execute("""
            UPDATE write_queue

            SET attempts = ?,
                next_attempt = ?,
                last_error = ?

            WHERE id = ?
        """, (
            attempts,
            time.time() + max(delay, minimum_delay),
            str(error)[:1000],
            queue_id
        ))


def stats():

    with connection() as conn:

        device_count = conn.execute("""
            SELECT COUNT(*)
            FROM device_state
        """).fetchone()[0]

        blocked_count = conn.execute("""
            SELECT COUNT(DISTINCT d.queue_id)
            FROM queue_dependencies AS d
            JOIN write_queue AS parent
              ON parent.id = d.depends_on
        """).fetchone()[0]

        rows = conn.execute("""
            SELECT
                destination,
                COUNT(*) AS pending,
                SUM(
                    CASE WHEN attempts > 0
                    THEN 1 ELSE 0 END
                ) AS retrying,
                MIN(created_at) AS oldest
            FROM write_queue
            GROUP BY destination
        """).fetchall()

    queues = {}

    for row in rows:

        queues[row["destination"]] = {
            "pending": row["pending"],
            "retrying": row["retrying"],
            "oldest_age_seconds": round(
                time.time() - row["oldest"],
                1
            )
        }

    return {
        "database": str(DB_PATH),
        "known_devices": device_count,
        "blocked_items": blocked_count,
        "queues": queues
    }


def load_availability():

    with connection() as conn:

        rows = conn.execute("""
            SELECT *
            FROM device_availability
        """).fetchall()

    return {
        row["device_id"]: dict(row)
        for row in rows
    }


def write_availability(conn, state):

    conn.execute("""
        INSERT INTO device_availability (
            device_id,
            device_state,
            sensor_state,
            device_state_since,
            sensor_state_since,
            last_seen,
            offline_count,
            degraded_count
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)

        ON CONFLICT(device_id)
        DO UPDATE SET
            device_state =
                excluded.device_state,
            sensor_state =
                excluded.sensor_state,
            device_state_since =
                excluded.device_state_since,
            sensor_state_since =
                excluded.sensor_state_since,
            last_seen =
                excluded.last_seen,
            offline_count =
                excluded.offline_count,
            degraded_count =
                excluded.degraded_count
    """, (
        state["device_id"],
        state["device_state"],
        state["sensor_state"],
        state["device_state_since"],
        state["sensor_state_since"],
        state["last_seen"],
        state["offline_count"],
        state["degraded_count"]
    ))


def save_availability(state):

    with connection() as conn:

        write_availability(conn, state)


if __name__ == "__main__":

    initialize()

    print(
        json.dumps(
            stats(),
            indent=4
        )
    )



def load_counters():
    with connection() as conn:
        return {row["name"]: row["value"] for row in
                conn.execute("SELECT name, value FROM collector_counters")}


def add_counter_deltas(deltas):
    with connection() as conn:
        conn.executemany("""
            INSERT INTO collector_counters(name, value) VALUES (?, ?)
            ON CONFLICT(name) DO UPDATE SET value = value + excluded.value
        """, [(name, value) for name, value in deltas.items() if value > 0])


def acknowledge_many(ids):
    with connection() as conn:
        conn.executemany('DELETE FROM queue_dependencies WHERE queue_id=? OR depends_on=?', [(i,i) for i in ids])
        conn.executemany('DELETE FROM write_queue WHERE id=?', [(i,) for i in ids])


def release_influx_retries():
    with connection() as conn:
        conn.execute("UPDATE write_queue SET next_attempt=0 WHERE destination='influxdb'")


def quarantine(queue_id, reason):
    # Dependent notifications must never be sent if their required write failed.
    with connection() as conn:
        ids = [queue_id]
        for parent in ids:
            for row in conn.execute('SELECT queue_id FROM queue_dependencies WHERE depends_on=?', (parent,)):
                if row[0] not in ids:
                    ids.append(row[0])
        for i in ids:
            conn.execute('INSERT INTO dead_letters (original_id,destination,payload,created_at,quarantined_at,reason) SELECT id,destination,payload,created_at,?,? FROM write_queue WHERE id=?', (time.time(),reason if i==queue_id else 'Required parent quarantined',i))
            conn.execute('DELETE FROM queue_dependencies WHERE queue_id=? OR depends_on=?',(i,i))
            conn.execute('DELETE FROM write_queue WHERE id=?',(i,))


def is_retired_boot(device_id, boot_id):
    with connection() as conn:
        return conn.execute("SELECT 1 FROM retired_boots WHERE device_id=? AND boot_id=?", (device_id, boot_id)).fetchone() is not None


def dead_letter_count():
    with connection() as conn:
        return conn.execute('SELECT COUNT(*) FROM dead_letters').fetchone()[0]
