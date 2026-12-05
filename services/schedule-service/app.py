
import os
import re
import json
import uuid
import time
import hashlib
import logging
import threading
from datetime import date, datetime, time as dt_time, timedelta, timezone

import psycopg2
import requests

from flask import Flask, request, jsonify
from psycopg2.extras import RealDictCursor, Json


app = Flask(__name__)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

logger = logging.getLogger(__name__)

DATABASE_URL = os.getenv("DATABASE_URL")
BROKER_URL = os.getenv("BROKER_URL", "http://event-broker:5000")
PRESCRIPTION_SERVICE_URL = os.getenv(
    "PRESCRIPTION_SERVICE_URL",
    "http://prescription-service:5000"
)
PATIENT_SERVICE_URL = os.getenv(
    "PATIENT_SERVICE_URL",
    "http://patient-service:5000"
)

CONSUMER_NAME = "schedule-service"
CONSUMER_RUNNING = False

# Часовой пояс расписания: UTC+3
LOCAL_TIMEZONE = timezone(timedelta(hours=3))

SCHEDULE_TIMES = {
    1: [dt_time(9, 0)],
    2: [dt_time(9, 0), dt_time(21, 0)],
    3: [dt_time(8, 0), dt_time(14, 0), dt_time(20, 0)]
}


# --------------------------------------------------
# Database
# --------------------------------------------------

def get_connection():
    return psycopg2.connect(DATABASE_URL)


def init_database():
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS schedule_entries (
                    schedule_entry_id BIGSERIAL PRIMARY KEY,
                    prescription_id BIGINT NOT NULL,
                    patient_id BIGINT NOT NULL,
                    medicine_id BIGINT NOT NULL,
                    scheduled_at TIMESTAMPTZ NOT NULL,
                    status VARCHAR(20) NOT NULL DEFAULT 'scheduled',
                    taken_at TIMESTAMPTZ,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

                    CONSTRAINT schedule_entries_status_check
                        CHECK (status IN (
                            'scheduled',
                            'taken',
                            'missed',
                            'cancelled'
                        ))
                )
            """)

            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_schedule_entries_patient_id
                ON schedule_entries(patient_id)
            """)

            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_schedule_entries_prescription_id
                ON schedule_entries(prescription_id)
            """)

            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_schedule_entries_scheduled_at
                ON schedule_entries(scheduled_at)
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS processed_events (
                    event_id UUID PRIMARY KEY,
                    processed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS outbox_events (
                    event_id UUID PRIMARY KEY,
                    topic VARCHAR(100) NOT NULL,
                    message_key VARCHAR(100) NOT NULL,
                    event JSONB NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    published_at TIMESTAMPTZ
                )
            """)

            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_schedule_outbox_unpublished
                ON outbox_events(created_at)
                WHERE published_at IS NULL
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS idempotency_records (
                    idempotency_key TEXT PRIMARY KEY,
                    request_hash TEXT NOT NULL,
                    response_body JSONB NOT NULL,
                    status_code INTEGER NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
            """)

    logger.info("Schedule database initialized")


# --------------------------------------------------
# Errors
# --------------------------------------------------

def problem(status, title, detail):
    return jsonify({
        "type": "about:blank",
        "title": title,
        "status": status,
        "detail": detail,
        "instance": request.path
    }), status


@app.errorhandler(404)
def not_found(error):
    return problem(404, "Not Found", "Requested resource was not found")


@app.errorhandler(405)
def method_not_allowed(error):
    return problem(405, "Method Not Allowed", "HTTP method is not supported")


@app.errorhandler(500)
def internal_error(error):
    logger.exception("Internal server error")
    return problem(500, "Internal Server Error", "An internal error occurred")


# --------------------------------------------------
# Helpers
# --------------------------------------------------

def positive_id(value):
    try:
        number = int(value)
        return number if number >= 1 else None
    except (TypeError, ValueError):
        return None


def parse_datetime(value):
    if not value:
        return None

    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))

        if result.tzinfo is None:
            return None

        return result
    except (ValueError, TypeError):
        return None


def serialize_entry(row):
    return {
        "scheduleEntryId": row["schedule_entry_id"],
        "prescriptionId": row["prescription_id"],
        "patientId": row["patient_id"],
        "medicineId": row["medicine_id"],
        "scheduledAt": row["scheduled_at"].isoformat(),
        "status": row["status"],
        "takenAt": row["taken_at"].isoformat() if row["taken_at"] else None,
        "createdAt": row["created_at"].isoformat(),
        "updatedAt": row["updated_at"].isoformat()
    }


def verify_patient(patient_id):
    try:
        response = requests.get(
            f"{PATIENT_SERVICE_URL}/api/v1/patients/{patient_id}",
            timeout=5
        )

        if response.status_code == 404:
            return False, "Patient was not found"

        response.raise_for_status()
        return True, None

    except requests.RequestException:
        return None, "Patient service is unavailable"


def parse_frequency(frequency):
    match = re.search(r"^\s*([1-3])\s*", str(frequency))

    if not match:
        raise ValueError("Unsupported prescription frequency")

    count = int(match.group(1))

    if count not in SCHEDULE_TIMES:
        raise ValueError("Unsupported prescription frequency")

    return SCHEDULE_TIMES[count]


def prescription_dates(payload):
    try:
        start = date.fromisoformat(payload["startDate"])
        end = date.fromisoformat(payload["endDate"])
    except (KeyError, ValueError, TypeError):
        raise ValueError("Invalid prescription dates")

    if end < start:
        raise ValueError("Prescription endDate is earlier than startDate")

    return start, end


# --------------------------------------------------
# Outbox
# --------------------------------------------------

def save_outbox_event(cur, event_type, payload, message_key,
                      correlation_id=None):
    event = {
        "eventId": str(uuid.uuid4()),
        "correlationId": correlation_id or str(uuid.uuid4()),
        "eventType": event_type,
        "schemaVersion": 1,
        "occurredAt": datetime.now(timezone.utc).isoformat(),
        "payload": payload
    }

    cur.execute("""
        INSERT INTO outbox_events (
            event_id, topic, message_key, event
        )
        VALUES (%s, %s, %s, %s)
    """, (
        event["eventId"],
        "schedule.events",
        str(message_key),
        Json(event)
    ))


def dispatch_outbox():
    try:
        with get_connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("""
                    SELECT event_id, topic, message_key, event
                    FROM outbox_events
                    WHERE published_at IS NULL
                    ORDER BY created_at
                    LIMIT 100
                """)
                events = cur.fetchall()

        for item in events:
            try:
                response = requests.post(
                    f"{BROKER_URL}/publish",
                    json={
                        "topic": item["topic"],
                        "key": item["message_key"],
                        "event": item["event"]
                    },
                    timeout=5
                )

                if response.status_code in (200, 202):
                    with get_connection() as conn:
                        with conn.cursor() as cur:
                            cur.execute("""
                                UPDATE outbox_events
                                SET published_at = CURRENT_TIMESTAMP
                                WHERE event_id = %s
                            """, (item["event_id"],))

                    logger.info(
                        "Published event %s",
                        item["event"]["eventType"]
                    )
                else:
                    logger.error(
                        "Broker returned status %s",
                        response.status_code
                    )

            except requests.RequestException:
                logger.exception("Failed to publish schedule event")

    except psycopg2.Error:
        logger.exception("Failed to read schedule outbox")


# --------------------------------------------------
# Schedule generation
# --------------------------------------------------

def generate_entries(cur, payload, correlation_id=None,
                     event_type="ScheduleGenerated",
                     future_only=False):
    times = parse_frequency(payload.get("frequency"))
    start, end = prescription_dates(payload)

    if future_only:
        local_today = datetime.now(LOCAL_TIMEZONE).date()
        start = max(start, local_today)

    prescription_id = positive_id(payload.get("prescriptionId"))
    patient_id = positive_id(payload.get("patientId"))
    medicine_id = positive_id(payload.get("medicineId"))

    if not all([prescription_id, patient_id, medicine_id]):
        raise ValueError("Invalid prescription identifiers")

    current_date = start
    generated = 0

    while current_date <= end:
        for scheduled_time in times:
            scheduled_at = datetime.combine(
                current_date,
                scheduled_time,
                tzinfo=LOCAL_TIMEZONE
            )

            cur.execute("""
                INSERT INTO schedule_entries (
                    prescription_id,
                    patient_id,
                    medicine_id,
                    scheduled_at,
                    status
                )
                VALUES (%s, %s, %s, %s, 'scheduled')
                RETURNING *
            """, (
                prescription_id,
                patient_id,
                medicine_id,
                scheduled_at
            ))

            row = cur.fetchone()

            save_outbox_event(
                cur,
                event_type,
                serialize_entry(row),
                prescription_id,
                correlation_id
            )

            generated += 1

        current_date += timedelta(days=1)

    return generated


# --------------------------------------------------
# Prescription event processing
# --------------------------------------------------

def compensate_prescription(prescription_id):
    try:
        response = requests.post(
            f"{PRESCRIPTION_SERVICE_URL}/api/v1/prescriptions/"
            f"{prescription_id}/cancel",
            timeout=5
        )

        if response.status_code in (200, 201, 204, 409):
            logger.warning(
                "Prescription %s was compensated",
                prescription_id
            )
            return True

        logger.error(
            "Compensation failed: HTTP %s",
            response.status_code
        )
        return False

    except requests.RequestException:
        logger.exception("Prescription compensation request failed")
        return False


def process_prescription_event(event):
    event_id = event.get("eventId")
    event_type = event.get("eventType")
    payload = event.get("payload", {})
    correlation_id = event.get("correlationId")

    if not event_id or not isinstance(payload, dict):
        raise ValueError("Invalid event envelope")

    prescription_id = positive_id(payload.get("prescriptionId"))

    if not prescription_id:
        raise ValueError("Invalid prescriptionId in event")

    try:
        with get_connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:

                cur.execute("""
                    SELECT event_id
                    FROM processed_events
                    WHERE event_id = %s
                """, (event_id,))

                if cur.fetchone():
                    logger.info("Duplicate event %s ignored", event_id)
                    return True

                if event_type == "PrescriptionCreated":
                    generate_entries(
                        cur,
                        payload,
                        correlation_id,
                        "ScheduleGenerated"
                    )

                elif event_type == "PrescriptionUpdated":
                    cur.execute("""
                        DELETE FROM schedule_entries
                        WHERE prescription_id = %s
                          AND status = 'scheduled'
                          AND scheduled_at >= CURRENT_TIMESTAMP
                    """, (prescription_id,))

                    generate_entries(
                        cur,
                        payload,
                        correlation_id,
                        "ScheduleUpdated",
                        future_only=True
                    )

                elif event_type == "PrescriptionCancelled":
                    cur.execute("""
                        UPDATE schedule_entries
                        SET status = 'cancelled',
                            updated_at = CURRENT_TIMESTAMP
                        WHERE prescription_id = %s
                          AND status = 'scheduled'
                          AND scheduled_at >= CURRENT_TIMESTAMP
                        RETURNING *
                    """, (prescription_id,))

                    rows = cur.fetchall()

                    for row in rows:
                        save_outbox_event(
                            cur,
                            "ScheduleCancelled",
                            serialize_entry(row),
                            prescription_id,
                            correlation_id
                        )

                else:
                    logger.warning("Unsupported event type: %s", event_type)
                    return True

                cur.execute("""
                    INSERT INTO processed_events (event_id)
                    VALUES (%s)
                """, (event_id,))

        dispatch_outbox()

        logger.info(
            "Processed event %s: %s",
            event_id,
            event_type
        )

        return True

    except ValueError as error:
        logger.error(
            "Cannot process prescription event %s: %s",
            event_id,
            error
        )

        if event_type == "PrescriptionCreated":
            if compensate_prescription(prescription_id):
                with get_connection() as conn:
                    with conn.cursor() as cur:
                        cur.execute("""
                            INSERT INTO processed_events (event_id)
                            VALUES (%s)
                            ON CONFLICT DO NOTHING
                        """, (event_id,))
                return True

        return False


# --------------------------------------------------
# Broker consumer
# --------------------------------------------------

def acknowledge_message(message_id):
    response = requests.post(
        f"{BROKER_URL}/ack",
        json={
            "subscriber": CONSUMER_NAME,
            "messageId": message_id
        },
        timeout=5
    )

    response.raise_for_status()


def consume_events():
    logger.info("Schedule event consumer started")

    while True:
        try:
            response = requests.get(
                f"{BROKER_URL}/consume/{CONSUMER_NAME}",
                params={
                    "topic": "prescription.events",
                    "limit": 10
                },
                timeout=10
            )

            response.raise_for_status()
            messages = response.json().get("messages", [])

            for message in messages:
                event = message.get("event")
                message_id = message.get("messageId")

                if not event or not message_id:
                    continue

                if process_prescription_event(event):
                    acknowledge_message(message_id)

        except requests.RequestException:
            logger.exception("Broker communication error")

        except Exception:
            logger.exception("Schedule event consumer error")

        time.sleep(2)


# --------------------------------------------------
# Missed medication processing
# --------------------------------------------------

def mark_missed_entries():
    while True:
        try:
            with get_connection() as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cur:
                    cur.execute("""
                        UPDATE schedule_entries
                        SET status = 'missed',
                            updated_at = CURRENT_TIMESTAMP
                        WHERE status = 'scheduled'
                          AND scheduled_at < CURRENT_TIMESTAMP
                        RETURNING *
                    """)

                    rows = cur.fetchall()

                    for row in rows:
                        save_outbox_event(
                            cur,
                            "MedicationMissed",
                            serialize_entry(row),
                            row["prescription_id"]
                        )

            if rows:
                dispatch_outbox()
                logger.info("Marked %s entries as missed", len(rows))

        except Exception:
            logger.exception("Failed to mark missed entries")

        time.sleep(60)


# --------------------------------------------------
# GET patient schedule
# --------------------------------------------------

@app.route(
    "/api/v1/patients/<int:patient_id>/schedule",
    methods=["GET"]
)
def get_patient_schedule(patient_id):
    if patient_id < 1:
        return problem(400, "Bad Request", "patientId must be positive")

    valid, error = verify_patient(patient_id)

    if valid is None:
        return problem(503, "Service Unavailable", error)

    if not valid:
        return problem(404, "Not Found", error)

    date_from = parse_datetime(request.args.get("from"))
    date_to = parse_datetime(request.args.get("to"))

    if not date_from or not date_to or date_from > date_to:
        return problem(400, "Bad Request", "Invalid from/to period")

    status = request.args.get("status")

    if status and status not in (
        "scheduled", "taken", "missed", "cancelled"
    ):
        return problem(400, "Bad Request", "Invalid status")

    try:
        page = int(request.args.get("page", 1))
        size = int(request.args.get("size", 20))
    except ValueError:
        return problem(400, "Bad Request", "Invalid pagination parameters")

    if page < 1 or size < 1 or size > 100:
        return problem(400, "Bad Request", "Invalid pagination parameters")

    with get_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            if status:
                cur.execute("""
                    SELECT COUNT(*) AS total
                    FROM schedule_entries
                    WHERE patient_id = %s
                      AND scheduled_at BETWEEN %s AND %s
                      AND status = %s
                """, (patient_id, date_from, date_to, status))
            else:
                cur.execute("""
                    SELECT COUNT(*) AS total
                    FROM schedule_entries
                    WHERE patient_id = %s
                      AND scheduled_at BETWEEN %s AND %s
                """, (patient_id, date_from, date_to))

            total = cur.fetchone()["total"]

            if status:
                cur.execute("""
                    SELECT *
                    FROM schedule_entries
                    WHERE patient_id = %s
                      AND scheduled_at BETWEEN %s AND %s
                      AND status = %s
                    ORDER BY scheduled_at
                    LIMIT %s OFFSET %s
                """, (
                    patient_id, date_from, date_to,
                    status, size, (page - 1) * size
                ))
            else:
                cur.execute("""
                    SELECT *
                    FROM schedule_entries
                    WHERE patient_id = %s
                      AND scheduled_at BETWEEN %s AND %s
                    ORDER BY scheduled_at
                    LIMIT %s OFFSET %s
                """, (
                    patient_id, date_from, date_to,
                    size, (page - 1) * size
                ))

            rows = cur.fetchall()

    return jsonify({
        "items": [serialize_entry(row) for row in rows],
        "page": page,
        "size": size,
        "total": total
    }), 200


# --------------------------------------------------
# GET schedule entry
# --------------------------------------------------

@app.route(
    "/api/v1/schedule-entries/<int:entry_id>",
    methods=["GET"]
)
def get_schedule_entry(entry_id):
    if entry_id < 1:
        return problem(400, "Bad Request", "scheduleEntryId must be positive")

    with get_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT *
                FROM schedule_entries
                WHERE schedule_entry_id = %s
            """, (entry_id,))

            row = cur.fetchone()

    if not row:
        return problem(404, "Not Found", "Schedule entry was not found")

    return jsonify(serialize_entry(row)), 200


# --------------------------------------------------
# POST take medication
# --------------------------------------------------

@app.route(
    "/api/v1/schedule-entries/<int:entry_id>/take",
    methods=["POST"]
)
def take_medication(entry_id):
    if entry_id < 1:
        return problem(400, "Bad Request", "scheduleEntryId must be positive")

    idempotency_key = request.headers.get("Idempotency-Key")

    if not idempotency_key:
        return problem(400, "Bad Request", "Idempotency-Key is required")

    request_hash = hashlib.sha256(
        str(entry_id).encode("utf-8")
    ).hexdigest()

    with get_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT pg_advisory_xact_lock(hashtext(%s))",
                (idempotency_key,)
            )

            cur.execute("""
                SELECT request_hash, response_body, status_code
                FROM idempotency_records
                WHERE idempotency_key = %s
            """, (idempotency_key,))

            existing = cur.fetchone()

            if existing:
                if existing["request_hash"] != request_hash:
                    return problem(
                        409,
                        "Conflict",
                        "Idempotency-Key was already used with another request"
                    )

                return jsonify(existing["response_body"]), existing["status_code"]

            cur.execute("""
                SELECT *
                FROM schedule_entries
                WHERE schedule_entry_id = %s
                FOR UPDATE
            """, (entry_id,))

            row = cur.fetchone()

            if not row:
                return problem(404, "Not Found", "Schedule entry was not found")

            if row["status"] != "scheduled":
                return problem(
                    409,
                    "Conflict",
                    "Schedule entry cannot be marked as taken"
                )

            cur.execute("""
                UPDATE schedule_entries
                SET status = 'taken',
                    taken_at = CURRENT_TIMESTAMP,
                    updated_at = CURRENT_TIMESTAMP
                WHERE schedule_entry_id = %s
                RETURNING *
            """, (entry_id,))

            updated = cur.fetchone()
            result = serialize_entry(updated)

            save_outbox_event(
                cur,
                "MedicationTaken",
                result,
                updated["prescription_id"]
            )

            cur.execute("""
                INSERT INTO idempotency_records (
                    idempotency_key,
                    request_hash,
                    response_body,
                    status_code
                )
                VALUES (%s, %s, %s, 200)
            """, (
                idempotency_key,
                request_hash,
                Json(result)
            ))

    dispatch_outbox()

    return jsonify(result), 200


# --------------------------------------------------
# GET patient schedule summary
# --------------------------------------------------

@app.route(
    "/api/v1/patients/<int:patient_id>/schedule/summary",
    methods=["GET"]
)
def get_patient_schedule_summary(patient_id):
    if patient_id < 1:
        return problem(400, "Bad Request", "patientId must be positive")

    valid, error = verify_patient(patient_id)

    if valid is None:
        return problem(503, "Service Unavailable", error)

    if not valid:
        return problem(404, "Not Found", error)

    date_from = parse_datetime(request.args.get("from"))
    date_to = parse_datetime(request.args.get("to"))

    if not date_from or not date_to or date_from > date_to:
        return problem(400, "Bad Request", "Invalid from/to period")

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT
                    COUNT(*) FILTER (WHERE status = 'scheduled') AS scheduled,
                    COUNT(*) FILTER (WHERE status = 'taken') AS taken,
                    COUNT(*) FILTER (WHERE status = 'missed') AS missed,
                    COUNT(*) FILTER (WHERE status = 'cancelled') AS cancelled
                FROM schedule_entries
                WHERE patient_id = %s
                  AND scheduled_at BETWEEN %s AND %s
            """, (patient_id, date_from, date_to))

            counts = cur.fetchone()

    return jsonify({
        "patientId": patient_id,
        "from": date_from.isoformat(),
        "to": date_to.isoformat(),
        "scheduled": counts[0],
        "taken": counts[1],
        "missed": counts[2],
        "cancelled": counts[3]
    }), 200


# --------------------------------------------------
# Startup
# --------------------------------------------------

if __name__ == "__main__":
    init_database()
    dispatch_outbox()

    if not CONSUMER_RUNNING:
        threading.Thread(
            target=consume_events,
            daemon=True
        ).start()

        threading.Thread(
            target=mark_missed_entries,
            daemon=True
        ).start()

        CONSUMER_RUNNING = True

    logger.info("Starting Schedule Service")

    app.run(
        host="0.0.0.0",
        port=5000,
        debug=False
    )
