
import os
import json
import uuid
import hashlib
import logging
from datetime import date, datetime, timezone

import psycopg2
import requests
from psycopg2.extras import RealDictCursor, Json
from flask import Flask, request, jsonify


app = Flask(__name__)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

DATABASE_URL = os.getenv("DATABASE_URL")
PATIENT_SERVICE_URL = os.getenv("PATIENT_SERVICE_URL")
MEDICINE_SERVICE_URL = os.getenv("MEDICINE_SERVICE_URL")
BROKER_URL = os.getenv("BROKER_URL")

ALLOWED_STATUSES = ("active", "cancelled", "completed")


# --------------------------------------------------
# Подключение к базе данных
# --------------------------------------------------

def get_connection():
    return psycopg2.connect(DATABASE_URL)


def init_database():
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS prescriptions (
                    prescription_id BIGSERIAL PRIMARY KEY,
                    patient_id BIGINT NOT NULL,
                    doctor_id BIGINT NOT NULL,
                    medicine_id BIGINT NOT NULL,
                    dosage TEXT NOT NULL,
                    frequency TEXT NOT NULL,
                    start_date DATE NOT NULL,
                    end_date DATE NOT NULL,
                    instructions TEXT,
                    status VARCHAR(20) NOT NULL DEFAULT 'active',
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    CHECK (status IN ('active', 'cancelled', 'completed')),
                    CHECK (end_date >= start_date)
                );

                CREATE INDEX IF NOT EXISTS idx_prescriptions_patient_id
                ON prescriptions(patient_id);

                CREATE TABLE IF NOT EXISTS idempotency_records (
                    idempotency_key TEXT PRIMARY KEY,
                    request_hash TEXT NOT NULL,
                    response_body JSONB NOT NULL,
                    status_code INTEGER NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS outbox_events (
                    event_id UUID PRIMARY KEY,
                    topic VARCHAR(100) NOT NULL,
                    message_key VARCHAR(100) NOT NULL,
                    event JSONB NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    published_at TIMESTAMPTZ
                );

                CREATE INDEX IF NOT EXISTS idx_outbox_events_unpublished
                ON outbox_events(created_at)
                WHERE published_at IS NULL;
            """)

    logging.info("Prescription database initialized")


# --------------------------------------------------
# Единый формат ошибок RFC 7807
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
    return problem(405, "Method Not Allowed", "HTTP method is not allowed")


@app.errorhandler(500)
def internal_error(error):
    logging.exception("Internal server error: %s", error)
    return problem(500, "Internal Server Error", "An internal error occurred")


# --------------------------------------------------
# Работа с зависимыми сервисами
# --------------------------------------------------

def get_remote_resource(url):
    try:
        response = requests.get(url, timeout=5)

        if response.status_code == 404:
            return None, "not_found"

        if response.status_code != 200:
            return None, "unavailable"

        return response.json(), None

    except requests.RequestException:
        return None, "unavailable"


def validate_dependencies(data):
    patient, error = get_remote_resource(
        f"{PATIENT_SERVICE_URL}/api/v1/patients/{data['patientId']}"
    )

    if error == "unavailable":
        return None, problem(
            503,
            "Service Unavailable",
            "Patient service is unavailable"
        )

    if error == "not_found":
        return None, problem(
            404,
            "Not Found",
            "Patient does not exist"
        )

    doctor, error = get_remote_resource(
        f"{PATIENT_SERVICE_URL}/api/v1/doctors/{data['doctorId']}"
    )

    if error == "unavailable":
        return None, problem(
            503,
            "Service Unavailable",
            "Patient service is unavailable"
        )

    if error == "not_found":
        return None, problem(
            404,
            "Not Found",
            "Doctor does not exist"
        )

    medicine, error = get_remote_resource(
        f"{MEDICINE_SERVICE_URL}/api/v1/medicines/{data['medicineId']}"
    )

    if error == "unavailable":
        return None, problem(
            503,
            "Service Unavailable",
            "Medicine service is unavailable"
        )

    if error == "not_found":
        return None, problem(
            404,
            "Not Found",
            "Medicine does not exist"
        )

    if medicine.get("isActive") is not True:
        return None, problem(
            409,
            "Conflict",
            "Medicine is inactive"
        )

    return None, None


# --------------------------------------------------
# Проверка входных данных
# --------------------------------------------------

def validate_prescription_data(data):
    if not isinstance(data, dict):
        return "Request body must be a JSON object"

    required = {
        "patientId",
        "doctorId",
        "medicineId",
        "dosage",
        "frequency",
        "startDate",
        "endDate"
    }

    allowed = required | {"instructions"}

    if set(data.keys()) - allowed:
        return "Request contains unsupported fields"

    if not required.issubset(data.keys()):
        return "Some required fields are missing"

    for field in ("patientId", "doctorId", "medicineId"):
        value = data[field]

        if type(value) is not int or value < 1:
            return f"{field} must be a positive integer"

    for field in ("dosage", "frequency"):
        if not isinstance(data[field], str) or not data[field].strip():
            return f"{field} must be a non-empty string"

    if "instructions" in data and data["instructions"] is not None:
        if not isinstance(data["instructions"], str):
            return "instructions must be a string"

    try:
        start_date = date.fromisoformat(data["startDate"])
        end_date = date.fromisoformat(data["endDate"])
    except (ValueError, TypeError):
        return "Dates must use YYYY-MM-DD format"

    if end_date < start_date:
        return "endDate cannot be earlier than startDate"

    return None


# --------------------------------------------------
# Преобразование записи в API-модель
# --------------------------------------------------

def serialize_prescription(row):
    result = {
        "prescriptionId": row["prescription_id"],
        "patientId": row["patient_id"],
        "doctorId": row["doctor_id"],
        "medicineId": row["medicine_id"],
        "dosage": row["dosage"],
        "frequency": row["frequency"],
        "startDate": row["start_date"].isoformat(),
        "endDate": row["end_date"].isoformat(),
        "status": row["status"],
        "createdAt": row["created_at"].isoformat(),
        "updatedAt": row["updated_at"].isoformat()
    }

    if row["instructions"] is not None:
        result["instructions"] = row["instructions"]

    return result


# --------------------------------------------------
# Outbox и публикация событий
# --------------------------------------------------

def save_event(cur, event_type, prescription):
    event_id = str(uuid.uuid4())
    correlation_id = request.headers.get(
        "X-Correlation-ID",
        str(uuid.uuid4())
    )

    event = {
        "eventId": event_id,
        "correlationId": correlation_id,
        "eventType": event_type,
        "schemaVersion": 1,
        "occurredAt": datetime.now(timezone.utc).isoformat(),
        "payload": {
            "prescriptionId": prescription["prescriptionId"],
            "patientId": prescription["patientId"],
            "doctorId": prescription["doctorId"],
            "medicineId": prescription["medicineId"],
            "dosage": prescription["dosage"],
            "frequency": prescription["frequency"],
            "startDate": prescription["startDate"],
            "endDate": prescription["endDate"],
            "instructions": prescription.get("instructions"),
            "status": prescription["status"]
        }
    }

    cur.execute("""
        INSERT INTO outbox_events (
            event_id,
            topic,
            message_key,
            event
        )
        VALUES (%s, %s, %s, %s)
    """, (
        event_id,
        "prescription.events",
        str(prescription["prescriptionId"]),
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

        for row in events:
            try:
                response = requests.post(
                    f"{BROKER_URL}/publish",
                    json={
                        "topic": row["topic"],
                        "key": row["message_key"],
                        "event": row["event"]
                    },
                    timeout=5
                )

                if response.status_code not in (200, 202):
                    logging.error(
                        "Broker rejected event %s: %s",
                        row["event_id"],
                        response.text
                    )
                    continue

                with get_connection() as conn:
                    with conn.cursor() as cur:
                        cur.execute("""
                            UPDATE outbox_events
                            SET published_at = CURRENT_TIMESTAMP
                            WHERE event_id = %s
                              AND published_at IS NULL
                        """, (row["event_id"],))

                logging.info(
                    "Published event %s",
                    row["event_id"]
                )

            except requests.RequestException as error:
                logging.error(
                    "Failed to publish event %s: %s",
                    row["event_id"],
                    error
                )

    except psycopg2.Error:
        logging.exception("Failed to dispatch outbox")


# --------------------------------------------------
# POST /api/v1/prescriptions
# Создание назначения
# --------------------------------------------------

@app.route("/api/v1/prescriptions", methods=["POST"])
def create_prescription():
    data = request.get_json(silent=True)

    error = validate_prescription_data(data)

    if error:
        return problem(400, "Bad Request", error)

    idempotency_key = request.headers.get("Idempotency-Key")

    if not idempotency_key:
        return problem(
            400,
            "Bad Request",
            "Idempotency-Key header is required"
        )

    request_hash = hashlib.sha256(
        json.dumps(data, sort_keys=True).encode()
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

            _, dependency_error = validate_dependencies(data)

            if dependency_error:
                return dependency_error

            cur.execute("""
                INSERT INTO prescriptions (
                    patient_id,
                    doctor_id,
                    medicine_id,
                    dosage,
                    frequency,
                    start_date,
                    end_date,
                    instructions
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING *
            """, (
                data["patientId"],
                data["doctorId"],
                data["medicineId"],
                data["dosage"],
                data["frequency"],
                data["startDate"],
                data["endDate"],
                data.get("instructions")
            ))

            prescription = serialize_prescription(cur.fetchone())

            save_event(cur, "PrescriptionCreated", prescription)

            cur.execute("""
                INSERT INTO idempotency_records (
                    idempotency_key,
                    request_hash,
                    response_body,
                    status_code
                )
                VALUES (%s, %s, %s, %s)
            """, (
                idempotency_key,
                request_hash,
                Json(prescription),
                201
            ))

    dispatch_outbox()

    logging.info(
        "Prescription created: %s",
        prescription["prescriptionId"]
    )

    return jsonify(prescription), 201


# --------------------------------------------------
# GET /api/v1/prescriptions/{prescriptionId}
# Получение назначения
# --------------------------------------------------

@app.route(
    "/api/v1/prescriptions/<int:prescription_id>",
    methods=["GET"]
)
def get_prescription(prescription_id):
    with get_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT *
                FROM prescriptions
                WHERE prescription_id = %s
            """, (prescription_id,))

            row = cur.fetchone()

    if not row:
        return problem(
            404,
            "Not Found",
            "Prescription does not exist"
        )

    return jsonify(serialize_prescription(row)), 200


# --------------------------------------------------
# GET /api/v1/patients/{patientId}/prescriptions
# Список назначений пациента
# --------------------------------------------------

@app.route(
    "/api/v1/patients/<int:patient_id>/prescriptions",
    methods=["GET"]
)
def get_patient_prescriptions(patient_id):
    status = request.args.get("status")
    page = request.args.get("page", default=1, type=int)
    size = request.args.get("size", default=20, type=int)

    if page < 1:
        return problem(400, "Bad Request", "page must be at least 1")

    if size < 1 or size > 100:
        return problem(400, "Bad Request", "size must be between 1 and 100")

    if status is not None and status not in ALLOWED_STATUSES:
        return problem(400, "Bad Request", "Invalid status")

    patient, error = get_remote_resource(
        f"{PATIENT_SERVICE_URL}/api/v1/patients/{patient_id}"
    )

    if error == "unavailable":
        return problem(
            503,
            "Service Unavailable",
            "Patient service is unavailable"
        )

    if error == "not_found":
        return problem(404, "Not Found", "Patient does not exist")

    offset = (page - 1) * size

    with get_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            if status:
                cur.execute("""
                    SELECT COUNT(*) AS total
                    FROM prescriptions
                    WHERE patient_id = %s AND status = %s
                """, (patient_id, status))
                total = cur.fetchone()["total"]

                cur.execute("""
                    SELECT *
                    FROM prescriptions
                    WHERE patient_id = %s AND status = %s
                    ORDER BY prescription_id
                    LIMIT %s OFFSET %s
                """, (patient_id, status, size, offset))
            else:
                cur.execute("""
                    SELECT COUNT(*) AS total
                    FROM prescriptions
                    WHERE patient_id = %s
                """, (patient_id,))
                total = cur.fetchone()["total"]

                cur.execute("""
                    SELECT *
                    FROM prescriptions
                    WHERE patient_id = %s
                    ORDER BY prescription_id
                    LIMIT %s OFFSET %s
                """, (patient_id, size, offset))

            rows = cur.fetchall()

    return jsonify({
        "items": [serialize_prescription(row) for row in rows],
        "page": page,
        "size": size,
        "total": total
    }), 200


# --------------------------------------------------
# PUT /api/v1/prescriptions/{prescriptionId}
# Изменение назначения
# --------------------------------------------------

@app.route(
    "/api/v1/prescriptions/<int:prescription_id>",
    methods=["PUT"]
)
def update_prescription(prescription_id):
    data = request.get_json(silent=True)

    error = validate_prescription_data(data)

    if error:
        return problem(400, "Bad Request", error)

    _, dependency_error = validate_dependencies(data)

    if dependency_error:
        return dependency_error

    with get_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT *
                FROM prescriptions
                WHERE prescription_id = %s
                FOR UPDATE
            """, (prescription_id,))

            existing = cur.fetchone()

            if not existing:
                return problem(
                    404,
                    "Not Found",
                    "Prescription does not exist"
                )

            if existing["status"] != "active":
                return problem(
                    409,
                    "Conflict",
                    "Only active prescriptions can be updated"
                )

            cur.execute("""
                UPDATE prescriptions
                SET
                    patient_id = %s,
                    doctor_id = %s,
                    medicine_id = %s,
                    dosage = %s,
                    frequency = %s,
                    start_date = %s,
                    end_date = %s,
                    instructions = %s,
                    updated_at = CURRENT_TIMESTAMP
                WHERE prescription_id = %s
                RETURNING *
            """, (
                data["patientId"],
                data["doctorId"],
                data["medicineId"],
                data["dosage"],
                data["frequency"],
                data["startDate"],
                data["endDate"],
                data.get("instructions"),
                prescription_id
            ))

            prescription = serialize_prescription(cur.fetchone())

            save_event(cur, "PrescriptionUpdated", prescription)

    dispatch_outbox()

    logging.info(
        "Prescription updated: %s",
        prescription_id
    )

    return jsonify(prescription), 200


# --------------------------------------------------
# POST /api/v1/prescriptions/{prescriptionId}/cancel
# Отмена назначения
# --------------------------------------------------

@app.route(
    "/api/v1/prescriptions/<int:prescription_id>/cancel",
    methods=["POST"]
)
def cancel_prescription(prescription_id):
    with get_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT *
                FROM prescriptions
                WHERE prescription_id = %s
                FOR UPDATE
            """, (prescription_id,))

            existing = cur.fetchone()

            if not existing:
                return problem(
                    404,
                    "Not Found",
                    "Prescription does not exist"
                )

            if existing["status"] != "active":
                return problem(
                    409,
                    "Conflict",
                    "Prescription is not active"
                )

            cur.execute("""
                UPDATE prescriptions
                SET
                    status = 'cancelled',
                    updated_at = CURRENT_TIMESTAMP
                WHERE prescription_id = %s
                RETURNING *
            """, (prescription_id,))

            prescription = serialize_prescription(cur.fetchone())

            save_event(cur, "PrescriptionCancelled", prescription)

    dispatch_outbox()

    logging.info(
        "Prescription cancelled: %s",
        prescription_id
    )

    return jsonify(prescription), 200


# --------------------------------------------------
# Запуск приложения
# --------------------------------------------------

if __name__ == "__main__":
    init_database()
    dispatch_outbox()

    logging.info("Starting Prescription Service")

    app.run(
        host="0.0.0.0",
        port=5000,
        debug=False
    )
