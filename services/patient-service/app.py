
import os
import re
import json
import uuid
import hashlib
from datetime import date, datetime, timezone

import psycopg2
import requests

from flask import Flask, jsonify, request
from psycopg2.extras import RealDictCursor, Json


app = Flask(__name__)

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:postgres@localhost:5432/medical_registry_db"
)

BROKER_URL = os.getenv(
    "BROKER_URL",
    "http://localhost:5000"
)

PHONE_PATTERN = re.compile(r"^\+?[0-9()\-\s]{7,32}$")
EMAIL_PATTERN = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


# ---------------------------------------------------------
# Работа с базой данных
# ---------------------------------------------------------

def get_connection():
    return psycopg2.connect(DATABASE_URL)


def init_internal_tables():
    """
    Создаёт технические таблицы сервиса.
    Они не являются публичными бизнес-сущностями API.
    """

    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS idempotency_records (
                    idempotency_key VARCHAR(255) PRIMARY KEY,
                    request_hash VARCHAR(64) NOT NULL,
                    response_body JSONB NOT NULL,
                    response_status INTEGER NOT NULL
                )
            """)

            cursor.execute("""
                CREATE TABLE IF NOT EXISTS outbox_events (
                    event_id UUID PRIMARY KEY,
                    topic VARCHAR(100) NOT NULL,
                    event_key VARCHAR(100) NOT NULL,
                    event_body JSONB NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    published_at TIMESTAMPTZ
                )
            """)


def get_patient_data(row):
    return {
        "patientId": row["patient_id"],
        "fullName": row["full_name"],
        "birthDate": row["birth_date"].isoformat(),
        "contacts": {
            "phone": row["phone"],
            "email": row["email"]
        },
        "doctorId": row["doctor_id"]
    }


def get_doctor_data(row):
    return {
        "doctorId": row["doctor_id"],
        "fullName": row["full_name"],
        "specialization": row["specialization"],
        "contacts": {
            "phone": row["phone"],
            "email": row["email"]
        }
    }


def get_patient_by_id(cursor, patient_id):
    cursor.execute("""
        SELECT
            patient_id,
            full_name,
            birth_date,
            phone,
            email,
            doctor_id
        FROM patients
        WHERE patient_id = %s
    """, (patient_id,))

    return cursor.fetchone()


def get_doctor_by_id(cursor, doctor_id):
    cursor.execute("""
        SELECT
            doctor_id,
            full_name,
            specialization,
            phone,
            email
        FROM doctors
        WHERE doctor_id = %s
    """, (doctor_id,))

    return cursor.fetchone()


# ---------------------------------------------------------
# Формирование ошибок
# ---------------------------------------------------------

def error_response(status, title, detail):
    response = {
        "type": "about:blank",
        "title": title,
        "status": status,
        "detail": detail,
        "instance": request.path
    }

    return jsonify(response), status


@app.errorhandler(404)
def handle_not_found(error):
    return error_response(
        404,
        "Not Found",
        "Запрашиваемый ресурс не найден"
    )


@app.errorhandler(405)
def handle_method_not_allowed(error):
    return error_response(
        405,
        "Method Not Allowed",
        "Данный HTTP-метод не поддерживается"
    )


@app.errorhandler(500)
def handle_internal_error(error):
    return error_response(
        500,
        "Internal Server Error",
        "Внутренняя ошибка сервера"
    )


# ---------------------------------------------------------
# Проверка входных данных
# ---------------------------------------------------------

def validate_patient_data(data):
    if not isinstance(data, dict):
        return None, "Тело запроса должно быть JSON-объектом"

    required_fields = {
        "fullName",
        "birthDate",
        "contacts",
        "doctorId"
    }

    if set(data.keys()) != required_fields:
        return None, (
            "Запрос должен содержать только поля: "
            "fullName, birthDate, contacts, doctorId"
        )

    full_name = data["fullName"]

    if not isinstance(full_name, str) or not full_name.strip():
        return None, "Поле fullName должно быть непустой строкой"

    birth_date = data["birthDate"]

    if not isinstance(birth_date, str):
        return None, "Поле birthDate должно быть строкой формата YYYY-MM-DD"

    try:
        parsed_date = date.fromisoformat(birth_date)
    except ValueError:
        return None, "Некорректная дата рождения. Используйте YYYY-MM-DD"

    if parsed_date.isoformat() != birth_date:
        return None, "Дата рождения должна иметь формат YYYY-MM-DD"

    contacts = data["contacts"]

    if not isinstance(contacts, dict):
        return None, "Поле contacts должно быть JSON-объектом"

    if not set(contacts.keys()).issubset({"phone", "email"}):
        return None, "contacts может содержать только phone и email"

    phone = contacts.get("phone")

    if not isinstance(phone, str) or not PHONE_PATTERN.fullmatch(phone):
        return None, "Некорректный номер телефона"

    email = contacts.get("email")

    if email is not None:
        if not isinstance(email, str) or not EMAIL_PATTERN.fullmatch(email):
            return None, "Некорректный адрес электронной почты"

    doctor_id = data["doctorId"]

    if doctor_id is not None:
        if isinstance(doctor_id, bool) or not isinstance(doctor_id, int):
            return None, "Поле doctorId должно быть целым числом или null"

        if doctor_id < 1:
            return None, "Поле doctorId должно быть положительным числом"

    normalized_data = {
        "fullName": full_name.strip(),
        "birthDate": birth_date,
        "phone": phone,
        "email": email,
        "doctorId": doctor_id
    }

    return normalized_data, None


# ---------------------------------------------------------
# Outbox: публикация событий
# ---------------------------------------------------------

def add_outbox_event(cursor, event_type, payload, entity_id):
    event_id = str(uuid.uuid4())
    correlation_id = str(uuid.uuid4())

    event = {
        "eventId": event_id,
        "correlationId": correlation_id,
        "eventType": event_type,
        "schemaVersion": 1,
        "occurredAt": datetime.now(timezone.utc).isoformat(),
        "payload": payload
    }

    cursor.execute("""
        INSERT INTO outbox_events (
            event_id,
            topic,
            event_key,
            event_body
        )
        VALUES (%s, %s, %s, %s)
    """, (
        event_id,
        "patient.events",
        str(entity_id),
        Json(event)
    ))


def dispatch_outbox():
    """
    Пытается отправить накопленные события брокеру.
    Если брокер недоступен, события остаются в Outbox.
    """

    try:
        with get_connection() as connection:
            with connection.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute("""
                    SELECT
                        event_id,
                        topic,
                        event_key,
                        event_body
                    FROM outbox_events
                    WHERE published_at IS NULL
                    ORDER BY created_at
                    LIMIT 50
                """)

                events = cursor.fetchall()

                for event in events:
                    try:
                        response = requests.post(
                            f"{BROKER_URL}/publish",
                            json={
                                "topic": event["topic"],
                                "key": event["event_key"],
                                "event": event["event_body"]
                            },
                            timeout=3
                        )

                        if response.status_code in (200, 202):
                            cursor.execute("""
                                UPDATE outbox_events
                                SET published_at = NOW()
                                WHERE event_id = %s
                            """, (event["event_id"],))

                    except requests.RequestException:
                        # Событие останется в Outbox.
                        continue

    except psycopg2.Error:
        app.logger.exception("Не удалось обработать Outbox")


# ---------------------------------------------------------
# POST /api/v1/patients
# Регистрация пациента
# ---------------------------------------------------------

@app.route("/api/v1/patients", methods=["POST"])
def create_patient():
    idempotency_key = request.headers.get("Idempotency-Key")

    if not idempotency_key:
        return error_response(
            400,
            "Bad Request",
            "Необходимо передать заголовок Idempotency-Key"
        )

    if len(idempotency_key) > 255:
        return error_response(
            400,
            "Bad Request",
            "Idempotency-Key не должен превышать 255 символов"
        )

    data = request.get_json(silent=True)
    patient_data, validation_error = validate_patient_data(data)

    if validation_error:
        return error_response(400, "Bad Request", validation_error)

    request_hash = hashlib.sha256(
        json.dumps(
            data,
            ensure_ascii=False,
            sort_keys=True
        ).encode("utf-8")
    ).hexdigest()

    try:
        with get_connection() as connection:
            with connection.cursor(cursor_factory=RealDictCursor) as cursor:

                # Защита от одновременной обработки одного ключа.
                cursor.execute(
                    "SELECT pg_advisory_xact_lock(hashtext(%s))",
                    (idempotency_key,)
                )

                cursor.execute("""
                    SELECT request_hash, response_body, response_status
                    FROM idempotency_records
                    WHERE idempotency_key = %s
                """, (idempotency_key,))

                existing = cursor.fetchone()

                if existing:
                    if existing["request_hash"] != request_hash:
                        return error_response(
                            409,
                            "Conflict",
                            "Этот Idempotency-Key уже использован с другим запросом"
                        )

                    return jsonify(existing["response_body"]), existing["response_status"]

                if patient_data["doctorId"] is not None:
                    doctor = get_doctor_by_id(
                        cursor,
                        patient_data["doctorId"]
                    )

                    if not doctor:
                        return error_response(
                            404,
                            "Not Found",
                            "Указанный врач не найден"
                        )

                cursor.execute("""
                    INSERT INTO patients (
                        full_name,
                        birth_date,
                        phone,
                        email,
                        doctor_id
                    )
                    VALUES (%s, %s, %s, %s, %s)
                    RETURNING patient_id
                """, (
                    patient_data["fullName"],
                    patient_data["birthDate"],
                    patient_data["phone"],
                    patient_data["email"],
                    patient_data["doctorId"]
                ))

                patient_id = cursor.fetchone()["patient_id"]

                patient = {
                    "patientId": patient_id,
                    "fullName": patient_data["fullName"],
                    "birthDate": patient_data["birthDate"],
                    "contacts": {
                        "phone": patient_data["phone"],
                        "email": patient_data["email"]
                    },
                    "doctorId": patient_data["doctorId"]
                }

                add_outbox_event(
                    cursor,
                    "PatientRegistered",
                    {
                        "patientId": patient_id,
                        "fullName": patient_data["fullName"],
                        "doctorId": patient_data["doctorId"]
                    },
                    patient_id
                )

                cursor.execute("""
                    INSERT INTO idempotency_records (
                        idempotency_key,
                        request_hash,
                        response_body,
                        response_status
                    )
                    VALUES (%s, %s, %s, %s)
                """, (
                    idempotency_key,
                    request_hash,
                    Json(patient),
                    201
                ))

        dispatch_outbox()

        return jsonify(patient), 201

    except psycopg2.Error:
        app.logger.exception("Ошибка при регистрации пациента")

        return error_response(
            500,
            "Internal Server Error",
            "Не удалось зарегистрировать пациента"
        )


# ---------------------------------------------------------
# GET /api/v1/patients/{patientId}
# Получение пациента
# ---------------------------------------------------------

@app.route("/api/v1/patients/<int:patient_id>", methods=["GET"])
def get_patient(patient_id):
    try:
        with get_connection() as connection:
            with connection.cursor(cursor_factory=RealDictCursor) as cursor:
                row = get_patient_by_id(cursor, patient_id)

                if not row:
                    return error_response(
                        404,
                        "Not Found",
                        "Пациент не найден"
                    )

                patient = get_patient_data(row)

        return jsonify(patient), 200

    except psycopg2.Error:
        app.logger.exception("Ошибка при получении пациента")

        return error_response(
            500,
            "Internal Server Error",
            "Не удалось получить сведения о пациенте"
        )


# ---------------------------------------------------------
# PUT /api/v1/patients/{patientId}
# Обновление пациента
# ---------------------------------------------------------

@app.route("/api/v1/patients/<int:patient_id>", methods=["PUT"])
def update_patient(patient_id):
    data = request.get_json(silent=True)
    patient_data, validation_error = validate_patient_data(data)

    if validation_error:
        return error_response(400, "Bad Request", validation_error)

    try:
        with get_connection() as connection:
            with connection.cursor(cursor_factory=RealDictCursor) as cursor:

                if patient_data["doctorId"] is not None:
                    doctor = get_doctor_by_id(
                        cursor,
                        patient_data["doctorId"]
                    )

                    if not doctor:
                        return error_response(
                            404,
                            "Not Found",
                            "Указанный врач не найден"
                        )

                cursor.execute("""
                    UPDATE patients
                    SET
                        full_name = %s,
                        birth_date = %s,
                        phone = %s,
                        email = %s,
                        doctor_id = %s
                    WHERE patient_id = %s
                """, (
                    patient_data["fullName"],
                    patient_data["birthDate"],
                    patient_data["phone"],
                    patient_data["email"],
                    patient_data["doctorId"],
                    patient_id
                ))

                if cursor.rowcount == 0:
                    return error_response(
                        404,
                        "Not Found",
                        "Пациент не найден"
                    )

                patient = {
                    "patientId": patient_id,
                    "fullName": patient_data["fullName"],
                    "birthDate": patient_data["birthDate"],
                    "contacts": {
                        "phone": patient_data["phone"],
                        "email": patient_data["email"]
                    },
                    "doctorId": patient_data["doctorId"]
                }

                add_outbox_event(
                    cursor,
                    "PatientUpdated",
                    {
                        "patientId": patient_id,
                        "fullName": patient_data["fullName"],
                        "doctorId": patient_data["doctorId"]
                    },
                    patient_id
                )

        dispatch_outbox()

        return jsonify(patient), 200

    except psycopg2.Error:
        app.logger.exception("Ошибка при обновлении пациента")

        return error_response(
            500,
            "Internal Server Error",
            "Не удалось обновить сведения о пациенте"
        )


# ---------------------------------------------------------
# GET /api/v1/doctors/{doctorId}
# Получение врача
# ---------------------------------------------------------

@app.route("/api/v1/doctors/<int:doctor_id>", methods=["GET"])
def get_doctor(doctor_id):
    try:
        with get_connection() as connection:
            with connection.cursor(cursor_factory=RealDictCursor) as cursor:
                row = get_doctor_by_id(cursor, doctor_id)

                if not row:
                    return error_response(
                        404,
                        "Not Found",
                        "Врач не найден"
                    )

                doctor = get_doctor_data(row)

        return jsonify(doctor), 200

    except psycopg2.Error:
        app.logger.exception("Ошибка при получении врача")

        return error_response(
            500,
            "Internal Server Error",
            "Не удалось получить сведения о враче"
        )


# ---------------------------------------------------------
# GET /api/v1/doctors/{doctorId}/patients
# Получение пациентов врача с пагинацией
# ---------------------------------------------------------

@app.route(
    "/api/v1/doctors/<int:doctor_id>/patients",
    methods=["GET"]
)
def get_doctor_patients(doctor_id):
    try:
        page = request.args.get("page", default=1, type=int)
        size = request.args.get("size", default=20, type=int)

        if page < 1:
            return error_response(
                400,
                "Bad Request",
                "Параметр page должен быть не меньше 1"
            )

        if size < 1 or size > 100:
            return error_response(
                400,
                "Bad Request",
                "Параметр size должен находиться в диапазоне от 1 до 100"
            )

        offset = (page - 1) * size

        with get_connection() as connection:
            with connection.cursor(cursor_factory=RealDictCursor) as cursor:

                doctor = get_doctor_by_id(cursor, doctor_id)

                if not doctor:
                    return error_response(
                        404,
                        "Not Found",
                        "Врач не найден"
                    )

                cursor.execute("""
                    SELECT COUNT(*) AS total
                    FROM patients
                    WHERE doctor_id = %s
                """, (doctor_id,))

                total = cursor.fetchone()["total"]

                cursor.execute("""
                    SELECT
                        patient_id,
                        full_name,
                        birth_date,
                        phone,
                        email,
                        doctor_id
                    FROM patients
                    WHERE doctor_id = %s
                    ORDER BY patient_id
                    LIMIT %s OFFSET %s
                """, (doctor_id, size, offset))

                rows = cursor.fetchall()

                patients = [
                    get_patient_data(row)
                    for row in rows
                ]

        result = {
            "items": patients,
            "page": page,
            "size": size,
            "total": total
        }

        return jsonify(result), 200

    except psycopg2.Error:
        app.logger.exception("Ошибка при получении пациентов врача")

        return error_response(
            500,
            "Internal Server Error",
            "Не удалось получить список пациентов врача"
        )


# ---------------------------------------------------------
# Запуск сервиса
# ---------------------------------------------------------

if __name__ == "__main__":
    init_internal_tables()

    # При запуске пытаемся отправить ранее сохранённые события.
    dispatch_outbox()

    app.run(
        host="0.0.0.0",
        port=5000,
        debug=False
    )
