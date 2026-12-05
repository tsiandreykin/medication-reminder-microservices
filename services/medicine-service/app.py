
import os
import json
import uuid
import hashlib
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import RealDictCursor, Json
import requests

from flask import Flask, request, jsonify


app = Flask(__name__)

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:postgres@localhost:5432/medicine_db"
)

BROKER_URL = os.getenv(
    "BROKER_URL",
    "http://localhost:5000"
)

BROKER_PUBLISH_URL = f"{BROKER_URL.rstrip('/')}/publish"

TOPIC = "medicine.events"

ALLOWED_FIELDS = {
    "name",
    "manufacturer",
    "description",
    "dosageForm",
    "activeSubstance",
    "isActive"
}


# Подключение к базе данных
def get_connection():
    return psycopg2.connect(DATABASE_URL)


# Создание таблиц при запуске
def init_database():
    with open("init.sql", "r", encoding="utf-8") as sql_file:
        sql = sql_file.read()

    connection = get_connection()

    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(sql)
    finally:
        connection.close()


# Единый формат ошибок
def error_response(status, title, detail):
    body = {
        "type": "about:blank",
        "title": title,
        "status": status,
        "detail": detail,
        "instance": request.path
    }

    return jsonify(body), status


@app.errorhandler(404)
def handle_404(error):
    return error_response(
        404,
        "Not Found",
        "Запрашиваемый ресурс не найден"
    )


@app.errorhandler(405)
def handle_405(error):
    return error_response(
        405,
        "Method Not Allowed",
        "Метод не поддерживается"
    )


@app.errorhandler(500)
def handle_500(error):
    return error_response(
        500,
        "Internal Server Error",
        "Внутренняя ошибка сервера"
    )


# Проверка данных препарата
def validate_medicine_data(data):
    if not isinstance(data, dict):
        return None, "Тело запроса должно быть JSON-объектом"

    unknown_fields = set(data.keys()) - ALLOWED_FIELDS

    if unknown_fields:
        return None, (
            "Запрос содержит неизвестные поля: "
            + ", ".join(sorted(unknown_fields))
        )

    missing_fields = ALLOWED_FIELDS - set(data.keys())

    if missing_fields:
        return None, (
            "Отсутствуют обязательные поля: "
            + ", ".join(sorted(missing_fields))
        )

    result = {}

    string_fields = [
        "name",
        "manufacturer",
        "description",
        "dosageForm",
        "activeSubstance"
    ]

    for field in string_fields:
        value = data.get(field)

        if not isinstance(value, str) or not value.strip():
            return None, f"Поле {field} должно быть непустой строкой"

        result[field] = value.strip()

    if not isinstance(data.get("isActive"), bool):
        return None, "Поле isActive должно иметь логический тип"

    result["isActive"] = data["isActive"]

    return result, None


# Преобразование записи БД в JSON
def medicine_to_dict(row):
    result = {
        "medicineId": row["medicine_id"],
        "name": row["name"],
        "manufacturer": row["manufacturer"],
        "description": row["description"],
        "dosageForm": row["dosage_form"],
        "isActive": row["is_active"]
    }

    # У старых препаратов активное вещество может отсутствовать.
    # В этом случае поле не включается в ответ.
    if row["active_substance"] is not None:
        result["activeSubstance"] = row["active_substance"]

    return result


# Добавление события в Outbox
def add_outbox_event(cursor, event_type, medicine_id, payload):
    event_id = str(uuid.uuid4())

    correlation_id = (
        request.headers.get("X-Correlation-ID")
        or str(uuid.uuid4())
    )

    event = {
        "eventId": event_id,
        "correlationId": correlation_id,
        "eventType": event_type,
        "schemaVersion": 1,
        "occurredAt": datetime.now(timezone.utc).isoformat(),
        "payload": payload
    }

    cursor.execute(
        """
        INSERT INTO outbox_events
            (event_id, topic, message_key, event_body)
        VALUES (%s, %s, %s, %s)
        """,
        (
            event_id,
            TOPIC,
            str(medicine_id),
            Json(event)
        )
    )


# Отправка событий из Outbox в брокер
def dispatch_outbox():
    connection = get_connection()

    try:
        with connection:
            with connection.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute(
                    """
                    SELECT event_id, topic, message_key, event_body
                    FROM outbox_events
                    WHERE published_at IS NULL
                    ORDER BY created_at
                    LIMIT 100
                    """
                )

                events = cursor.fetchall()

        for event in events:
            try:
                response = requests.post(
                    BROKER_PUBLISH_URL,
                    json={
                        "topic": event["topic"],
                        "key": event["message_key"],
                        "event": event["event_body"]
                    },
                    timeout=3
                )

                if response.status_code in (200, 202):
                    update_connection = get_connection()

                    try:
                        with update_connection:
                            with update_connection.cursor() as cursor:
                                cursor.execute(
                                    """
                                    UPDATE outbox_events
                                    SET published_at = NOW()
                                    WHERE event_id = %s
                                      AND published_at IS NULL
                                    """,
                                    (event["event_id"],)
                                )
                    finally:
                        update_connection.close()

                else:
                    app.logger.error(
                        "Broker returned %s for event %s: %s",
                        response.status_code,
                        event["event_id"],
                        response.text
                    )

            except requests.RequestException as error:
                app.logger.error(
                    "Could not publish event %s: %s",
                    event["event_id"],
                    error
                )

    finally:
        connection.close()


# Проверка параметров пагинации
def parse_positive_int(value, default, parameter_name, maximum=None):
    if value is None:
        return default, None

    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None, (
            f"Параметр {parameter_name} должен быть целым числом"
        )

    if parsed < 1:
        return None, (
            f"Параметр {parameter_name} должен быть не меньше 1"
        )

    if maximum is not None and parsed > maximum:
        return None, (
            f"Параметр {parameter_name} не должен превышать {maximum}"
        )

    return parsed, None


# Проверка логического параметра
def parse_boolean(value, parameter_name):
    if value is None:
        return None, None

    normalized = value.lower()

    if normalized == "true":
        return True, None

    if normalized == "false":
        return False, None

    return None, (
        f"Параметр {parameter_name} должен быть true или false"
    )


# POST /api/v1/medicines
# Создание препарата
@app.route("/api/v1/medicines", methods=["POST"])
def create_medicine():
    idempotency_key = request.headers.get("Idempotency-Key")

    if not idempotency_key:
        return error_response(
            400,
            "Bad Request",
            "Обязательный заголовок Idempotency-Key не передан"
        )

    data, validation_error = validate_medicine_data(
        request.get_json(silent=True)
    )

    if validation_error:
        return error_response(
            400,
            "Bad Request",
            validation_error
        )

    request_hash = hashlib.sha256(
        json.dumps(
            data,
            sort_keys=True,
            ensure_ascii=False
        ).encode("utf-8")
    ).hexdigest()

    connection = get_connection()

    try:
        with connection:
            with connection.cursor(cursor_factory=RealDictCursor) as cursor:

                # Блокировка запросов с одинаковым ключом
                cursor.execute(
                    "SELECT pg_advisory_xact_lock(hashtext(%s))",
                    (idempotency_key,)
                )

                cursor.execute(
                    """
                    SELECT request_hash, response_status, response_body
                    FROM idempotency_records
                    WHERE idempotency_key = %s
                    """,
                    (idempotency_key,)
                )

                previous = cursor.fetchone()

                if previous:
                    if previous["request_hash"] != request_hash:
                        return error_response(
                            409,
                            "Conflict",
                            "Этот Idempotency-Key уже использован с другим телом запроса"
                        )

                    return (
                        jsonify(previous["response_body"]),
                        previous["response_status"]
                    )

                cursor.execute(
                    """
                    INSERT INTO medicines
                        (
                            name,
                            manufacturer,
                            description,
                            dosage_form,
                            active_substance,
                            is_active
                        )
                    VALUES (%s, %s, %s, %s, %s, %s)
                    RETURNING *
                    """,
                    (
                        data["name"],
                        data["manufacturer"],
                        data["description"],
                        data["dosageForm"],
                        data["activeSubstance"],
                        data["isActive"]
                    )
                )

                medicine = medicine_to_dict(cursor.fetchone())

                # Событие создания препарата
                add_outbox_event(
                    cursor,
                    "MedicineCreated",
                    medicine["medicineId"],
                    {
                        "medicineId": medicine["medicineId"],
                        "name": data["name"],
                        "manufacturer": data["manufacturer"],
                        "description": data["description"],
                        "dosageForm": data["dosageForm"],
                        "activeSubstance": data["activeSubstance"],
                        "isActive": data["isActive"]
                    }
                )

                # Сохранение результата для идемпотентности
                cursor.execute(
                    """
                    INSERT INTO idempotency_records
                        (
                            idempotency_key,
                            request_hash,
                            response_status,
                            response_body
                        )
                    VALUES (%s, %s, %s, %s)
                    """,
                    (
                        idempotency_key,
                        request_hash,
                        201,
                        Json(medicine)
                    )
                )

        dispatch_outbox()

        return jsonify(medicine), 201

    finally:
        connection.close()


# GET /api/v1/medicines
# Получение списка препаратов
@app.route("/api/v1/medicines", methods=["GET"])
def get_medicines():
    page, error = parse_positive_int(
        request.args.get("page"),
        1,
        "page"
    )

    if error:
        return error_response(400, "Bad Request", error)

    size, error = parse_positive_int(
        request.args.get("size"),
        20,
        "size",
        100
    )

    if error:
        return error_response(400, "Bad Request", error)

    is_active, error = parse_boolean(
        request.args.get("isActive"),
        "isActive"
    )

    if error:
        return error_response(400, "Bad Request", error)

    conditions = []
    values = []

    filters = [
        ("name", "name"),
        ("manufacturer", "manufacturer"),
        ("activeSubstance", "active_substance")
    ]

    for parameter, column in filters:
        value = request.args.get(parameter)

        if value is not None and value.strip():
            conditions.append(f"{column} ILIKE %s")
            values.append(f"%{value.strip()}%")

    if is_active is not None:
        conditions.append("is_active = %s")
        values.append(is_active)

    where_clause = ""

    if conditions:
        where_clause = " WHERE " + " AND ".join(conditions)

    offset = (page - 1) * size

    connection = get_connection()

    try:
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:

            # Общее количество записей
            cursor.execute(
                f"""
                SELECT COUNT(*) AS total
                FROM medicines
                {where_clause}
                """,
                values
            )

            total = cursor.fetchone()["total"]

            # Получение страницы
            cursor.execute(
                f"""
                SELECT *
                FROM medicines
                {where_clause}
                ORDER BY medicine_id
                LIMIT %s OFFSET %s
                """,
                values + [size, offset]
            )

            rows = cursor.fetchall()

            result = {
                "items": [
                    medicine_to_dict(row)
                    for row in rows
                ],
                "page": page,
                "size": size,
                "total": total
            }

        return jsonify(result), 200

    finally:
        connection.close()


# GET /api/v1/medicines/{medicineId}
# Получение одного препарата
@app.route("/api/v1/medicines/<int:medicine_id>", methods=["GET"])
def get_medicine(medicine_id):
    if medicine_id < 1:
        return error_response(
            400,
            "Bad Request",
            "medicineId должен быть не меньше 1"
        )

    connection = get_connection()

    try:
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(
                """
                SELECT *
                FROM medicines
                WHERE medicine_id = %s
                """,
                (medicine_id,)
            )

            row = cursor.fetchone()

        if not row:
            return error_response(
                404,
                "Not Found",
                "Препарат не найден"
            )

        return jsonify(medicine_to_dict(row)), 200

    finally:
        connection.close()


# PUT /api/v1/medicines/{medicineId}
# Обновление препарата
@app.route("/api/v1/medicines/<int:medicine_id>", methods=["PUT"])
def update_medicine(medicine_id):
    if medicine_id < 1:
        return error_response(
            400,
            "Bad Request",
            "medicineId должен быть не меньше 1"
        )

    data, validation_error = validate_medicine_data(
        request.get_json(silent=True)
    )

    if validation_error:
        return error_response(
            400,
            "Bad Request",
            validation_error
        )

    connection = get_connection()

    try:
        with connection:
            with connection.cursor(cursor_factory=RealDictCursor) as cursor:

                cursor.execute(
                    """
                    SELECT *
                    FROM medicines
                    WHERE medicine_id = %s
                    FOR UPDATE
                    """,
                    (medicine_id,)
                )

                old_row = cursor.fetchone()

                if not old_row:
                    return error_response(
                        404,
                        "Not Found",
                        "Препарат не найден"
                    )

                cursor.execute(
                    """
                    UPDATE medicines
                    SET
                        name = %s,
                        manufacturer = %s,
                        description = %s,
                        dosage_form = %s,
                        active_substance = %s,
                        is_active = %s
                    WHERE medicine_id = %s
                    RETURNING *
                    """,
                    (
                        data["name"],
                        data["manufacturer"],
                        data["description"],
                        data["dosageForm"],
                        data["activeSubstance"],
                        data["isActive"],
                        medicine_id
                    )
                )

                medicine = medicine_to_dict(cursor.fetchone())

                payload = {
                    "medicineId": medicine_id,
                    "name": data["name"],
                    "manufacturer": data["manufacturer"],
                    "description": data["description"],
                    "dosageForm": data["dosageForm"],
                    "activeSubstance": data["activeSubstance"],
                    "isActive": data["isActive"]
                }

                # Если препарат деактивирован,
                # публикуем MedicineDeactivated.
                if old_row["is_active"] and not data["isActive"]:
                    add_outbox_event(
                        cursor,
                        "MedicineDeactivated",
                        medicine_id,
                        {
                            "medicineId": medicine_id
                        }
                    )
                else:
                    add_outbox_event(
                        cursor,
                        "MedicineUpdated",
                        medicine_id,
                        payload
                    )

        dispatch_outbox()

        return jsonify(medicine), 200

    finally:
        connection.close()


if __name__ == "__main__":
    init_database()
    dispatch_outbox()

    app.run(
        host="0.0.0.0",
        port=5000
    )
