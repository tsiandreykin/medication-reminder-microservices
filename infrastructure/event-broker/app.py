
from datetime import datetime
from threading import Lock
from uuid import UUID, uuid4

from flask import Flask, jsonify, request


app = Flask(__name__)

# Топики и подписчики согласно events/events.md
TOPIC_SUBSCRIBERS = {
    "patient.events": ["report-service"],
    "medicine.events": [],
    "prescription.events": [
        "schedule-service",
        "report-service"
    ],
    "schedule.events": [
        "notification-service",
        "report-service"
    ],
    "notification.events": []
}

# Допустимые события для каждого топика
TOPIC_EVENTS = {
    "patient.events": [
        "PatientRegistered",
        "PatientUpdated",
        "DoctorRegistered"
    ],
    "medicine.events": [
        "MedicineCreated",
        "MedicineUpdated",
        "MedicineDeactivated"
    ],
    "prescription.events": [
        "PrescriptionCreated",
        "PrescriptionUpdated",
        "PrescriptionCancelled"
    ],
    "schedule.events": [
        "ScheduleGenerated",
        "ScheduleUpdated",
        "ScheduleCancelled",
        "MedicationTaken",
        "MedicationMissed"
    ],
    "notification.events": [
        "ReminderSent",
        "ReminderDeliveryFailed"
    ]
}

# Очереди сообщений и список уже опубликованных событий
messages = []
processed_event_ids = set()

# Защита общих данных при одновременных запросах
lock = Lock()


def create_error(status, title, detail):
    return jsonify({
        "type": "about:blank",
        "title": title,
        "status": status,
        "detail": detail,
        "instance": request.path
    }), status


def is_valid_uuid(value):
    try:
        UUID(str(value))
        return True
    except (ValueError, TypeError, AttributeError):
        return False


def validate_event(event):
    required_fields = [
        "eventId",
        "correlationId",
        "eventType",
        "schemaVersion",
        "occurredAt",
        "payload"
    ]

    if not isinstance(event, dict):
        return "Event must be a JSON object"

    for field in required_fields:
        if field not in event:
            return f"Missing required field: {field}"

    if not is_valid_uuid(event["eventId"]):
        return "eventId must be a valid UUID"

    if not is_valid_uuid(event["correlationId"]):
        return "correlationId must be a valid UUID"

    if not isinstance(event["eventType"], str):
        return "eventType must be a string"

    if not isinstance(event["schemaVersion"], int) or isinstance(
        event["schemaVersion"], bool
    ) or event["schemaVersion"] < 1:
        return "schemaVersion must be a positive integer"

    if not isinstance(event["payload"], dict):
        return "payload must be a JSON object"

    if not isinstance(event["occurredAt"], str):
        return "occurredAt must be a date-time string"

    try:
        datetime.fromisoformat(
            event["occurredAt"].replace("Z", "+00:00")
        )
    except ValueError:
        return "occurredAt must be a valid date-time"

    return None


@app.route("/publish", methods=["POST"])
def publish():
    data = request.get_json(silent=True)

    if not isinstance(data, dict):
        return create_error(
            400,
            "Invalid request",
            "Request body must be a JSON object"
        )

    topic = data.get("topic")
    key = data.get("key")
    event = data.get("event")

    if topic not in TOPIC_SUBSCRIBERS:
        return create_error(
            400,
            "Unknown topic",
            "The specified topic is not supported"
        )

    if not isinstance(key, (str, int)) or isinstance(key, bool):
        return create_error(
            400,
            "Invalid message key",
            "Message key must be a string or integer"
        )

    error = validate_event(event)

    if error:
        return create_error(400, "Invalid event", error)

    if event["eventType"] not in TOPIC_EVENTS[topic]:
        return create_error(
            400,
            "Event type mismatch",
            "This event type does not belong to the specified topic"
        )

    with lock:
        event_id = event["eventId"]

        # Защита от повторной публикации одного события
        if event_id in processed_event_ids:
            return jsonify({
                "status": "duplicate",
                "eventId": event_id
            }), 200

        processed_event_ids.add(event_id)

        # Создаём отдельную доставку для каждого подписчика
        for subscriber in TOPIC_SUBSCRIBERS[topic]:
            messages.append({
                "messageId": str(uuid4()),
                "topic": topic,
                "key": str(key),
                "subscriber": subscriber,
                "event": event,
                "acknowledged": False,
                "deliveryCount": 0
            })

    return jsonify({
        "status": "published",
        "eventId": event["eventId"],
        "topic": topic,
        "subscribers": TOPIC_SUBSCRIBERS[topic]
    }), 202


@app.route("/consume/<subscriber>", methods=["GET"])
def consume(subscriber):
    all_subscribers = {
        name
        for subscribers in TOPIC_SUBSCRIBERS.values()
        for name in subscribers
    }

    if subscriber not in all_subscribers:
        return create_error(
            404,
            "Unknown subscriber",
            "The specified subscriber is not registered"
        )

    topic = request.args.get("topic")
    limit_value = request.args.get("limit", "10")

    try:
        limit = int(limit_value)
        if limit < 1 or limit > 100:
            raise ValueError
    except ValueError:
        return create_error(
            400,
            "Invalid limit",
            "Limit must be an integer from 1 to 100"
        )

    if topic is not None:
        if topic not in TOPIC_SUBSCRIBERS:
            return create_error(
                400,
                "Unknown topic",
                "The specified topic is not supported"
            )

        if subscriber not in TOPIC_SUBSCRIBERS[topic]:
            return create_error(
                403,
                "Subscription not found",
                "The subscriber is not subscribed to this topic"
            )

    with lock:
        result = []

        for message in messages:
            if message["subscriber"] != subscriber:
                continue

            if message["acknowledged"]:
                continue

            if topic is not None and message["topic"] != topic:
                continue

            message["deliveryCount"] += 1

            result.append({
                "messageId": message["messageId"],
                "topic": message["topic"],
                "key": message["key"],
                "deliveryCount": message["deliveryCount"],
                "event": message["event"]
            })

            if len(result) >= limit:
                break

    return jsonify({
        "subscriber": subscriber,
        "count": len(result),
        "messages": result
    }), 200


@app.route("/ack", methods=["POST"])
def acknowledge():
    data = request.get_json(silent=True)

    if not isinstance(data, dict):
        return create_error(
            400,
            "Invalid request",
            "Request body must be a JSON object"
        )

    subscriber = data.get("subscriber")
    message_id = data.get("messageId")

    if not isinstance(subscriber, str) or not isinstance(
        message_id, str
    ):
        return create_error(
            400,
            "Invalid request",
            "subscriber and messageId are required"
        )

    with lock:
        for message in messages:
            if (
                message["messageId"] == message_id
                and message["subscriber"] == subscriber
            ):
                message["acknowledged"] = True

                return jsonify({
                    "status": "acknowledged",
                    "messageId": message_id
                }), 200

    return create_error(
        404,
        "Message not found",
        "The message does not exist for this subscriber"
    )


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
