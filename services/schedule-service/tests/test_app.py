
import pytest
import requests
from datetime import date, datetime, time, timedelta, timezone
from unittest.mock import Mock, patch

import app as schedule_app


# --------------------------------------------------
# positive_id
# --------------------------------------------------

@pytest.mark.parametrize(
    "value, expected",
    [
        (1, 1),
        ("10", 10),
        (100, 100),
        (0, None),
        (-1, None),
        ("abc", None),
        (None, None),
        (1.5, 1),
    ]
)
def test_positive_id(value, expected):
    assert schedule_app.positive_id(value) == expected


# --------------------------------------------------
# parse_datetime
# --------------------------------------------------

def test_parse_datetime_with_utc_z():
    result = schedule_app.parse_datetime("2026-12-10T09:00:00Z")

    assert result == datetime(
        2026, 12, 10, 9, 0, tzinfo=timezone.utc
    )


def test_parse_datetime_with_timezone():
    result = schedule_app.parse_datetime("2026-12-10T12:00:00+03:00")

    assert result == datetime(
        2026, 12, 10, 12, 0,
        tzinfo=timezone(timedelta(hours=3))
    )


@pytest.mark.parametrize("value", [
    None,
    "",
    "2026-12-10",
    "10.12.2026",
    "invalid"
])
def test_parse_datetime_invalid(value):
    assert schedule_app.parse_datetime(value) is None


# --------------------------------------------------
# serialize_entry
# --------------------------------------------------

def test_serialize_entry():
    scheduled_at = datetime(
        2026, 12, 10, 9, 0,
        tzinfo=schedule_app.LOCAL_TIMEZONE
    )
    taken_at = datetime(
        2026, 12, 10, 9, 5,
        tzinfo=schedule_app.LOCAL_TIMEZONE
    )
    created_at = datetime(
        2026, 12, 9, 10, 0,
        tzinfo=timezone.utc
    )
    updated_at = datetime(
        2026, 12, 10, 9, 5,
        tzinfo=timezone.utc
    )

    row = {
        "schedule_entry_id": 1,
        "prescription_id": 2,
        "patient_id": 3,
        "medicine_id": 4,
        "scheduled_at": scheduled_at,
        "status": "taken",
        "taken_at": taken_at,
        "created_at": created_at,
        "updated_at": updated_at
    }

    result = schedule_app.serialize_entry(row)

    assert result == {
        "scheduleEntryId": 1,
        "prescriptionId": 2,
        "patientId": 3,
        "medicineId": 4,
        "scheduledAt": scheduled_at.isoformat(),
        "status": "taken",
        "takenAt": taken_at.isoformat(),
        "createdAt": created_at.isoformat(),
        "updatedAt": updated_at.isoformat()
    }


def test_serialize_entry_without_taken_at():
    now = datetime.now(timezone.utc)

    row = {
        "schedule_entry_id": 1,
        "prescription_id": 2,
        "patient_id": 3,
        "medicine_id": 4,
        "scheduled_at": now,
        "status": "scheduled",
        "taken_at": None,
        "created_at": now,
        "updated_at": now
    }

    result = schedule_app.serialize_entry(row)

    assert result["takenAt"] is None
    assert result["status"] == "scheduled"


# --------------------------------------------------
# verify_patient
# --------------------------------------------------

@patch("app.requests.get")
def test_verify_patient_success(mock_get):
    mock_get.return_value.status_code = 200

    result = schedule_app.verify_patient(1)

    assert result == (True, None)
    mock_get.assert_called_once_with(
        "http://patient-service:5000/api/v1/patients/1",
        timeout=5
    )


@patch("app.requests.get")
def test_verify_patient_not_found(mock_get):
    mock_get.return_value.status_code = 404

    result = schedule_app.verify_patient(1)

    assert result == (False, "Patient was not found")


@patch("app.requests.get")
def test_verify_patient_service_unavailable(mock_get):
    mock_get.side_effect = requests.RequestException()

    result = schedule_app.verify_patient(1)

    assert result == (None, "Patient service is unavailable")


# --------------------------------------------------
# parse_frequency
# --------------------------------------------------

def test_parse_frequency_once_per_day():
    assert schedule_app.parse_frequency("1 раз в день") == [
        time(9, 0)
    ]


def test_parse_frequency_twice_per_day():
    assert schedule_app.parse_frequency("2 раза в день") == [
        time(9, 0),
        time(21, 0)
    ]


def test_parse_frequency_three_times_per_day():
    assert schedule_app.parse_frequency("3 раза в день") == [
        time(8, 0),
        time(14, 0),
        time(20, 0)
    ]


def test_parse_frequency_with_spaces():
    assert schedule_app.parse_frequency("  2 раза в день") == [
        time(9, 0),
        time(21, 0)
    ]


@pytest.mark.parametrize("frequency", [
    "4 раза в день",
    "0 раз в день",
    "каждый день",
    "",
    None,
    "abc"
])
def test_parse_frequency_invalid(frequency):
    with pytest.raises(ValueError, match="Unsupported prescription frequency"):
        schedule_app.parse_frequency(frequency)


# --------------------------------------------------
# prescription_dates
# --------------------------------------------------

def test_prescription_dates_valid():
    payload = {
        "startDate": "2026-12-10",
        "endDate": "2026-12-12"
    }

    assert schedule_app.prescription_dates(payload) == (
        date(2026, 12, 10),
        date(2026, 12, 12)
    )


def test_prescription_dates_same_day():
    payload = {
        "startDate": "2026-12-10",
        "endDate": "2026-12-10"
    }

    assert schedule_app.prescription_dates(payload) == (
        date(2026, 12, 10),
        date(2026, 12, 10)
    )


@pytest.mark.parametrize("payload", [
    {},
    {"startDate": "2026-12-10"},
    {"startDate": "invalid", "endDate": "2026-12-12"},
    {"startDate": None, "endDate": "2026-12-12"},
    {"startDate": "2026-12-13", "endDate": "2026-12-12"}
])
def test_prescription_dates_invalid(payload):
    with pytest.raises(ValueError):
        schedule_app.prescription_dates(payload)


# --------------------------------------------------
# compensate_prescription
# --------------------------------------------------

@pytest.mark.parametrize("status_code", [200, 201, 204, 409])
@patch("app.requests.post")
def test_compensate_prescription_success(mock_post, status_code):
    mock_post.return_value.status_code = status_code

    result = schedule_app.compensate_prescription(10)

    assert result is True
    mock_post.assert_called_once_with(
        "http://prescription-service:5000/api/v1/prescriptions/10/cancel",
        timeout=5
    )


@pytest.mark.parametrize("status_code", [400, 404, 500])
@patch("app.requests.post")
def test_compensate_prescription_failure(mock_post, status_code):
    mock_post.return_value.status_code = status_code

    assert schedule_app.compensate_prescription(10) is False


@patch("app.requests.post")
def test_compensate_prescription_connection_error(mock_post):
    mock_post.side_effect = requests.RequestException()

    assert schedule_app.compensate_prescription(10) is False


# --------------------------------------------------
# generate_entries
# --------------------------------------------------

def test_generate_entries():
    cursor = Mock()

    now = datetime.now(timezone.utc)

    cursor.fetchone.return_value = {
        "schedule_entry_id": 1,
        "prescription_id": 10,
        "patient_id": 20,
        "medicine_id": 30,
        "scheduled_at": now,
        "status": "scheduled",
        "taken_at": None,
        "created_at": now,
        "updated_at": now
    }

    payload = {
        "prescriptionId": 10,
        "patientId": 20,
        "medicineId": 30,
        "frequency": "2 раза в день",
        "startDate": "2026-12-10",
        "endDate": "2026-12-11"
    }

    with patch("app.save_outbox_event") as mock_save_event:
        result = schedule_app.generate_entries(cursor, payload)

    assert result == 4
    assert cursor.execute.call_count == 4
    assert mock_save_event.call_count == 4


def test_generate_entries_invalid_identifiers():
    cursor = Mock()

    payload = {
        "prescriptionId": 0,
        "patientId": 20,
        "medicineId": 30,
        "frequency": "1 раз в день",
        "startDate": "2026-12-10",
        "endDate": "2026-12-10"
    }

    with pytest.raises(ValueError, match="Invalid prescription identifiers"):
        schedule_app.generate_entries(cursor, payload)


def test_generate_entries_invalid_frequency():
    cursor = Mock()

    payload = {
        "prescriptionId": 10,
        "patientId": 20,
        "medicineId": 30,
        "frequency": "5 раз в день",
        "startDate": "2026-12-10",
        "endDate": "2026-12-10"
    }

    with pytest.raises(ValueError, match="Unsupported prescription frequency"):
        schedule_app.generate_entries(cursor, payload)


# --------------------------------------------------
# HTTP errors
# --------------------------------------------------

def test_not_found_route():
    client = schedule_app.app.test_client()

    response = client.get("/unknown-route")

    assert response.status_code == 404
    assert response.json["title"] == "Not Found"
    assert response.json["status"] == 404
    assert response.json["instance"] == "/unknown-route"


def test_method_not_allowed():
    client = schedule_app.app.test_client()

    response = client.post(
        "/api/v1/schedule-entries/1",
        json={}
    )

    assert response.status_code == 405
    assert response.json["title"] == "Method Not Allowed"
    assert response.json["status"] == 405
