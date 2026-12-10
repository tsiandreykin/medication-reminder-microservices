
import pytest
import requests

from datetime import date, datetime, timezone
from unittest.mock import Mock, patch

from app import (
    app,
    validate_prescription_data,
    serialize_prescription,
    get_remote_resource,
    validate_dependencies
)


@pytest.fixture
def client():
    app.config["TESTING"] = True
    return app.test_client()


@pytest.fixture
def valid_prescription():
    return {
        "patientId": 1,
        "doctorId": 1,
        "medicineId": 1,
        "dosage": "200 мг",
        "frequency": "2 раза в день",
        "startDate": "2026-12-10",
        "endDate": "2026-12-20",
        "instructions": "После еды"
    }


# --------------------------------------------------
# validate_prescription_data
# --------------------------------------------------

def test_validate_valid_prescription(valid_prescription):
    assert validate_prescription_data(valid_prescription) is None


def test_validate_without_optional_instructions(valid_prescription):
    valid_prescription.pop("instructions")

    assert validate_prescription_data(valid_prescription) is None


def test_validate_non_object():
    assert validate_prescription_data(None) == (
        "Request body must be a JSON object"
    )


def test_validate_missing_field(valid_prescription):
    valid_prescription.pop("patientId")

    assert validate_prescription_data(valid_prescription) == (
        "Some required fields are missing"
    )


def test_validate_extra_field(valid_prescription):
    valid_prescription["prescriptionId"] = 1

    assert validate_prescription_data(valid_prescription) == (
        "Request contains unsupported fields"
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("patientId", 0),
        ("patientId", -1),
        ("patientId", "1"),
        ("patientId", True),
        ("doctorId", 0),
        ("doctorId", -1),
        ("doctorId", "1"),
        ("doctorId", True),
        ("medicineId", 0),
        ("medicineId", -1),
        ("medicineId", "1"),
        ("medicineId", True)
    ]
)
def test_validate_invalid_identifier(valid_prescription, field, value):
    valid_prescription[field] = value

    assert validate_prescription_data(valid_prescription) == (
        f"{field} must be a positive integer"
    )


@pytest.mark.parametrize("field", ["dosage", "frequency"])
def test_validate_empty_string_field(valid_prescription, field):
    valid_prescription[field] = "   "

    assert validate_prescription_data(valid_prescription) == (
        f"{field} must be a non-empty string"
    )


@pytest.mark.parametrize("field", ["dosage", "frequency"])
def test_validate_non_string_field(valid_prescription, field):
    valid_prescription[field] = 123

    assert validate_prescription_data(valid_prescription) == (
        f"{field} must be a non-empty string"
    )


def test_validate_instructions_must_be_string(valid_prescription):
    valid_prescription["instructions"] = 123

    assert validate_prescription_data(valid_prescription) == (
        "instructions must be a string"
    )


def test_validate_instructions_can_be_none(valid_prescription):
    valid_prescription["instructions"] = None

    assert validate_prescription_data(valid_prescription) is None


@pytest.mark.parametrize(
    "field,value",
    [
        ("startDate", "10.12.2026"),
        ("endDate", "20.12.2026"),
        ("startDate", None),
        ("endDate", None)
    ]
)
def test_validate_invalid_date_format(valid_prescription, field, value):
    valid_prescription[field] = value

    assert validate_prescription_data(valid_prescription) == (
        "Dates must use YYYY-MM-DD format"
    )


def test_validate_end_date_before_start_date(valid_prescription):
    valid_prescription["startDate"] = "2026-12-20"
    valid_prescription["endDate"] = "2026-12-10"

    assert validate_prescription_data(valid_prescription) == (
        "endDate cannot be earlier than startDate"
    )


def test_validate_equal_dates(valid_prescription):
    valid_prescription["endDate"] = valid_prescription["startDate"]

    assert validate_prescription_data(valid_prescription) is None


# --------------------------------------------------
# serialize_prescription
# --------------------------------------------------

def test_serialize_prescription():
    row = {
        "prescription_id": 1,
        "patient_id": 2,
        "doctor_id": 3,
        "medicine_id": 4,
        "dosage": "200 мг",
        "frequency": "2 раза в день",
        "start_date": date(2026, 12, 10),
        "end_date": date(2026, 12, 20),
        "instructions": "После еды",
        "status": "active",
        "created_at": datetime(2026, 12, 10, tzinfo=timezone.utc),
        "updated_at": datetime(2026, 12, 10, tzinfo=timezone.utc)
    }

    result = serialize_prescription(row)

    assert result == {
        "prescriptionId": 1,
        "patientId": 2,
        "doctorId": 3,
        "medicineId": 4,
        "dosage": "200 мг",
        "frequency": "2 раза в день",
        "startDate": "2026-12-10",
        "endDate": "2026-12-20",
        "instructions": "После еды",
        "status": "active",
        "createdAt": "2026-12-10T00:00:00+00:00",
        "updatedAt": "2026-12-10T00:00:00+00:00"
    }


def test_serialize_without_instructions():
    row = {
        "prescription_id": 1,
        "patient_id": 2,
        "doctor_id": 3,
        "medicine_id": 4,
        "dosage": "200 мг",
        "frequency": "2 раза в день",
        "start_date": date(2026, 12, 10),
        "end_date": date(2026, 12, 20),
        "instructions": None,
        "status": "active",
        "created_at": datetime(2026, 12, 10, tzinfo=timezone.utc),
        "updated_at": datetime(2026, 12, 10, tzinfo=timezone.utc)
    }

    result = serialize_prescription(row)

    assert "instructions" not in result


# --------------------------------------------------
# get_remote_resource
# --------------------------------------------------

@patch("app.requests.get")
def test_get_remote_resource_success(mock_get):
    mock_response = Mock()
    mock_response.status_code = 200
    mock_response.json.return_value = {"patientId": 1}
    mock_get.return_value = mock_response

    result, error = get_remote_resource("http://patient-service/test")

    assert result == {"patientId": 1}
    assert error is None
    mock_get.assert_called_once_with(
        "http://patient-service/test",
        timeout=5
    )


@patch("app.requests.get")
def test_get_remote_resource_not_found(mock_get):
    mock_response = Mock()
    mock_response.status_code = 404
    mock_get.return_value = mock_response

    result, error = get_remote_resource("http://patient-service/test")

    assert result is None
    assert error == "not_found"


@patch("app.requests.get")
def test_get_remote_resource_unavailable_status(mock_get):
    mock_response = Mock()
    mock_response.status_code = 500
    mock_get.return_value = mock_response

    result, error = get_remote_resource("http://patient-service/test")

    assert result is None
    assert error == "unavailable"


@patch("app.requests.get")
def test_get_remote_resource_connection_error(mock_get):
    mock_get.side_effect = requests.ConnectionError()

    result, error = get_remote_resource("http://patient-service/test")

    assert result is None
    assert error == "unavailable"


# --------------------------------------------------
# validate_dependencies
# --------------------------------------------------

@patch("app.get_remote_resource")
def test_validate_dependencies_success(mock_resource, valid_prescription):
    mock_resource.side_effect = [
        ({"patientId": 1}, None),
        ({"doctorId": 1}, None),
        ({"medicineId": 1, "isActive": True}, None)
    ]

    result, error = validate_dependencies(valid_prescription)

    assert result is None
    assert error is None
    assert mock_resource.call_count == 3


@patch("app.get_remote_resource")
def test_validate_dependencies_patient_not_found(
    mock_resource,
    valid_prescription
):
    mock_resource.return_value = (None, "not_found")

    with app.test_request_context("/api/v1/prescriptions"):
        result, error = validate_dependencies(valid_prescription)

        assert result is None
        assert error[1] == 404
        assert error[0].get_json()["detail"] == "Patient does not exist"


@patch("app.get_remote_resource")
def test_validate_dependencies_patient_unavailable(
    mock_resource,
    valid_prescription
):
    mock_resource.return_value = (None, "unavailable")

    with app.test_request_context("/api/v1/prescriptions"):
        result, error = validate_dependencies(valid_prescription)

        assert result is None
        assert error[1] == 503


@patch("app.get_remote_resource")
def test_validate_dependencies_doctor_not_found(
    mock_resource,
    valid_prescription
):
    mock_resource.side_effect = [
        ({"patientId": 1}, None),
        (None, "not_found")
    ]

    with app.test_request_context("/api/v1/prescriptions"):
        result, error = validate_dependencies(valid_prescription)

        assert result is None
        assert error[1] == 404
        assert error[0].get_json()["detail"] == "Doctor does not exist"


@patch("app.get_remote_resource")
def test_validate_dependencies_medicine_not_found(
    mock_resource,
    valid_prescription
):
    mock_resource.side_effect = [
        ({"patientId": 1}, None),
        ({"doctorId": 1}, None),
        (None, "not_found")
    ]

    with app.test_request_context("/api/v1/prescriptions"):
        result, error = validate_dependencies(valid_prescription)

        assert result is None
        assert error[1] == 404
        assert error[0].get_json()["detail"] == "Medicine does not exist"


@patch("app.get_remote_resource")
def test_validate_dependencies_inactive_medicine(
    mock_resource,
    valid_prescription
):
    mock_resource.side_effect = [
        ({"patientId": 1}, None),
        ({"doctorId": 1}, None),
        ({"medicineId": 1, "isActive": False}, None)
    ]

    with app.test_request_context("/api/v1/prescriptions"):
        result, error = validate_dependencies(valid_prescription)

        assert result is None
        assert error[1] == 409
        assert error[0].get_json()["detail"] == "Medicine is inactive"


# --------------------------------------------------
# HTTP endpoints
# --------------------------------------------------

def test_create_prescription_invalid_data(client):
    response = client.post(
        "/api/v1/prescriptions",
        json={}
    )

    assert response.status_code == 400
    assert response.json["title"] == "Bad Request"
    assert response.json["status"] == 400
    assert response.json["instance"] == "/api/v1/prescriptions"


def test_create_prescription_without_idempotency_key(
    client,
    valid_prescription
):
    response = client.post(
        "/api/v1/prescriptions",
        json=valid_prescription
    )

    assert response.status_code == 400
    assert response.json["detail"] == (
        "Idempotency-Key header is required"
    )


@pytest.mark.parametrize(
    "url",
    [
        "/api/v1/patients/1/prescriptions?page=0",
        "/api/v1/patients/1/prescriptions?page=-1",
        "/api/v1/patients/1/prescriptions?size=0",
        "/api/v1/patients/1/prescriptions?size=101"
    ]
)
def test_patient_prescriptions_invalid_pagination(client, url):
    response = client.get(url)

    assert response.status_code == 400
    assert response.json["title"] == "Bad Request"


def test_patient_prescriptions_invalid_status(client):
    response = client.get(
        "/api/v1/patients/1/prescriptions?status=unknown"
    )

    assert response.status_code == 400
    assert response.json["detail"] == "Invalid status"


def test_get_nonexistent_route_returns_404(client):
    response = client.get("/api/v1/unknown")

    assert response.status_code == 404
    assert response.json["title"] == "Not Found"


def test_unsupported_method_returns_405(client):
    response = client.delete("/api/v1/prescriptions")

    assert response.status_code == 405
    assert response.json["title"] == "Method Not Allowed"
