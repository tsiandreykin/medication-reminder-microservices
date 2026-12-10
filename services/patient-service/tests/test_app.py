
from datetime import date

from app import (
    app,
    validate_patient_data,
    get_patient_data,
    get_doctor_data
)


def valid_patient_data():
    return {
        "fullName": "Иванов Иван Иванович",
        "birthDate": "1990-05-15",
        "contacts": {
            "phone": "+7-900-123-45-67",
            "email": "ivan@example.com"
        },
        "doctorId": 1
    }


def test_validate_valid_patient_data():
    result, error = validate_patient_data(valid_patient_data())

    assert error is None
    assert result["fullName"] == "Иванов Иван Иванович"
    assert result["doctorId"] == 1


def test_validate_patient_without_doctor():
    data = valid_patient_data()
    data["doctorId"] = None

    result, error = validate_patient_data(data)

    assert error is None
    assert result["doctorId"] is None


def test_validate_missing_field():
    data = valid_patient_data()
    del data["fullName"]

    result, error = validate_patient_data(data)

    assert result is None
    assert error is not None


def test_validate_extra_field():
    data = valid_patient_data()
    data["unknownField"] = "value"

    result, error = validate_patient_data(data)

    assert result is None
    assert error is not None


def test_validate_invalid_birth_date():
    data = valid_patient_data()
    data["birthDate"] = "15-05-1990"

    result, error = validate_patient_data(data)

    assert result is None
    assert error is not None


def test_validate_invalid_phone():
    data = valid_patient_data()
    data["contacts"]["phone"] = "invalid"

    result, error = validate_patient_data(data)

    assert result is None
    assert error is not None


def test_validate_invalid_email():
    data = valid_patient_data()
    data["contacts"]["email"] = "invalid-email"

    result, error = validate_patient_data(data)

    assert result is None
    assert error is not None


def test_validate_invalid_doctor_id():
    data = valid_patient_data()
    data["doctorId"] = 0

    result, error = validate_patient_data(data)

    assert result is None
    assert error is not None


def test_validate_boolean_doctor_id():
    data = valid_patient_data()
    data["doctorId"] = True

    result, error = validate_patient_data(data)

    assert result is None
    assert error is not None


def test_get_patient_data():
    row = {
        "patient_id": 1,
        "full_name": "Иванов Иван Иванович",
        "birth_date": date(1990, 5, 15),
        "phone": "+7-900-123-45-67",
        "email": "ivan@example.com",
        "doctor_id": 1
    }

    result = get_patient_data(row)

    assert result["patientId"] == 1
    assert result["fullName"] == "Иванов Иван Иванович"
    assert result["birthDate"] == "1990-05-15"
    assert result["contacts"]["phone"] == "+7-900-123-45-67"
    assert result["contacts"]["email"] == "ivan@example.com"
    assert result["doctorId"] == 1


def test_get_doctor_data():
    row = {
        "doctor_id": 1,
        "full_name": "Быков Андрей Евгеньевич",
        "specialization": "Терапевт",
        "phone": "+7-900-111-22-33",
        "email": "doctor@example.com"
    }

    result = get_doctor_data(row)

    assert result["doctorId"] == 1
    assert result["fullName"] == "Быков Андрей Евгеньевич"
    assert result["specialization"] == "Терапевт"
    assert result["contacts"]["phone"] == "+7-900-111-22-33"
    assert result["contacts"]["email"] == "doctor@example.com"


def test_create_patient_without_idempotency_key():
    client = app.test_client()

    response = client.post(
        "/api/v1/patients",
        json=valid_patient_data()
    )

    assert response.status_code == 400
    assert response.json["status"] == 400
    assert response.json["title"] == "Bad Request"
    assert "Idempotency-Key" in response.json["detail"]

