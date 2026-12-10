
import pytest

from app import (
    app,
    validate_medicine_data,
    medicine_to_dict,
    parse_positive_int,
    parse_boolean
)


@pytest.fixture
def client():
    app.config["TESTING"] = True

    with app.test_client() as client:
        yield client


@pytest.fixture
def valid_medicine():
    return {
        "name": "Нурофен",
        "manufacturer": "Reckitt",
        "description": "Обезболивающее средство",
        "dosageForm": "Таблетки",
        "activeSubstance": "Ибупрофен",
        "isActive": True
    }


# Проверка корректных данных

def test_validate_valid_medicine_data(valid_medicine):
    result, error = validate_medicine_data(valid_medicine)

    assert error is None
    assert result == valid_medicine


def test_validate_medicine_trims_strings(valid_medicine):
    valid_medicine["name"] = "  Нурофен  "

    result, error = validate_medicine_data(valid_medicine)

    assert error is None
    assert result["name"] == "Нурофен"


# Проверка обязательных полей

def test_validate_missing_field(valid_medicine):
    del valid_medicine["name"]

    result, error = validate_medicine_data(valid_medicine)

    assert result is None
    assert "name" in error


def test_validate_extra_field(valid_medicine):
    valid_medicine["medicineId"] = 1

    result, error = validate_medicine_data(valid_medicine)

    assert result is None
    assert "medicineId" in error


def test_validate_non_object():
    result, error = validate_medicine_data(["Нурофен"])

    assert result is None
    assert "JSON-объектом" in error


# Проверка строковых полей

@pytest.mark.parametrize(
    "field",
    [
        "name",
        "manufacturer",
        "description",
        "dosageForm",
        "activeSubstance"
    ]
)
def test_validate_empty_string_field(valid_medicine, field):
    valid_medicine[field] = "   "

    result, error = validate_medicine_data(valid_medicine)

    assert result is None
    assert field in error


def test_validate_non_string_field(valid_medicine):
    valid_medicine["name"] = 123

    result, error = validate_medicine_data(valid_medicine)

    assert result is None
    assert "name" in error


# Проверка логического поля

def test_validate_is_active_false(valid_medicine):
    valid_medicine["isActive"] = False

    result, error = validate_medicine_data(valid_medicine)

    assert error is None
    assert result["isActive"] is False


@pytest.mark.parametrize(
    "value",
    [
        "true",
        "false",
        1,
        0,
        None
    ]
)
def test_validate_invalid_is_active(valid_medicine, value):
    valid_medicine["isActive"] = value

    result, error = validate_medicine_data(valid_medicine)

    assert result is None
    assert "логический тип" in error


# Проверка преобразования записи БД

def test_medicine_to_dict():
    row = {
        "medicine_id": 1,
        "name": "Нурофен",
        "manufacturer": "Reckitt",
        "description": "Обезболивающее средство",
        "dosage_form": "Таблетки",
        "active_substance": "Ибупрофен",
        "is_active": True
    }

    result = medicine_to_dict(row)

    assert result == {
        "medicineId": 1,
        "name": "Нурофен",
        "manufacturer": "Reckitt",
        "description": "Обезболивающее средство",
        "dosageForm": "Таблетки",
        "activeSubstance": "Ибупрофен",
        "isActive": True
    }


def test_medicine_to_dict_without_active_substance():
    row = {
        "medicine_id": 1,
        "name": "Нурофен",
        "manufacturer": "Reckitt",
        "description": "Обезболивающее средство",
        "dosage_form": "Таблетки",
        "active_substance": None,
        "is_active": True
    }

    result = medicine_to_dict(row)

    assert "activeSubstance" not in result


# Проверка пагинации

@pytest.mark.parametrize(
    "value, expected",
    [
        ("1", 1),
        ("10", 10),
        ("100", 100)
    ]
)
def test_parse_positive_int_valid(value, expected):
    result, error = parse_positive_int(
        value,
        1,
        "page"
    )

    assert error is None
    assert result == expected


def test_parse_positive_int_default():
    result, error = parse_positive_int(
        None,
        20,
        "size"
    )

    assert error is None
    assert result == 20


@pytest.mark.parametrize(
    "value",
    [
        "0",
        "-1"
    ]
)
def test_parse_positive_int_invalid_range(value):
    result, error = parse_positive_int(
        value,
        1,
        "page"
    )

    assert result is None
    assert "не меньше 1" in error


def test_parse_positive_int_not_number():
    result, error = parse_positive_int(
        "abc",
        1,
        "page"
    )

    assert result is None
    assert "целым числом" in error


def test_parse_positive_int_exceeds_maximum():
    result, error = parse_positive_int(
        "101",
        20,
        "size",
        100
    )

    assert result is None
    assert "не должен превышать 100" in error


# Проверка логических параметров

@pytest.mark.parametrize(
    "value, expected",
    [
        ("true", True),
        ("false", False),
        ("TRUE", True),
        ("FALSE", False)
    ]
)
def test_parse_boolean_valid(value, expected):
    result, error = parse_boolean(value, "isActive")

    assert error is None
    assert result is expected


def test_parse_boolean_default():
    result, error = parse_boolean(None, "isActive")

    assert result is None
    assert error is None


def test_parse_boolean_invalid():
    result, error = parse_boolean("yes", "isActive")

    assert result is None
    assert "true или false" in error


# Проверка HTTP-обработчиков

def test_create_medicine_without_idempotency_key(client):
    response = client.post(
        "/api/v1/medicines",
        json={}
    )

    assert response.status_code == 400

    body = response.get_json()

    assert body["type"] == "about:blank"
    assert body["title"] == "Bad Request"
    assert body["status"] == 400
    assert body["instance"] == "/api/v1/medicines"


def test_get_nonexistent_route_returns_404(client):
    response = client.get("/api/v1/nonexistent")

    assert response.status_code == 404

    body = response.get_json()

    assert body["title"] == "Not Found"
    assert body["status"] == 404


def test_unsupported_method_returns_405(client):
    response = client.delete("/api/v1/medicines")

    assert response.status_code == 405

    body = response.get_json()

    assert body["title"] == "Method Not Allowed"
    assert body["status"] == 405
