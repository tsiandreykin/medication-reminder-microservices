
CREATE TABLE IF NOT EXISTS doctors (
    doctor_id BIGSERIAL PRIMARY KEY,
    full_name VARCHAR(255) NOT NULL,
    specialization VARCHAR(255),
    phone VARCHAR(32) NOT NULL,
    email VARCHAR(255)
);

CREATE TABLE IF NOT EXISTS patients (
    patient_id BIGSERIAL PRIMARY KEY,
    full_name VARCHAR(255) NOT NULL,
    birth_date DATE NOT NULL,
    phone VARCHAR(32) NOT NULL,
    email VARCHAR(255),
    doctor_id BIGINT,
    FOREIGN KEY (doctor_id)
        REFERENCES doctors(doctor_id)
        ON DELETE SET NULL
);

-- Исходные данные врачей
INSERT INTO doctors (
    doctor_id,
    full_name,
    specialization,
    phone,
    email
)
VALUES
    (1, 'Быков Андрей Евгеньевич', 'Терапевт', '+7-999-123-45-67', NULL),
    (2, 'Иванова Мария Петровна', 'Кардиолог', '+7-999-987-65-43', NULL),
    (3, 'Сидоров Олег Владимирович', 'Невролог', '+7-999-555-44-33', NULL)
ON CONFLICT (doctor_id) DO NOTHING;

-- Исходные данные пациентов
INSERT INTO patients (
    patient_id,
    full_name,
    birth_date,
    phone,
    email,
    doctor_id
)
VALUES
    (1, 'Петров Алексеевич Голицын', '1980-05-15', '+7-987-654-32-10', NULL, 1),
    (2, 'Смирнова Елена Викторовна', '1975-08-22', '+7-916-123-45-67', NULL, 2),
    (3, 'Кузнецов Дмитрий Сергеевич', '1990-03-10', '+7-905-555-44-33', NULL, NULL),
    (4, 'Васильева Анна Игоревна', '1988-11-30', '+7-926-777-88-99', NULL, NULL),
    (5, 'Николаев Петр Александрович', '1965-07-14', '+7-903-222-11-00', NULL, 3)
ON CONFLICT (patient_id) DO NOTHING;

-- Синхронизация последовательностей после вставки явных ID
SELECT setval(
    pg_get_serial_sequence('doctors', 'doctor_id'),
    COALESCE((SELECT MAX(doctor_id) FROM doctors), 1)
);

SELECT setval(
    pg_get_serial_sequence('patients', 'patient_id'),
    COALESCE((SELECT MAX(patient_id) FROM patients), 1)
);
