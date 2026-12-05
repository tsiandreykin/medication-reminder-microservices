# События микросервисной системы

## 1. Общий формат события

Для асинхронного взаимодействия микросервисов используется собственный HTTP mock broker с хранением сообщений в оперативной памяти (in-memory).

События передаются через именованные топики. Брокер обеспечивает приём сообщений, их получение подписчиками и подтверждение обработки.

Каждое событие имеет единый формат, состоящий из метаданных и полезной нагрузки `payload`.

### 1.1. Структура события

```json
{
  "eventId": "3f6c2b0e-8d1a-4c57-9e2f-5a1b7c9d0e44",
  "correlationId": "7a9d2e1f-4b6c-4d8a-9f3e-2c1b5a6d7e80",
  "eventType": "PrescriptionCreated",
  "schemaVersion": 1,
  "occurredAt": "2026-12-05T10:30:00Z",
  "payload": {
    "prescriptionId": 301,
    "patientId": 101,
    "doctorId": 1,
    "medicineId": 15,
    "dosage": "1 капсула",
    "frequency": "2 раза в день",
    "startDate": "2026-12-05",
    "endDate": "2026-12-10",
    "instructions": "Принимать после еды",
    "status": "active"
  }
}
```

### 1.2. Метаданные события

| Поле | Тип | Описание |
|---|---|---|
| `eventId` | UUID | Уникальный идентификатор события |
| `correlationId` | UUID | Идентификатор бизнес-сценария, связывающий связанные события |
| `eventType` | string | Название события |
| `schemaVersion` | integer | Версия структуры события |
| `occurredAt` | date-time | Дата и время возникновения события |
| `payload` | object | Полезная нагрузка события |

`eventId` используется для идентификации события и предотвращения повторной обработки.

`correlationId` позволяет связать события, относящиеся к одному бизнес-сценарию, в том числе при выполнении распределённых операций и компенсации Saga.

`schemaVersion` позволяет определять версию структуры события.

## 2. Топики событий

Для обмена сообщениями используются следующие логические топики:

| Topic | Издатель | Реализованные подписчики |
|---|---|---|
| `patient.events` | `patient-service` | Нет |
| `medicine.events` | `medicine-service` | Нет |
| `prescription.events` | `prescription-service` | `schedule-service` |
| `schedule.events` | `schedule-service` | Нет |
| `notification.events` | `notification-service` | Сервис не реализован |

Топики используются для логического разделения событий по бизнес-контекстам.

В текущей реализации применяется собственный HTTP mock broker. Он не является Apache Kafka и не использует Kafka-партиции, consumer groups или механизм репликации сообщений.

Брокер хранит сообщения в оперативной памяти. После перезапуска контейнера история сообщений не сохраняется.

## 3. События пациента и врача

### 3.1. PatientRegistered

**Издатель:** `patient-service`.

**Топик:** `patient.events`.

Событие возникает при регистрации нового пациента.

Пример полезной нагрузки:

```json
{
  "patientId": 101,
  "fullName": "Иванов Иван Иванович",
  "doctorId": 1
}
```

### 3.2. PatientUpdated

**Издатель:** `patient-service`.

**Топик:** `patient.events`.

Событие возникает при изменении информации о пациенте.

Пример полезной нагрузки:

```json
{
  "patientId": 101,
  "fullName": "Иванов Иван Иванович",
  "doctorId": 1
}
```

### 3.3. DoctorRegistered

**Предполагаемый издатель:** `patient-service`.

Событие описано в проектном контракте, но в текущей реализации не используется.

Пример полезной нагрузки:

```json
{
  "doctorId": 1
}
```

## 4. События лекарств

**Издатель:** `medicine-service`.

**Топик:** `medicine.events`.

### 4.1. MedicineCreated

Событие возникает при создании нового лекарства.

Пример полезной нагрузки:

```json
{
  "medicineId": 15,
  "name": "Парацетамол",
  "manufacturer": "Фармацевтическая компания",
  "description": "Лекарственный препарат",
  "dosageForm": "Таблетки",
  "activeSubstance": "Парацетамол",
  "isActive": true
}
```

### 4.2. MedicineUpdated

Событие возникает при изменении информации о лекарстве.

Пример полезной нагрузки:

```json
{
  "medicineId": 15,
  "name": "Парацетамол",
  "manufacturer": "Фармацевтическая компания",
  "description": "Обновлённое описание",
  "dosageForm": "Таблетки",
  "activeSubstance": "Парацетамол",
  "isActive": true
}
```

### 4.3. MedicineDeactivated

Событие возникает при деактивации лекарства.

Пример полезной нагрузки:

```json
{
  "medicineId": 15
}
```

В текущей конфигурации для событий лекарств нет реализованных подписчиков.

## 5. События назначения лекарств

**Издатель:** `prescription-service`.

**Топик:** `prescription.events`.

**Подписчик:** `schedule-service`.

События данного раздела обеспечивают асинхронную передачу информации о назначениях в сервис расписания приёма лекарств.

### 5.1. PrescriptionCreated

Событие возникает при создании назначения.

Пример полезной нагрузки:

```json
{
  "prescriptionId": 301,
  "patientId": 101,
  "doctorId": 1,
  "medicineId": 15,
  "dosage": "1 капсула",
  "frequency": "2 раза в день",
  "startDate": "2026-12-05",
  "endDate": "2026-12-10",
  "instructions": "Принимать после еды",
  "status": "active"
}
```

` schedule-service` получает событие и формирует расписание приёма лекарства.

### 5.2. PrescriptionUpdated

Событие возникает при изменении назначения.

Пример полезной нагрузки:

```json
{
  "prescriptionId": 301,
  "patientId": 101,
  "doctorId": 1,
  "medicineId": 15,
  "dosage": "1 капсула",
  "frequency": "2 раза в день",
  "startDate": "2026-12-05",
  "endDate": "2026-12-10",
  "instructions": "Принимать после еды",
  "status": "active"
}
```

После получения события `schedule-service` обновляет расписание с учётом уже выполненных приёмов.

### 5.3. PrescriptionCancelled

Событие возникает при отмене назначения.

Пример полезной нагрузки:

```json
{
  "prescriptionId": 301,
  "patientId": 101,
  "doctorId": 1,
  "medicineId": 15,
  "status": "cancelled"
}
```

После получения события `schedule-service` отменяет соответствующие будущие записи расписания.

## 6. События расписания

**Издатель:** `schedule-service`.

**Топик:** `schedule.events`.

События данного раздела описывают изменения расписания приёма лекарств.

### 6.1. ScheduleGenerated

Событие возникает при формировании записей расписания.

Пример полезной нагрузки:

```json
{
  "scheduleEntryId": 501,
  "prescriptionId": 301,
  "patientId": 101,
  "medicineId": 15,
  "scheduledAt": "2026-12-05T06:00:00Z",
  "status": "scheduled"
}
```

### 6.2. ScheduleUpdated

Событие возникает при обновлении записи расписания.

Пример полезной нагрузки:

```json
{
  "scheduleEntryId": 501,
  "prescriptionId": 301,
  "patientId": 101,
  "medicineId": 15,
  "scheduledAt": "2026-12-05T06:00:00Z",
  "status": "scheduled"
}
```

### 6.3. ScheduleCancelled

Событие возникает при отмене записи расписания.

Пример полезной нагрузки:

```json
{
  "scheduleEntryId": 501,
  "prescriptionId": 301,
  "patientId": 101,
  "medicineId": 15,
  "scheduledAt": "2026-12-05T06:00:00Z",
  "status": "cancelled"
}
```

### 6.4. MedicationTaken

Событие возникает при подтверждении приёма лекарства пациентом.

Пример полезной нагрузки:

```json
{
  "scheduleEntryId": 501,
  "prescriptionId": 301,
  "patientId": 101,
  "medicineId": 15,
  "scheduledAt": "2026-12-05T06:00:00Z",
  "takenAt": "2026-12-05T06:05:00Z",
  "status": "taken"
}
```

### 6.5. MedicationMissed

Событие описывает пропущенный приём лекарства.

Пример полезной нагрузки:

```json
{
  "scheduleEntryId": 501,
  "prescriptionId": 301,
  "patientId": 101,
  "medicineId": 15,
  "scheduledAt": "2026-12-05T06:00:00Z",
  "status": "missed"
}
```

В текущей конфигурации события расписания публикуются сервисом `schedule-service`. Реализованные подписчики отсутствуют.

## 7. События уведомлений

**Предполагаемый издатель:** `notification-service`.

**Топик:** `notification.events`.

События данного раздела сохранены в проектной документации как контракты будущего сервиса уведомлений. Сам `notification-service` в текущей реализации не развёрнут, поэтому эти события фактически не публикуются.

### 7.1. ReminderSent

Событие описывает успешную отправку напоминания пациенту.

Пример полезной нагрузки:

```json
{
  "notificationId": 701,
  "scheduleEntryId": 501,
  "patientId": 101,
  "result": "sent"
}
```

### 7.2. ReminderDeliveryFailed

Событие описывает неудачную попытку доставки напоминания.

Пример полезной нагрузки:

```json
{
  "notificationId": 702,
  "scheduleEntryId": 501,
  "patientId": 101,
  "result": "failed"
}
```

## 8. Надёжность и обработка событий

В текущей реализации используются следующие механизмы:

1. **Идемпотентность обработки.** `schedule-service` сохраняет идентификаторы обработанных событий. Повторная обработка события с тем же `eventId` не должна приводить к повторному изменению данных.

2. **Transactional Outbox.** В `prescription-service` и `schedule-service` события сохраняются в собственных базах данных вместе с бизнес-изменениями. Отдельный механизм отправки передаёт сохранённые события брокеру.

3. **Подтверждение обработки.** После получения и обработки сообщения подписчик подтверждает его обработку брокеру.

4. **Корреляция событий.** Поле `correlationId` позволяет связать события, относящиеся к одному бизнес-сценарию.

5. **Компенсация Saga.** Если `schedule-service` не может обработать событие `PrescriptionCreated`, он инициирует отмену назначения через API `prescription-service`. После отмены публикуется `PrescriptionCancelled`, которое обрабатывается `schedule-service`.

6. **Версионирование.** Поле `schemaVersion` позволяет определять версию структуры события.

### 8.1. Ограничения mock broker

Используемый брокер предназначен для демонстрации асинхронного взаимодействия между микросервисами.

Он хранит сообщения в оперативной памяти и не обеспечивает сохранение истории сообщений после перезапуска контейнера.

В текущей реализации не используются механизмы Apache Kafka, включая постоянное хранение сообщений, репликацию, Kafka-партиции и consumer groups.

Полноценная Dead Letter Queue (DLQ) и гарантированное восстановление истории сообщений также не реализованы.

## 9. JSON Schema событий

Для проверки структуры событий используется JSON Schema Draft 2020-12.

Все события имеют единый конверт (envelope), содержащий идентификаторы события и бизнес-сценария, тип события, версию схемы, время возникновения и полезную нагрузку.

### 9.1. Общая схема

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "DomainEvent",
  "type": "object",
  "properties": {
    "eventId": {
      "type": "string",
      "format": "uuid"
    },
    "correlationId": {
      "type": "string",
      "format": "uuid"
    },
    "eventType": {
      "type": "string"
    },
    "schemaVersion": {
      "type": "integer",
      "minimum": 1
    },
    "occurredAt": {
      "type": "string",
      "format": "date-time"
    },
    "payload": {
      "type": "object"
    }
  },
  "required": [
    "eventId",
    "correlationId",
    "eventType",
    "schemaVersion",
    "occurredAt",
    "payload"
  ],
  "additionalProperties": false
}
```

### 9.2. Полные схемы событий

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "MedicationManagementEvents",
  "oneOf": [
    { "$ref": "#/$defs/PatientRegistered" },
    { "$ref": "#/$defs/PatientUpdated" },
    { "$ref": "#/$defs/DoctorRegistered" },
    { "$ref": "#/$defs/MedicineCreated" },
    { "$ref": "#/$defs/MedicineUpdated" },
    { "$ref": "#/$defs/MedicineDeactivated" },
    { "$ref": "#/$defs/PrescriptionCreated" },
    { "$ref": "#/$defs/PrescriptionUpdated" },
    { "$ref": "#/$defs/PrescriptionCancelled" },
    { "$ref": "#/$defs/ScheduleGenerated" },
    { "$ref": "#/$defs/ScheduleUpdated" },
    { "$ref": "#/$defs/ScheduleCancelled" },
    { "$ref": "#/$defs/MedicationTaken" },
    { "$ref": "#/$defs/MedicationMissed" },
    { "$ref": "#/$defs/ReminderSent" },
    { "$ref": "#/$defs/ReminderDeliveryFailed" }
  ],
  "$defs": {
    "EventMetadata": {
      "type": "object",
      "properties": {
        "eventId": {
          "type": "string",
          "format": "uuid"
        },
        "correlationId": {
          "type": "string",
          "format": "uuid"
        },
        "schemaVersion": {
          "type": "integer",
          "minimum": 1
        },
        "occurredAt": {
          "type": "string",
          "format": "date-time"
        }
      },
      "required": [
        "eventId",
        "correlationId",
        "schemaVersion",
        "occurredAt"
      ]
    },
    "PatientRegisteredPayload": {
      "type": "object",
      "properties": {
        "patientId": {
          "type": "integer",
          "minimum": 1
        },
        "fullName": {
          "type": "string"
        },
        "doctorId": {
          "type": ["integer", "null"],
          "minimum": 1
        }
      },
      "required": [
        "patientId",
        "fullName",
        "doctorId"
      ]
    },
    "PatientUpdatedPayload": {
      "type": "object",
      "properties": {
        "patientId": {
          "type": "integer",
          "minimum": 1
        },
        "fullName": {
          "type": "string"
        },
        "doctorId": {
          "type": ["integer", "null"],
          "minimum": 1
        }
      },
      "required": [
        "patientId",
        "fullName",
        "doctorId"
      ]
    },
    "DoctorRegisteredPayload": {
      "type": "object",
      "properties": {
        "doctorId": {
          "type": "integer",
          "minimum": 1
        }
      },
      "required": [
        "doctorId"
      ]
    },
    "MedicineCreatedPayload": {
      "type": "object",
      "properties": {
        "medicineId": {
          "type": "integer",
          "minimum": 1
        },
        "name": {
          "type": "string"
        },
        "manufacturer": {
          "type": "string"
        },
        "description": {
          "type": "string"
        },
        "dosageForm": {
          "type": "string"
        },
        "activeSubstance": {
          "type": "string"
        },
        "isActive": {
          "type": "boolean"
        }
      },
      "required": [
        "medicineId",
        "name",
        "manufacturer",
        "description",
        "dosageForm",
        "activeSubstance",
        "isActive"
      ]
    },
    "MedicineUpdatedPayload": {
      "type": "object",
      "properties": {
        "medicineId": {
          "type": "integer",
          "minimum": 1
        },
        "name": {
          "type": "string"
        },
        "manufacturer": {
          "type": "string"
        },
        "description": {
          "type": "string"
        },
        "dosageForm": {
          "type": "string"
        },
        "activeSubstance": {
          "type": "string"
        },
        "isActive": {
          "type": "boolean"
        }
      },
      "required": [
        "medicineId",
        "name",
        "manufacturer",
        "description",
        "dosageForm",
        "activeSubstance",
        "isActive"
      ]
    },
    "MedicineDeactivatedPayload": {
      "type": "object",
      "properties": {
        "medicineId": {
          "type": "integer",
          "minimum": 1
        }
      },
      "required": [
        "medicineId"
      ]
    },
    "PrescriptionCreatedPayload": {
      "type": "object",
      "properties": {
        "prescriptionId": {
          "type": "integer",
          "minimum": 1
        },
        "patientId": {
          "type": "integer",
          "minimum": 1
        },
        "doctorId": {
          "type": "integer",
          "minimum": 1
        },
        "medicineId": {
          "type": "integer",
          "minimum": 1
        },
        "dosage": {
          "type": "string"
        },
        "frequency": {
          "type": "string"
        },
        "startDate": {
          "type": "string",
          "format": "date"
        },
        "endDate": {
          "type": "string",
          "format": "date"
        },
        "instructions": {
          "type": ["string", "null"]
        },
        "status": {
          "type": "string",
          "enum": [
            "active",
            "cancelled",
            "completed"
          ]
        }
      },
      "required": [
        "prescriptionId",
        "patientId",
        "doctorId",
        "medicineId",
        "dosage",
        "frequency",
        "startDate",
        "endDate",
        "instructions",
        "status"
      ]
    },
    "PrescriptionUpdatedPayload": {
      "type": "object",
      "properties": {
        "prescriptionId": {
          "type": "integer",
          "minimum": 1
        },
        "patientId": {
          "type": "integer",
          "minimum": 1
        },
        "doctorId": {
          "type": "integer",
          "minimum": 1
        },
        "medicineId": {
          "type": "integer",
          "minimum": 1
        },
        "dosage": {
          "type": "string"
        },
        "frequency": {
          "type": "string"
        },
        "startDate": {
          "type": "string",
          "format": "date"
        },
        "endDate": {
          "type": "string",
          "format": "date"
        },
        "instructions": {
          "type": ["string", "null"]
        },
        "status": {
          "type": "string",
          "enum": [
            "active",
            "cancelled",
            "completed"
          ]
        }
      },
      "required": [
        "prescriptionId",
        "patientId",
        "doctorId",
        "medicineId",
        "dosage",
        "frequency",
        "startDate",
        "endDate",
        "instructions",
        "status"
      ]
    },
    "PrescriptionCancelledPayload": {
      "type": "object",
      "properties": {
        "prescriptionId": {
          "type": "integer",
          "minimum": 1
        },
        "patientId": {
          "type": "integer",
          "minimum": 1
        },
        "doctorId": {
          "type": "integer",
          "minimum": 1
        },
        "medicineId": {
          "type": "integer",
          "minimum": 1
        },
        "status": {
          "type": "string",
          "enum": [
            "cancelled"
          ]
        }
      },
      "required": [
        "prescriptionId",
        "patientId",
        "doctorId",
        "medicineId",
        "status"
      ]
    },
    "ScheduleGeneratedPayload": {
      "type": "object",
      "properties": {
        "scheduleEntryId": {
          "type": "integer",
          "minimum": 1
        },
        "prescriptionId": {
          "type": "integer",
          "minimum": 1
        },
        "patientId": {
          "type": "integer",
          "minimum": 1
        },
        "medicineId": {
          "type": "integer",
          "minimum": 1
        },
        "scheduledAt": {
          "type": "string",
          "format": "date-time"
        },
        "status": {
          "type": "string",
          "enum": [
            "scheduled"
          ]
        }
      },
      "required": [
        "scheduleEntryId",
        "prescriptionId",
        "patientId",
        "medicineId",
        "scheduledAt",
        "status"
      ]
    },
    "ScheduleUpdatedPayload": {
      "type": "object",
      "properties": {
        "scheduleEntryId": {
          "type": "integer",
          "minimum": 1
        },
        "prescriptionId": {
          "type": "integer",
          "minimum": 1
        },
        "patientId": {
          "type": "integer",
          "minimum": 1
        },
        "medicineId": {
          "type": "integer",
          "minimum": 1
        },
        "scheduledAt": {
          "type": "string",
          "format": "date-time"
        },
        "status": {
          "type": "string",
          "enum": [
            "scheduled"
          ]
        }
      },
      "required": [
        "scheduleEntryId",
        "prescriptionId",
        "patientId",
        "medicineId",
        "scheduledAt",
        "status"
      ]
    },
    "ScheduleCancelledPayload": {
      "type": "object",
      "properties": {
        "scheduleEntryId": {
          "type": "integer",
          "minimum": 1
        },
        "prescriptionId": {
          "type": "integer",
          "minimum": 1
        },
        "patientId": {
          "type": "integer",
          "minimum": 1
        },
        "medicineId": {
          "type": "integer",
          "minimum": 1
        },
        "scheduledAt": {
          "type": "string",
          "format": "date-time"
        },
        "status": {
          "type": "string",
          "enum": [
            "cancelled"
          ]
        }
      },
      "required": [
        "scheduleEntryId",
        "prescriptionId",
        "patientId",
        "medicineId",
        "scheduledAt",
        "status"
      ]
    },
    "MedicationTakenPayload": {
      "type": "object",
      "properties": {
        "scheduleEntryId": {
          "type": "integer",
          "minimum": 1
        },
        "prescriptionId": {
          "type": "integer",
          "minimum": 1
        },
        "patientId": {
          "type": "integer",
          "minimum": 1
        },
        "medicineId": {
          "type": "integer",
          "minimum": 1
        },
        "scheduledAt": {
          "type": "string",
          "format": "date-time"
        },
        "takenAt": {
          "type": "string",
          "format": "date-time"
        },
        "status": {
          "type": "string",
          "enum": [
            "taken"
          ]
        }
      },
      "required": [
        "scheduleEntryId",
        "prescriptionId",
        "patientId",
        "medicineId",
        "scheduledAt",
        "takenAt",
        "status"
      ]
    },
    "MedicationMissedPayload": {
      "type": "object",
      "properties": {
        "scheduleEntryId": {
          "type": "integer",
          "minimum": 1
        },
        "prescriptionId": {
          "type": "integer",
          "minimum": 1
        },
        "patientId": {
          "type": "integer",
          "minimum": 1
        },
        "medicineId": {
          "type": "integer",
          "minimum": 1
        },
        "scheduledAt": {
          "type": "string",
          "format": "date-time"
        },
        "status": {
          "type": "string",
          "enum": [
            "missed"
          ]
        }
      },
      "required": [
        "scheduleEntryId",
        "prescriptionId",
        "patientId",
        "medicineId",
        "scheduledAt",
        "status"
      ]
    },
    "ReminderSentPayload": {
      "type": "object",
      "properties": {
        "notificationId": {
          "type": "integer",
          "minimum": 1
        },
        "scheduleEntryId": {
          "type": "integer",
          "minimum": 1
        },
        "patientId": {
          "type": "integer",
          "minimum": 1
        },
        "result": {
          "type": "string"
        }
      },
      "required": [
        "notificationId",
        "scheduleEntryId",
        "patientId",
        "result"
      ]
    },
    "ReminderDeliveryFailedPayload": {
      "type": "object",
      "properties": {
        "notificationId": {
          "type": "integer",
          "minimum": 1
        },
        "scheduleEntryId": {
          "type": "integer",
          "minimum": 1
        },
        "patientId": {
          "type": "integer",
          "minimum": 1
        },
        "result": {
          "type": "string"
        }
      },
      "required": [
        "notificationId",
        "scheduleEntryId",
        "patientId",
        "result"
      ]
    },
    "PatientRegistered": {
      "allOf": [
        { "$ref": "#/$defs/EventMetadata" },
        {
          "type": "object",
          "properties": {
            "eventType": {
              "const": "PatientRegistered"
            },
            "payload": {
              "$ref": "#/$defs/PatientRegisteredPayload"
            }
          },
          "required": [
            "eventType",
            "payload"
          ]
        }
      ]
    },
    "PatientUpdated": {
      "allOf": [
        { "$ref": "#/$defs/EventMetadata" },
        {
          "type": "object",
          "properties": {
            "eventType": {
              "const": "PatientUpdated"
            },
            "payload": {
              "$ref": "#/$defs/PatientUpdatedPayload"
            }
          },
          "required": [
            "eventType",
            "payload"
          ]
        }
      ]
    },
    "DoctorRegistered": {
      "allOf": [
        { "$ref": "#/$defs/EventMetadata" },
        {
          "type": "object",
          "properties": {
            "eventType": {
              "const": "DoctorRegistered"
            },
            "payload": {
              "$ref": "#/$defs/DoctorRegisteredPayload"
            }
          },
          "required": [
            "eventType",
            "payload"
          ]
        }
      ]
    },
    "MedicineCreated": {
      "allOf": [
        { "$ref": "#/$defs/EventMetadata" },
        {
          "type": "object",
          "properties": {
            "eventType": {
              "const": "MedicineCreated"
            },
            "payload": {
              "$ref": "#/$defs/MedicineCreatedPayload"
            }
          },
          "required": [
            "eventType",
            "payload"
          ]
        }
      ]
    },
    "MedicineUpdated": {
      "allOf": [
        { "$ref": "#/$defs/EventMetadata" },
        {
          "type": "object",
          "properties": {
            "eventType": {
              "const": "MedicineUpdated"
            },
            "payload": {
              "$ref": "#/$defs/MedicineUpdatedPayload"
            }
          },
          "required": [
            "eventType",
            "payload"
          ]
        }
      ]
    },
    "MedicineDeactivated": {
      "allOf": [
        { "$ref": "#/$defs/EventMetadata" },
        {
          "type": "object",
          "properties": {
            "eventType": {
              "const": "MedicineDeactivated"
            },
            "payload": {
              "$ref": "#/$defs/MedicineDeactivatedPayload"
            }
          },
          "required": [
            "eventType",
            "payload"
          ]
        }
      ]
    },
    "PrescriptionCreated": {
      "allOf": [
        { "$ref": "#/$defs/EventMetadata" },
        {
          "type": "object",
          "properties": {
            "eventType": {
              "const": "PrescriptionCreated"
            },
            "payload": {
              "$ref": "#/$defs/PrescriptionCreatedPayload"
            }
          },
          "required": [
            "eventType",
            "payload"
          ]
        }
      ]
    },
    "PrescriptionUpdated": {
      "allOf": [
        { "$ref": "#/$defs/EventMetadata" },
        {
          "type": "object",
          "properties": {
            "eventType": {
              "const": "PrescriptionUpdated"
            },
            "payload": {
              "$ref": "#/$defs/PrescriptionUpdatedPayload"
            }
          },
          "required": [
            "eventType",
            "payload"
          ]
        }
      ]
    },
    "PrescriptionCancelled": {
      "allOf": [
        { "$ref": "#/$defs/EventMetadata" },
        {
          "type": "object",
          "properties": {
            "eventType": {
              "const": "PrescriptionCancelled"
            },
            "payload": {
              "$ref": "#/$defs/PrescriptionCancelledPayload"
            }
          },
          "required": [
            "eventType",
            "payload"
          ]
        }
      ]
    },
    "ScheduleGenerated": {
      "allOf": [
        { "$ref": "#/$defs/EventMetadata" },
        {
          "type": "object",
          "properties": {
            "eventType": {
              "const": "ScheduleGenerated"
            },
            "payload": {
              "$ref": "#/$defs/ScheduleGeneratedPayload"
            }
          },
          "required": [
            "eventType",
            "payload"
          ]
        }
      ]
    },
    "ScheduleUpdated": {
      "allOf": [
        { "$ref": "#/$defs/EventMetadata" },
        {
          "type": "object",
          "properties": {
            "eventType": {
              "const": "ScheduleUpdated"
            },
            "payload": {
              "$ref": "#/$defs/ScheduleUpdatedPayload"
            }
          },
          "required": [
            "eventType",
            "payload"
          ]
        }
      ]
    },
    "ScheduleCancelled": {
      "allOf": [
        { "$ref": "#/$defs/EventMetadata" },
        {
          "type": "object",
          "properties": {
            "eventType": {
              "const": "ScheduleCancelled"
            },
            "payload": {
              "$ref": "#/$defs/ScheduleCancelledPayload"
            }
          },
          "required": [
            "eventType",
            "payload"
          ]
        }
      ]
    },
    "MedicationTaken": {
      "allOf": [
        { "$ref": "#/$defs/EventMetadata" },
        {
          "type": "object",
          "properties": {
            "eventType": {
              "const": "MedicationTaken"
            },
            "payload": {
              "$ref": "#/$defs/MedicationTakenPayload"
            }
          },
          "required": [
            "eventType",
            "payload"
          ]
        }
      ]
    },
    "MedicationMissed": {
      "allOf": [
        { "$ref": "#/$defs/EventMetadata" },
        {
          "type": "object",
          "properties": {
            "eventType": {
              "const": "MedicationMissed"
            },
            "payload": {
              "$ref": "#/$defs/MedicationMissedPayload"
            }
          },
          "required": [
            "eventType",
            "payload"
          ]
        }
      ]
    },
    "ReminderSent": {
      "allOf": [
        { "$ref": "#/$defs/EventMetadata" },
        {
          "type": "object",
          "properties": {
            "eventType": {
              "const": "ReminderSent"
            },
            "payload": {
              "$ref": "#/$defs/ReminderSentPayload"
            }
          },
          "required": [
            "eventType",
            "payload"
          ]
        }
      ]
    },
    "ReminderDeliveryFailed": {
      "allOf": [
        { "$ref": "#/$defs/EventMetadata" },
        {
          "type": "object",
          "properties": {
            "eventType": {
              "const": "ReminderDeliveryFailed"
            },
            "payload": {
              "$ref": "#/$defs/ReminderDeliveryFailedPayload"
            }
          },
          "required": [
            "eventType",
            "payload"
          ]
        }
      ]
    }
  }
}
```

## 10. Сводная таблица событий

### 10.1. События реализованных сервисов

| Событие | Издатель | Топик | Реализованные подписчики |
|---|---|---|---|
| `PatientRegistered` | `patient-service` | `patient.events` | — |
| `PatientUpdated` | `patient-service` | `patient.events` | — |
| `MedicineCreated` | `medicine-service` | `medicine.events` | — |
| `MedicineUpdated` | `medicine-service` | `medicine.events` | — |
| `MedicineDeactivated` | `medicine-service` | `medicine.events` | — |
| `PrescriptionCreated` | `prescription-service` | `prescription.events` | `schedule-service` |
| `PrescriptionUpdated` | `prescription-service` | `prescription.events` | `schedule-service` |
| `PrescriptionCancelled` | `prescription-service` | `prescription.events` | `schedule-service` |
| `ScheduleGenerated` | `schedule-service` | `schedule.events` | — |
| `ScheduleUpdated` | `schedule-service` | `schedule.events` | — |
| `ScheduleCancelled` | `schedule-service` | `schedule.events` | — |
| `MedicationTaken` | `schedule-service` | `schedule.events` | — |
| `MedicationMissed` | `schedule-service` | `schedule.events` | — |

### 10.2. События, описанные в проектных контрактах

| Событие | Предполагаемый издатель | Топик | Статус |
|---|---|---|---|
| `DoctorRegistered` | `patient-service` | `patient.events` | Не реализовано |
| `ReminderSent` | `notification-service` | `notification.events` | Сервис не реализован |
| `ReminderDeliveryFailed` | `notification-service` | `notification.events` | Сервис не реализован |

`notification-service` и `report-service` не входят в текущую развёрнутую конфигурацию системы.

`report-service` не публикует бизнес-события в текущей архитектуре.

Таким образом, документ описывает как события, используемые реализованными микросервисами, так и сохранённые проектные контракты для функциональности, которая может быть реализована в дальнейшем.