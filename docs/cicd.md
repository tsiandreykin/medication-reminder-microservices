# CI/CD

## 1. Используемые инструменты

Для автоматизации сборки, тестирования и публикации Docker-образов используется **GitHub Actions**.

Для хранения собранных Docker-образов используется **GitHub Container Registry (GHCR)**.

Выбор GitHub Actions обусловлен тем, что исходный код проекта хранится на GitHub. Это позволяет запускать автоматизированные проверки непосредственно при изменении репозитория, не настраивая отдельный CI-сервер.

## 2. Запуск pipeline

Workflow находится в файле:

`/.github/workflows/ci-cd.yml`

Pipeline запускается автоматически в следующих случаях:

- при отправке изменений (`push`) в ветку `main`;
- при создании или обновлении Pull Request, направленного в `main`.

## 3. Этапы pipeline

Pipeline состоит из двух последовательных этапов.

### 3.1. Unit-тестирование

На первом этапе GitHub Actions запускает тесты четырёх бизнес-микросервисов:

- `patient-service`;
- `medicine-service`;
- `prescription-service`;
- `schedule-service`.

Для каждого сервиса выполняются следующие действия:

1. Получение исходного кода репозитория.
2. Установка Python 3.12.
3. Установка зависимостей из `requirements.txt` и pytest.
4. Запуск тестов командой `python -m pytest -v`.

Используется матричная стратегия GitHub Actions: тесты четырёх сервисов выполняются в отдельных заданиях.

Результат локальной проверки тестов перед настройкой CI/CD:

| Микросервис | Результат |
|---|---:|
| patient-service | 12 passed |
| medicine-service | 36 passed |
| prescription-service | 50 passed |
| schedule-service | 50 passed |
| **Всего** | **148 passed** |

### 3.2. Сборка и публикация Docker-образов

Второй этап начинается только после успешного завершения тестирования.

Для каждого из четырёх микросервисов выполняется сборка Docker-образа на основе соответствующего `Dockerfile`.

Используются Docker Buildx и кэширование сборки GitHub Actions.

Поведение этапа зависит от события, запустившего pipeline:

- **Pull Request:** Docker-образы собираются для проверки, но не публикуются.
- **Push в main:** после успешной сборки образы публикуются в GitHub Container Registry.

Для каждого сервиса создаются два тега:

- `latest` — последняя опубликованная версия;
- `sha-<commit>` — версия, связанная с конкретным коммитом.

Образы публикуются по адресам:

| Микросервис | Docker-образ |
|---|---|
| patient-service | `ghcr.io/tsiandreykin/medication-reminder-patient-service` |
| medicine-service | `ghcr.io/tsiandreykin/medication-reminder-medicine-service` |
| prescription-service | `ghcr.io/tsiandreykin/medication-reminder-prescription-service` |
| schedule-service | `ghcr.io/tsiandreykin/medication-reminder-schedule-service` |

## 4. Управление доступом и секретами

Для публикации Docker-образов используется встроенный секрет GitHub Actions `GITHUB_TOKEN`.

Workflow получает необходимые разрешения через `permissions`:

- `contents: read` — чтение исходного кода;
- `packages: write` — публикация Docker-образов в GHCR.

Отдельный персональный токен создавать не требуется. Пароли и токены не хранятся в исходном коде репозитория.

## 5. Проверка выполнения pipeline

Для проверки автоматизации:

1. Открыть репозиторий на GitHub.
2. Перейти во вкладку **Actions**.
3. Выбрать workflow **Microservices CI/CD**.
4. Открыть нужный запуск.
5. Проверить результаты заданий `Tests` и `Docker`.

После успешного `push` в `main` опубликованные образы можно найти в разделе **Packages** репозитория или профиля GitHub.

Для загрузки опубликованного образа используется команда:

```powershell
docker pull ghcr.io/tsiandreykin/medication-reminder-patient-service:latest

Аналогично можно загрузить образы остальных микросервисов, заменив название сервиса.

## 6. Итог

В результате настроен CI/CD pipeline, который автоматически проверяет четыре микросервиса, запускает их unit-тесты и собирает Docker-образы.

При отправке изменений в `main` успешно собранные образы публикуются в GitHub Container Registry. При создании Pull Request выполняются проверки без публикации образов.
```
