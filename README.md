# app-changer

Ядро расчёта банковских балансов в составе `itone-pipeline`. Вычитывает пакеты запросов из Kafka (`gru.balance.request`), получает JDBC-маршруты счетов у `app-dispatcher`, вызывает хранимую процедуру `changer_data_account` в целевых БД PostgreSQL и отправляет ответы в Kafka (`gru.balance.response`).

## Стек

| Компонент | Технология |
|---|---|
| Язык и сборка | Java 25, Gradle 9.1.0, поддержка GraalVM Native Image (Mandrel JDK 25) |
| Фреймворк | Quarkus 3.26.4 (`arc`, `rest`, `rest-jackson`, `config-yaml`) |
| БД и миграции | PostgreSQL 16 (`quarkus-jdbc-postgresql`), Hibernate ORM with Panache, Liquibase |
| Брокер сообщений | Apache Kafka (`quarkus-kafka-client`) |
| Метрики и трейсинг | Micrometer + Prometheus (`quarkus-micrometer-registry-prometheus`), OpenTelemetry OTLP gRPC (`quarkus-opentelemetry`) |
| Логирование | JBoss LogManager (`quarkus.log.*` в `application.yaml`) |

## Архитектура и логика работы

При старте `AppChangerMain` (`@QuarkusMain`) загружает запись `SYSTEMID = 'GRU'` из `"ACC_APP_CHANGER"."APP_CHANGER_CONFIG"`, через `KafkaTopicManager` проверяет или создаёт входной и выходной топики (по 4 партиции) и запускает три фоновых воркера. При `ShutdownEvent` воркеры корректно останавливаются.

Основные пакеты (`ru.itone.illya4gurenko`):

- `worker` — `ConsumeWorker` (опрос входного топика Kafka, `commitSync`), `ProcessingWorker` (цикл обработки записей в статусе `RECEIVED`), `ProduceWorker` (цикл отправки записей `READY_TO_SEND` в выходной топик).
- `service`:
  - `ConsumeService` — разбирает метаданные сообщения, создаёт запись в `APP_CHANGER_TRANS` (`RECEIVED`) и запись аудита в `APP_CHANGER_IO_MSGS` (`DIR = 'IN'`).
  - `ProcessingService` — захватывает транзакцию через `FOR UPDATE SKIP LOCKED`, проверяет счета в `AppControllerClient`, запрашивает маршруты у `app-dispatcher` (либо использует основную БД при `app-changer.dispatcher.enabled=false`), группирует события по `jdbcUrl`, вызывает процедуру и сохраняет JSON-ответ со статусом `READY_TO_SEND`. Ошибки уровня события: `EMPTY_JDBC_URL` (пустой URL), `DB_UNREACHABLE` (ошибка подключения к целевой БД). Ошибка маршрутизации формирует ответ `ROUTING_ERR`, технический сбой переводит транзакцию в `PROCESSING_ERROR`.
  - `DynamicDataSourceService` — переиспользует пул `AgroalDataSource` для основной БД и открывает прямое JDBC-подключение (`connectTimeout=3s`, `socketTimeout=5s`, `loginTimeout=3s`) для внешних URL.
  - `ProduceService` — захватывает транзакцию `READY_TO_SEND`, публикует ответ в Kafka, записывает аудит `DIR = 'OUT'` и переводит транзакцию в `COMPLETED`.
- `client` — `DispatcherClient` (HTTP POST в `app-dispatcher` с заголовками `Authorization` и `Basic`, проброс W3C `traceparent`), `AppControllerClient` (локальная валидация непустых счетов).
- `security` — `AESCryptoService` (AES-дешифрование `app-changer.dispatcher.password` ключом из файла `app-changer.crypto.key.path` или свойства `app-changer.crypto.key`).
- `dao`, `entity` — `ConfigDao`, `TransDao`, `IoMsgsDao`, `ProcedureDao` (открывает курсор `cur_in`, вызывает `CALL "ACC_APP_CHANGER".changer_data_account(?, ?, ?, ?)`, читает `cur_out`).
- `kafka` — `KafkaConsumerFactory`, `KafkaProducerFactory`, `KafkaTopicManager`.
- `config` — `AppConfig`, `ConfigServerConfigSource` (MicroProfile `ConfigSource` с приоритетом `ordinal = 260`).
- `controller` — `IoMsgResource`.

Бизнес-метрики Micrometer: `itone_changer_requests_total`, `itone_changer_outcomes_total`, `itone_changer_dispatcher_lookup_total`, `itone_changer_procedure_duration_seconds`.

Объекты БД (схема `"ACC_APP_CHANGER"`, миграции Liquibase `db/changelog/db.changelog-master.yaml`, служебные таблицы `databasechangelog_changer` / `databasechangeloglock_changer`):

- `APP_CHANGER_CONFIG` — параметры топиков (`PROTOCOL_IN`, `PROTOCOL_OUT`, `STATUS_IN`, `STATUS_OUT`), по умолчанию создаётся запись для `SYSTEMID = 'GRU'`.
- `APP_CHANGER_TRANS` — транзакции (`RECEIVED`, `READY_TO_SEND`, `COMPLETED`, `PROCESSING_ERROR`), составной индекс `IDX_TRANS_STATUS_ID` (`STATUS`, `ID`).
- `APP_CHANGER_IO_MSGS` — аудит сообщений (`DIR = 'IN' | 'OUT'`, `NODE_ID`, `INS_TS`).
- Процедура `"ACC_APP_CHANGER".changer_data_account` — расчёт балансов по операциям `CR`, `DR`, `ZR`.

Топики Kafka (из `APP_CHANGER_CONFIG`):

- Входящий (`PROTOCOL_IN`): `gru.balance.request`
- Исходящий (`PROTOCOL_OUT`): `gru.balance.response`

## API и эндпоинты

Порт по умолчанию: `8080`. Авторизация на входящих HTTP-эндпоинтах не требуется.

| Метод | Путь | Параметры | Назначение |
|---|---|---|---|
| `GET` | `/api/io-msgs/latest` | `dir` (опционально: `IN` или `OUT`) | Последняя запись аудита из `APP_CHANGER_IO_MSGS` (`404`, если записей нет) |
| `GET` | `/api/io-msgs/by-request` | `requestId`, `dir` (обязательны) | Запись аудита по `requestId` и направлению (`400` при пустых параметрах, `404` если не найдено) |
| `GET` | `/q/metrics` | — | Метрики в формате Prometheus |

Расширение `quarkus-smallrye-health` не подключено, эндпоинты `/q/health` в этом сервисе не экспонируются.

## Конфигурация

Локальный `src/main/resources/application.yaml` настроен на `localhost`:

- PostgreSQL: `jdbc:postgresql://${PG_HOST_PRIMARY:localhost}:${PG_PORT_PRIMARY:5432},${PG_HOST_STANDBY:localhost}:${PG_PORT_STANDBY:5432}/changer_db?targetServerType=primary...`, пользователь `changer_user`, пароль `root`.
- Kafka: `KAFKA_BROKER_PRIMARY` / `KAFKA_BROKER_STANDBY` (`localhost:9092`), `app-changer.kafka.group-id=app-changer-group`.
- Трейсинг OpenTelemetry: управляется стандартными переменными Quarkus (`OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_SDK_DISABLED`, `quarkus.otel.*`).

Свойства `app-changer.*`:

| Свойство | По умолчанию | Назначение |
|---|---|---|
| `app-changer.node-id` | `${APP_NODE_ID:162}` | Идентификатор узла для логов и `APP_CHANGER_IO_MSGS.NODE_ID` |
| `app-changer.kafka.bootstrap-servers` | `${KAFKA_BROKER_PRIMARY:localhost:9092},...` | Адреса брокеров Kafka |
| `app-changer.kafka.group-id` | `app-changer-group` | Группа консьюмера Kafka |
| `app-changer.dispatcher.enabled` | `${DISPATCHER_ENABLED:true}` | Включение маршрутизации через `app-dispatcher` |
| `app-changer.dispatcher.url` | `${DISPATCHER_URL:http://localhost:8085/get-datasoure-by-account}` | URL эндпоинта маршрутизации `app-dispatcher` |
| `app-changer.dispatcher.username` | `${DISPATCHER_USERNAME:APP_CHANGER}` | Логин Basic Auth для `app-dispatcher` |
| `app-changer.dispatcher.password` | `${DISPATCHER_PASSWORD:...}` | AES-зашифрованный пароль (Base64) для `app-dispatcher` |
| `app-changer.crypto.key` | `${CRYPTO_KEY:...}` | Ключ AES в Base64 (альтернатива — `app-changer.crypto.key.path`) |

Интеграция с `sys-config-server` реализована через `ConfigServerConfigSource` (`META-INF/services/org.eclipse.microprofile.config.spi.ConfigSource`, `ordinal = 260`: приоритет ниже переменных окружения `300`, но выше `application.yaml` `250`). По умолчанию отключена, активируется при `SYS_CONFIG_ENABLED=true` или заданном `SYS_CONFIG_SERVER_URL`:

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `SYS_CONFIG_ENABLED` | `false` | Включение/отключение загрузки из конфиг-сервера |
| `SYS_CONFIG_SERVER_URL` | `http://sys-config-server:8080` | Базовый URL `sys-config-server` |
| `SYS_CONFIG_PROFILE` | `docker` | Профиль конфигурации |
| `SYS_CONFIG_APPLICATION` | `app-changer` | Имя приложения в конфиг-сервере |
| `SYS_CONFIG_RETRIES` | `10` | Количество попыток запроса при старте |
| `SYS_CONFIG_RETRY_DELAY_MS` | `3000` | Задержка между попытками (мс) |
| `SYS_CONFIG_FAIL_FAST` | `true` | Прерывать запуск при недоступности конфиг-сервера |

Логирование настроено через `quarkus.log.*` в `application.yaml`: вывод в консоль (`enabled: true`) и файл `./logs/node-${app-changer.node-id:162}/app.log` с ротацией `.yyyy-MM-dd.gz` (`max-file-size: 25M`, `max-backup-index: 3`, уровень `INFO`).

## Локальный запуск

Требуется **JDK 25** (зафиксировано в `build.gradle` через toolchain; аргумент `--add-opens=java.base/java.lang=ALL-UNNAMED` добавляется в Gradle-задачи автоматически).

1. Создайте внешнюю Docker-сеть (если ещё не создана) и поднимите локальные зависимости — PostgreSQL (`5432`) и Kafka (`9092`):

   ```bash
   docker network create food_bridge
   docker compose up -d postgres-changer kafka
   ```

   Для запуска полного локального `docker-compose.yml` вместе с двумя контейнерами сервиса (`app-changer-1` на `8080`, `app-changer-2` на `8081`):

   ```bash
   cp .env.example .env
   docker compose up -d --build
   ```

2. Запустите сервис локально в dev-режиме Quarkus (Linux/macOS):

   ```bash
   ./gradlew quarkusDev
   ```

   Windows (PowerShell):

   ```powershell
   .\gradlew.bat quarkusDev
   ```

   При старте Liquibase автоматически создаст схему `"ACC_APP_CHANGER"`, таблицы и процедуру `changer_data_account`. Если `app-dispatcher` не запущен локально, можно отключить маршрутизацию переменной `DISPATCHER_ENABLED=false`.

3. Проверьте метрики и HTTP-эндпоинт:

   ```bash
   curl http://localhost:8080/q/metrics
   curl "http://localhost:8080/api/io-msgs/latest?dir=OUT"
   ```

## Тестирование

Требуется **JDK 25**. Testcontainers и Docker не требуются: модульные тесты и `@QuarkusTest` интеграционные тесты выполняются на in-memory H2 (`MODE=PostgreSQL`, `quarkus.devservices.enabled=false`). Тест `LiveDispatcherIntegrationTest` в `src/test` автоматически пропускается через `Assumptions`, если `app-dispatcher` не запущен на `localhost:8085`.

- Модульные тесты (с генерацией отчёта JaCoCo):

  ```bash
  ./gradlew test
  ```

- Интеграционные тесты (`src/IntegrationTest`):

  ```bash
  ./gradlew integrationTest
  ```

- Полный прогон:

  ```bash
  ./gradlew test integrationTest
  ```

На Windows используйте `.\gradlew.bat` вместо `./gradlew`.
