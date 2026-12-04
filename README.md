# Cloud Architectures Capstone — Milestone 3

## Огляд проєкту

Цей проєкт — розподілене key-value сховище в пам’яті, доступне через REST API. Coordinator приймає клієнтські запити, зберігає metadata таблиць і маршрутизує операції над записами до shard-сервісів. Кожен запис належить одному shard’у, обраному за назвою таблиці та ключем запису.

Поточна реалізація підтримує створення таблиць і операції CREATE, READ,
EXISTS та DELETE над записами. Кожен logical shard має leader і два follower-и;
leader зберігає журнал подій на disk, а followers відновлюються з останнього
збереженого offset. Coordinator реалізує строгі кворумні читання `R = 3`.

## Архітектура

Розгортання Docker Compose містить Coordinator і два replica set-и:

- **Coordinator** (`coordinator`, порт `8000`) надає клієнтський API, приймає реєстрацію shard’ів і маршрутизує запити до записів.
- **Replica set `shard-1`**: `shard-1-leader`, `shard-1-follower-1` і
  `shard-1-follower-2`.
- **Replica set `shard-2`**: `shard-2-leader`, `shard-2-follower-1` і
  `shard-2-follower-2`.

Shard-контейнери доступні лише у внутрішній Docker-мережі; єдиний зовнішній
API — Coordinator на порту `8000`.

Під час запуску кожна репліка реєструє `logicalShardId`, `replicaId`, роль і
внутрішній URL у Coordinator, повторюючи спробу кожні три секунди до успішної
реєстрації. Coordinator підтримує кільце consistent hashing на SHA-256, у яке
додаються лише logical shard-и. Кожен logical shard має 64 virtual nodes; для
операцій над записами routing key має формат `tableName:key`. Записи
спрямовуються до leader відповідного replica set. Leader записує кожну зміну
до durable JSONL-журналу з монотонними `offset` і `version`; followers кожну
секунду отримують із leader лише події після власного `lastAppliedOffset`.
Стан репліки, журнал leader і offsets follower-ів лежать в окремих Docker
volumes. Для `GET` та `HEAD` Coordinator виконує строгий кворумний read
`R = 3`: паралельно опитує всі три репліки, повертає стан із найбільшою
`version` і повертає `503`, якщо хоча б одна репліка не відповіла. За однакової
версії tombstone має перевагу над значенням.

Оголошений `partitionKey` у цьому milestone є metadata таблиці; для маршрутизації використовується поле `key` запису разом із назвою таблиці.

## Локальний запуск

Передумови: Docker Engine з плагіном Docker Compose і `curl`.

У корені репозиторію зберіть і запустіть Coordinator та обидва shard’и:

```bash
docker compose up --build -d
docker compose ps
```

Перед надсиланням запитів до записів переконайтеся, що всі репліки зареєстровані:

```bash
curl --fail http://localhost:8000/shards
```

У відповіді мають бути шість `replicaId` (по одному leader і два follower для
`shard-1` та `shard-2`). Щоб зупинити локальний стек:

```bash
docker compose down
```

## API-ендпоїнти

Усі наведені нижче клієнтські приклади використовують Coordinator за адресою `http://localhost:8000`.

| Операція | Метод і шлях | Успішна відповідь |
|---|---|---:|
| Створити таблицю | `POST /tables` | `201 Created` |
| Створити запис | `POST /tables/{tableName}/records` | `201 Created` |
| Прочитати запис | `GET /tables/{tableName}/records/{key}` | `200 OK` |
| Перевірити існування запису | `HEAD /tables/{tableName}/records/{key}` | `200 OK` |
| Видалити запис | `DELETE /tables/{tableName}/records/{key}` | `204 No Content` |
| Отримати список зареєстрованих shard’ів | `GET /shards` | `200 OK` |
| Знайти shard для ключа | `GET /shards/lookup/{key}` | `200 OK` |
| Зареєструвати shard | `POST /shards/register` | `201 Created` |

Створіть таблицю та запис:

```bash
curl --fail -X POST http://localhost:8000/tables \
  -H 'Content-Type: application/json' \
  -d '{"name":"products","partitionKey":"productId"}'

curl --fail -X POST http://localhost:8000/tables/products/records \
  -H 'Content-Type: application/json' \
  -d '{"key":"product_101","value":{"name":"Laptop"}}'
```

Прочитайте запис, перевірте його існування та видаліть його:

```bash
curl --fail http://localhost:8000/tables/products/records/product_101
curl --fail --head http://localhost:8000/tables/products/records/product_101
curl --fail -X DELETE http://localhost:8000/tables/products/records/product_101
```

Після видалення цей запит поверне `404 Not Found`:

```bash
curl --include http://localhost:8000/tables/products/records/product_101
```

Описаний контракт таблиць і записів дивіться у [`specs/openapi.yaml`](specs/openapi.yaml).

## Розгортання в AWS

[`cloudformation.yaml`](cloudformation.yaml) створює один EC2 instance із тим самим стеком Docker Compose. Під час bootstrap він встановлює Docker і Git, завантажує Docker Compose, клонує публічний GitHub-репозиторій, переданий через `RepositoryUrl`, і запускає `docker-compose up -d --build`.

Шаблон створює security group, який відкриває лише порт Coordinator `8000` для `AllowedClientCidr`. Порти shard’ів не відкриваються. Використовується Amazon Linux 2023 AMI із публічного параметра SSM, а типовий тип instance — `t3.small`.

Запустіть розгортання з кореня репозиторію, підставивши URL свого публічного репозиторію та поточний public IPv4 CIDR:

```bash
aws cloudformation deploy \
  --template-file cloudformation.yaml \
  --stack-name milestone2-sharding \
  --parameter-overrides \
    RepositoryUrl=https://github.com/OWNER/REPOSITORY.git \
    AllowedClientCidr=203.0.113.10/32
```

Отримуйте актуальний URL Coordinator зі stack output, а не зберігайте public IP-адресу:

```bash
API_URL=$(aws cloudformation describe-stacks \
  --stack-name milestone2-sharding \
  --query "Stacks[0].Outputs[?OutputKey=='ApiUrl'].OutputValue" \
  --output text)

curl --fail "$API_URL"
```

Перед тестуванням зачекайте, поки завершиться bootstrap EC2. Його лог записується на instance у `/var/log/milestone2-bootstrap.log`.

## Тестування

### Локальна інтеграційна перевірка

Запустіть стек Compose, як описано вище, переконайтеся через `GET /shards`, що
зареєстровані шість реплік, а потім послідовно виконайте API-команди з
попереднього розділу. Вони перевіряють CREATE, READ, EXISTS, DELETE і
очікуваний `404` при читанні після DELETE. CI додатково перевіряє, що запис
leader з'являється на follower-і.

### Перевірка в AWS

Розгортання CloudFormation було успішно перевірено: Coordinator доступний на порту `8000`, а обидва shard’и зареєстровані. Операції CREATE, READ, EXISTS і DELETE успішно виконалися через Coordinator; наступне читання після DELETE повернуло `404 Not Found`.

## Результати benchmark

Зафіксований результат у [`benchmarks/results-m2.txt`](benchmarks/results-m2.txt) — це **READ-only baseline, а не повний YCSB Workload A**. Конфігурація використовує REST binding із 1 000 попередньо створених записів у пам’яті, 5 000 операцій READ, одним клієнтським потоком, uniform request distribution і двома shard’ами за Coordinator. У ньому немає write або read-modify-write операцій.

| Метрика | Результат |
|---|---:|
| Throughput | 284.97 ops/sec |
| Runtime | 17.546 s |
| Середня READ latency | 3.480 ms |
| P50 READ latency | 3.025 ms |
| P95 READ latency | 5.511 ms |
| P99 READ latency | 7.671 ms |
| Успішні читання | 5,000 |
| Невдалі читання | 0 |

Відтворювані налаштування workload і примітки до benchmark містяться у [`benchmarks/read.properties`](benchmarks/read.properties) та [`benchmarks/README.md`](benchmarks/README.md).

## CI/CD

GitHub Actions реалізовано як CI у [`.github/workflows/ci.yml`](.github/workflows/ci.yml). Він запускається для кожного push і pull request, отримує код репозиторію, збирає Docker images, запускає сервіси Compose, чекає на реєстрацію обох shard’ів і перевіряє створення таблиці, створення запису та читання запису через Coordinator. У разі помилки він збирає логи Compose і завжди зупиняє стек.

Наразі **автоматичний CD workflow відсутній**: GitHub Actions не розгортає цей застосунок в AWS.

### Стратегія CD-розгортання (запропоновано, не реалізовано)

Запропонований CD-потік запускається лише після успішного CI job для push у `main`. GitHub Actions мав би автентифікуватися тимчасовими AWS Academy credentials, оновити CloudFormation stack `milestone2-sharding` і тимчасово дозволити public IP-адресі GitHub runner доступ до EC2 через SSH-порт `22`. Потім він підключався б до instance, переключався на commit, що пройшов тестування, запускав `/usr/local/bin/docker-compose up -d --build` у `/opt/milestone2` і перевіряв реєстрацію обох shard’ів. Workflow видаляв би тимчасове SSH-правило в cleanup-кроці, який завжди запускається.

Цей підхід потребує тимчасових AWS credentials з правами для CloudFormation і EC2 security group, а також EC2 key pair, private key якого зберігається як GitHub secret. Його не реалізовано, оскільки AWS Academy середовище наразі не надає потрібного доступу до Systems Manager, а тимчасові credentials і IAM permissions треба перевірити до ввімкнення SSH-based deployment. Поточне CloudFormation deployment залишається підтримуваним способом розгортання.

## Записи архітектурних рішень (ADR)

- [ADR-001: API Protocol and Format](docs/adr/001-api-protocol.md)
- [ADR-002: Sharding Strategy](docs/adr/002-sharding-strategy.md)
- [ADR-003: Partition Key Strategy](docs/adr/003-partition-key-strategy.md)
- [ADR-004: Реплікація та довговічність даних (Milestone 3)](docs/adr/004-replication-and-durability.md)

