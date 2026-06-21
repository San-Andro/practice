# Распределённый брокер сообщений (Go)

Минималистичный распределённый брокер сообщений с файловым хранилищем, без внешних БД.

## Архитектура

- **Сервис-Брокер (СБ)** — `cmd/broker` — порт `8080`
  - `POST /publish?topic=name` — append-only запись в `storage/topics/{topic}.log`
  - `GET /consume?topic=name&offset=X&limit=Y` — чтение порции сообщений
  - `POST /ack` — простой broker-level ACK
- **Менеджер Очередей (МО)** — `cmd/manager` — порт `8081`
  - `POST /offset/get` — выдача офсета (балансировка внутри группы)
  - `POST /offset/commit` — фиксация ACK
  - `GET /status` — статус топиков, групп и lag
- **SDK** — `pkg/sdk` — клиент для издателя и подписчика

## Быстрый старт (локально)

```bash
# Терминал 1 — брокер
go run ./cmd/broker

# Терминал 2 — менеджер
go run ./cmd/manager

# Терминал 3 — подписчик
go run ./examples/consumer

# Терминал 4 — издатель
go run ./examples/publisher
```

Переменные окружения:

| Переменная | По умолчанию | Описание |
|---|---|---|
| `BROKER_URL` | `http://localhost:8080` | URL брокера |
| `MANAGER_URL` | `http://localhost:8081` | URL менеджера |
| `GROUP_ID` | `default-group` | ID группы подписчиков |
| `TOPIC` | `orders` | Имя топика |
| `STORAGE_DIR` | `storage` | Каталог хранения |

## Docker Compose

```bash
# Запуск СБ и МО
docker compose up --build

# Запуск с клиентами (2 подписчика + издатель)
docker compose --profile clients up --build
```

## Тест-кейсы

### 1. Data Safety (сообщения не теряются)

```bash
# Опубликовать сообщение
curl -X POST "http://localhost:8080/publish?topic=orders" -d "msg-1"

# Убить брокер (Ctrl+C или kill -9 <pid>) и перезапустить
go run ./cmd/broker

# Прочитать сообщение
curl "http://localhost:8080/consume?topic=orders&offset=0&limit=10"
# Ожидание: {"messages":["msg-1"],...}
```

Сообщение сохраняется в `storage/topics/orders.log` с `fsync` после каждой записи.

### 2. Load Balancing (без дублирования в группе)

```bash
# Терминал A
GROUP_ID=workers CONSUMER_NAME=c1 go run ./examples/consumer

# Терминал B
GROUP_ID=workers CONSUMER_NAME=c2 go run ./examples/consumer

# Публикация 4 сообщений
for i in 1 2 3 4; do
  curl -X POST "http://localhost:8080/publish?topic=orders" -d "msg-$i"
done
```

Ожидание: `c1` и `c2` получают разные сообщения (офсеты 0,1,2,3 распределяются через МО).

Проверка статуса:

```bash
curl http://localhost:8081/status
```

### 3. Restart from Offset

```bash
# Запустить подписчика, опубликовать 3 сообщения, дождаться обработки 2
# Остановить подписчика (Ctrl+C), опубликовать ещё 2 сообщения
# Перезапустить подписчика с тем же GROUP_ID

curl http://localhost:8081/status
# committed отражает последний ACK; подписчик продолжит с новых офсетов
```

### 4. Multiple Groups (независимые офсеты)

```bash
GROUP_ID=group-a go run ./examples/consumer &
GROUP_ID=group-b go run ./examples/consumer &

curl -X POST "http://localhost:8080/publish?topic=orders" -d "shared-msg"
```

Ожидание: обе группы независимо читают топик с офсета 0.

## API примеры

```bash
# Получить офсет
curl -X POST http://localhost:8081/offset/get \
  -H "Content-Type: application/json" \
  -d '{"topic":"orders","group":"workers"}'

# Закоммитить офсет
curl -X POST http://localhost:8081/offset/commit \
  -H "Content-Type: application/json" \
  -d '{"topic":"orders","group":"workers","offset":3}'

# Статус
curl http://localhost:8081/status
```

## Структура проекта

```
cmd/broker/main.go          # Сервис-Брокер
cmd/manager/main.go         # Менеджер Очередей
pkg/sdk/sdk.go              # SDK (Publisher / Consumer)
examples/publisher/main.go  # Пример издателя
examples/consumer/main.go   # Пример подписчика
internal/broker/            # Логика брокера
internal/manager/           # Логика менеджера
storage/
  topics/{topic}.log        # Сообщения топиков
  offsets.json              # Офсеты: topic -> group -> offset
```
