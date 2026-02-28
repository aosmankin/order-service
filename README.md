# Order Service

Микросервис для хранения данных о заказах.

## Стек

- Go
- PostgreSQL
- Kafka
- Docker

## Цель

Целью данной работы является написание простого микросервиса на Go с использованием Docker, Kafka, Postgres. В данной работе я старался придерживаться архитектуры REST API.

## Запуск

Поднимаем Kafka и PostgreSQL:

```bash
docker-compose up -d
```

Запускаем сервис:

```bash
go run cmd/service/main.go
```

Сервер будет доступен на `http://localhost:8081`.

## Генерация тестовых заказов

```bash
go run cmd/producer/main.go N
```
где N - число генерируемых заказов для отправки в Kafka.

