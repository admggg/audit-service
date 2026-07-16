# Audit Service

Микросервис для сбора и анализа пользовательских действий (аудит).
События сохраняются в PostgreSQL и публикуются в Apache Kafka, что позволяет
перечитывать историю для аналитики.

## Стек

- **Go** — язык сервиса
- **PostgreSQL** — хранение событий и агрегатов
- **Apache Kafka** — шина сообщений (топик `user-actions`, 3 партиции)
- **Docker Compose** — запуск всей инфраструктуры
- **Swagger** — документация API

## Архитектура

- **API** (`cmd/api`) — принимает HTTP-запросы, пишет события в PostgreSQL
  и публикует их в Kafka с ключом `user_id`.
- **Worker** (`cmd/worker`) — читает Kafka из группы `analytics-group`,
  раз в 5 минут агрегирует действия за последний час и пишет их в таблицу
  `stats_cache`, коммитя оффсеты только после успешной записи.

## Запуск

```bash
docker compose up -d --build
```

После старта доступны:

- API — <http://localhost:8080>
- Swagger UI — <http://localhost:8080/swagger/index.html>
- Kafka UI — <http://localhost:8081>

## Эндпоинты

| Метод | Путь | Описание |
|-------|------|----------|
| POST | `/api/audit` | Записать действие пользователя |
| GET | `/api/audit` | История действий (фильтры + пагинация) |
| GET | `/api/stats` | Сводная статистика (`group_by=action` или `day`) |
| POST | `/api/admin/rebuild-stats` | Пересчитать статистику из Kafka за период |

## Полезные команды

```bash
make up          # docker compose up -d
make down        # docker compose down
make swagger     # перегенерировать документацию Swagger
make migrate-up  # применить миграции БД
```
