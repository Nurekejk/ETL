# ETL: Airflow + ClickHouse (Docker)

## 1. Генерация данных

### `events.csv`
Содержит события пользователей в приложении:
| Column        | Type       | Описание |
|---------------|------------|-----------|
| event_id      | UInt64     | уникальный идентификатор события (допускаются дубли для проверки дедупликации) |
| event_ts      | DateTime   | время события (допускаются пустые значения) |
| user_id       | UInt64     | пользователь |
| merchant_id   | UInt64     | магазин |
| event_type    | String     | open / add_to_cart / purchase |
| amount        | String/Float | сумма покупки (как строка для проверки приведения типов) |
| updated_at    | DateTime   | время обновления записи (для дедупликации) |

### `users.csv`
| Column        | Type       | Описание |
|---------------|------------|----------|
| user_id       | UInt64     | идентификатор пользователя |
| city          | String     | город |
| created_at    | DateTime   | дата регистрации |

---

## 2. Как запустить окружение

### Требования
- Docker
- Docker Compose

### Запуск
docker-compose up -d

### проверка конейтнеров
docker ps

http://localhost:8080
login: admin
password: admin

### включаем тумблер и делаем тригер даг
DAG: etl_clickhouse_pipeline

### Проверка в ClickHouse
SELECT * FROM raw.events_raw LIMIT 5;
SELECT * FROM stg.events ORDER BY event_ts, event_id;
SELECT * FROM dm.merchant_daily ORDER BY event_date, merchant_id, city;