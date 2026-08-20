# Resource 2

Сервис из двух частей:

1. **Мониторинг Telegram** — сбор сообщений выбранных каналов/групп и их
   анализ через DeepSeek по заданным промптам. Результаты анализа
   сохраняются как `conclusion` профиля пользователя.
2. **Обмен ресурсами (LETS)** — сервис взаимного обмена ресурсами и
   услугами по принципу [Local Exchange Trading System](https://en.wikipedia.org/wiki/Local_exchange_trading_system):
   участники ведут баланс в общем счётном кредите сообщества вместо денег.
   - **Участники** — регистрация с именем, контактом, описанием и
     (опционально) привязкой к Telegram ID.
   - **Предложения** — что участник готов предложить сообществу
     (услуга/товар, категория, цена в кредитах).
   - **Запросы** — что участнику нужно от сообщества.
   - **Обмен** — запись сделки между двумя участниками: у одного баланс
     кредитов увеличивается, у другого уменьшается на ту же сумму.
     История обменов — открытый бухгалтерский журнал (ledger).

## Backend

FastAPI + PostgreSQL (`asyncpg`), Telethon для Telegram, `openai` SDK для
DeepSeek. Точка входа — `backend/app/app.py`, домены разложены по
`storage/` (репозитории) и `api/` (роутеры). REST API документирован в
`/docs` (Swagger) и `/redoc`.

Основные группы эндпоинтов:
- `/api/channels/*`, `/api/users/*`, `/api/prompts/*` — мониторинг Telegram.
- `/api/lets/*` — обмен ресурсами:
  - `POST /api/lets/members`, `GET /api/lets/members`, `GET /api/lets/members/{id}`
  - `POST /api/lets/offers`, `GET /api/lets/offers`, `PATCH/DELETE /api/lets/offers/{id}`
  - `POST /api/lets/wants`, `GET /api/lets/wants`, `PATCH/DELETE /api/lets/wants/{id}`
  - `POST /api/lets/transactions`, `GET /api/lets/transactions`

## Frontend

Vue 3 + Vite. `App.vue` содержит переключатель между разделом мониторинга
Telegram и разделом обмена ресурсами (`LetsExchange.vue`).

## Запуск

```bash
cp .env.example .env  # заполнить переменные
docker compose up --build
```

Backend — `http://localhost:8000`, frontend — `http://localhost:5173`.
