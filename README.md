# ml-ops-lab — Airflow + MLflow: пилотный перенос продакшн-цепочки

Закрытие пункта вакансии Ингосстрах «Опыт работы с Python, **MLflow, Airflow**» через перевод
уже имеющегося продакшн-опыта на язык этих инструментов (принцип: не учить с нуля — показать,
что концепции знакомы из прода).

## Что поднимает `docker compose up -d`

| Сервис | Роль | Порт |
|---|---|---|
| **Airflow** (`apache/airflow:2.10.5`, standalone, sqlite) | Оркестрация DAG `rag_reindex_incremental` по cron `0 3 * * *` | http://localhost:8085 |
| **MLflow** (tracking + Model Registry, sqlite + артефакты в volume) | Эксперимент `rag-reindex`: params/metrics/артефакты каждого шага; версия эмбеддера как pyfunc-модель в Registry | http://localhost:15000 |
| **Qdrant** | Векторное хранилище toy-документов (`toy_docs`, 64 dim, cosine) | http://localhost:6335 |

> **Порты Qdrant.** На хосте уже работает нативный Qdrant другого проекта (`qdrant.exe`, слушает
> `127.0.0.1:6333/6334`). Docker публиковал `0.0.0.0:6333`, Windows резолвит `localhost` в `::1`
> раньше `127.0.0.1` — и `localhost:6333` попадал в лабораторный контейнер, а не в нативный сервис.
> Поэтому лабораторный Qdrant выведен на хост-порты **6335 (http) / 6336 (grpc)**; внутри compose
> DAG по-прежнему ходит по сервисному имени `http://qdrant:6333`.

Данные переживают пересоздание контейнеров (named volumes: `airflow-home`, `mlflow-data`, `qdrant-data`).
Важно: `airflow-home` монтируется в **`/opt/airflow`** (= `AIRFLOW_HOME` образа), иначе sqlite БД Airflow
и `logs/` живут в слое контейнера и история ранов обнуляется при каждом пересоздании.

## DAG: extract → embed → enrich → upsert → report

1. **extract** — инкрементальность: state-файл с sha256-суммами; переиндексируются только
   новые/изменённые документы (в проде — ручная доиндексация после релиза; здесь — cron раз в сутки);
2. **embed** — MOCK-эмбеддер (детерминированный hash-вектор, 64 dim) + логирование в MLflow +
   регистрация версии модели `rag-embedder` в Registry с **alias `champion`** («миграция модели»
   = новая версия + переключение alias — кейс bge-small → bge-large → bge-m3 из прода; в MLflow 3.x
   стадии `Production`/`Staging` deprecated, живём на aliases);
3. **enrich** — MOCK-обогащение (частотные ключевые слова; интерфейс готов под провайдер-агностичный
   `llm_client` из соседней лаборатории — заменится на LLM-вызов при появлении API-ключа);
4. **upsert** — точки в Qdrant (`qdrant-client`); ретраи 2× с задержкой 1 мин даёт Airflow
   (аналог `MaxRetries=3`/10 мин продакшн-оркестратора);
5. **report** — state-отчёт артефактом в MLflow + файл + Telegram-уведомление (токен через `.env`, опция);
   при провале — `on_failure_callback` шлёт то же уведомление с именем упавшей задачи.

## Быстрый старт

```powershell
cd C:\WorkArea\ai-career-labs\ml-ops-lab
Copy-Item .env.example .env    # опционально: Telegram-токен
python data\toys\make_toy_data.py   # 30 синтетических «страховых» документов
docker compose up -d
# дождаться готовности (первый старт качает образы + pip install mlflow/qdrant-client в контейнере):
docker compose logs -f airflow    # искать строку с паролем admin-пользователя
```

- Airflow UI: http://localhost:8085 (логин `admin`; пароль — в логах контейнера при первом старте,
  `airflow standalone` генерирует его сам); хост-порт **8085**, т.к. 8080 занят wslrelay;
- Trigger DAG вручную: UI → DAG `rag_reindex_incremental` → ▶ Trigger DAG;
- MLflow UI: http://localhost:15000 (эксперимент `rag-reindex`, Models → `rag-embedder`);
- Проверка инкрементальности: изменить любой `data\toys\docs\doc_XXXX.txt` и.triggerнуть DAG снова —
  в логах extract будет ровно 1 изменённый документ;
- Остановка: `docker compose down` (данные в volumes сохранятся; `down -v` удалит всё).

## Таблица соответствий «Airflow/MLflow ↔ мой продакшн» (главный артефакт для интервью)

| Продакшн (руками) | Здесь (индустриальный аналог) |
|---|---|
| 12-шаговый оркестратор `Step-*.ps1` | DAG из 5 тасков (`PythonOperator`), зависимости `>>` |
| `MaxRetries=3`, пауза 10 мин | `retries=2`, `retry_delay=1min` в `default_args` |
| Ингест с чекпоинтами и `--resume` | state-файл checksums + XCom; повторный прогон продолжает с места сбоя |
| «Инкрементальная индексация вручную после релиза» | cron `0 3 * * *`, `catchup=False`, `max_active_runs=1` |
| История миграций эмбедеров (e5-small → bge-large → bge-m3, переэмбединг 11.5M точек) | MLflow Model Registry: версии `rag-embedder` + alias `champion` и описаниями миграций |
| Уведомления об ингесте (свои боты) | `on_failure_callback` + успех → Telegram через тот же aiogram-бот |
| State-отчёты `.enrich_*` | Артефакты прогонов в MLflow + `state/reports/*.json` |

## Mock-места (честно и задокументировано)

| Mock | Боевая замена |
|---|---|
| `_mock_embed` — hash-вектор 64 dim | `sentence-transformers` + `BAAI/bge-m3` (1024 dim, уже есть в HF-кэше `D:\LLM\cache_huggingface`); менять `EMBED_DIM`, переиндексация коллекции |
| `_extract_keywords` — частотный шаблон | `llm_client.generate()` из `lora-call-protocol-lab` (Claude/GPT/Gemini — провайдер-агностично), `ENRICHER_VERSION` → `llm-v1` |
| Airflow standalone + sqlite/SequentialExecutor | Официальный docker-compose Apache Airflow (Celery/Kubernetes executor, postgres) — для нагрузок; пилоту достаточно |

## Скриншоты работающего стенда

| | |
|---|---|
| ![Airflow: список DAG](docs/img/airflow_dags.png) | ![Airflow: граф DAG](docs/img/airflow_dag_graph.png) |
| DAG `rag_reindex_incremental`, 4 успешных рана | Граф из 5 задач, последний рана — success |
| ![MLflow: раны эксперимента](docs/img/mlflow_runs.png) | ![MLflow: Registry](docs/img/mlflow_registry.png) |
| Эксперимент `rag-reindex`: 20 ранов за два прогона | `rag-embedder`: версии 1–2, alias `champion` на v2 |

**История ранов (проверено через API):** `scheduled__2026-12-10T03:00` — success (после фиксов),
`scheduled__2026-12-11T03:00` — **success, запущен самим cron'ом в 03:00** (то есть расписание
реально работает без ручного триггера), `manual_010` — success (честный no-op, changed=0),
`manual_011` — success после правки одного документа (changed=1, embedded=1, upserted=1).
Итого 4 успешных рана, 20 MLflow-ранов (5 тасков × 4 прогона).

## Формулировка для интервью

«В проде оркестрация есть: 12-шаговый оркестратор с ретраями, ингест с чекпоинтами и resume.
Airflow/MLflow для меня не новые концепции — я перенёс свою цепочку в них как pet-проект:
DAG с инкрементальной доиндексацией, MLflow-трекинг каждого шага, Model Registry под миграции
эмбеддеров, Telegram-колбэки. Вот репозиторий и таблица соответствий с проде».