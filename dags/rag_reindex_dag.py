"""
DAG «Инкрементальная доиндексация toy-RAG цепочки» — пилотный перенос продакшн-цепочки
(экспорт → эмбеддинги → обогащение → upsert в Qdrant → отчёт) на язык Airflow + MLflow.

Что демонстрирует (сопоставление с продом — в README ml-ops-lab):
  * extract  — инкрементальность: переиндексируются только изменённые документы
               (state-файл с контрольными суммами; в проде это боль «вручную после релиза»);
  * embed    — MLflow Tracking (params/metrics/artifacts) + Model Registry: версия
               эмбеддера регистрируется как pyfunc-модель, «миграция модели» = новая
               версия с описанием (кейс bge-small → bge-large → bge-m3 из прода);
  * enrich   — обогащение ключевыми словами (mock-шаблон; интерфейс готов под
               провайдер-агностичный llm_client, когда появится API-ключ);
  * upsert   — Qdrant через qdrant-client, retries 2× с задержкой (аналог MaxRetries прода);
  * report   — state-отчёт артефактом в MLflow + уведомление в Telegram
               (on_failure_callback — тот же канал; токен через .env, опция).

MOCK-места честно помечены и задокументированы в README (эмбеддер, LLM-обогащение).
"""

from __future__ import annotations

import hashlib
import json
import os
import time
from datetime import datetime, timedelta
from pathlib import Path

import mlflow
import mlflow.pyfunc
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from mlflow.tracking import MlflowClient
from qdrant_client import QdrantClient
from qdrant_client.models import Distance, PointStruct, VectorParams

# ------------------------------------------------------------------ конфиг

TOYDATA_DIR = Path("/opt/toydata/toys/docs")     # toy-документы (см. data/toys/make_toy_data.py)
STATE_FILE = Path("/opt/toydata/state/reindex_state.json")  # инкрементальное состояние (аналог --resume)
REPORT_DIR = Path("/opt/toydata/state/reports")

MLFLOW_EXPERIMENT = "rag-reindex"
QDRANT_COLLECTION = "toy_docs"

EMBEDDER_VERSION = "mock-hash-v1"   # MOCK: замените на "bge-m3" + sentence-transformers (README, раздел «Mock-места»)
EMBED_DIM = 64
ENRICHER_VERSION = "template-keywords-v1"  # MOCK: замените на llm_client.generate при наличии API-ключа

MLFLOW_TRACKING_URI = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000")
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333")


# ------------------------------------------------------------------ helpers

def _mock_embed(text: str, dim: int = EMBED_DIM) -> list[float]:
    """MOCK-эмбеддер: детерминированный псевдо-вектор из хэша текста (dim измерений).

    Замена на бой: sentence-transformers + BAAI/bge-m3 (1024 dim), как в проде.

    ВАЖНО — баг, исправленный 2026-12-11: первая версия считала sha256 (32 байта) и
    склеивала «диагональ» digest[:64] с digest[64:128]; второй срез всегда пуст,
    zip() отдавал 0 элементов → Qdrant отвечал 422 «dense vector must not be empty»,
    при этом embed-таск считался успешным с нулевой нормой вектора (тихий баг данных).
    Теперь вектор набирается блоками sha256(text + номер блока) и обрезается до dim,
    а размерность проверяется явно — пустой вектор физически невозможен.
    """
    if dim <= 0:
        raise ValueError(f"dim должен быть > 0, получено {dim}")
    vector: list[float] = []
    block = 0
    while len(vector) < dim:
        digest = hashlib.sha256(text.encode("utf-8") + block.to_bytes(4, "big")).digest()
        vector.extend((b / 255.0) * 2.0 - 1.0 for b in digest)  # байт → [-1, 1]
        block += 1
    vector = vector[:dim]
    if len(vector) != dim:  # защита от тихого пустого вектора
        raise RuntimeError(f"mock-эмбеддер дал {len(vector)} измерений вместо {dim}")
    return vector


class MockEmbedderPyfunc(mlflow.pyfunc.PythonModel):
    """pyfunc-обёртка mock-эмбеддера — чтобы версия в Model Registry была
    не «пустышкой», а загружаемой и предсказывающей моделью."""

    def predict(self, context, model_input):
        texts = model_input if isinstance(model_input, list) else [str(model_input)]
        return [_mock_embed(t) for t in texts]


def _extract_keywords(text: str) -> list[str]:
    """MOCK-обогащение: частотные существительные-заглушки (без внешних библиотек).

    Замена на бой: llm_client.generate(system="Извлеки ключевые слова...", user=text[:4000]).
    """
    words = [w.strip("«».,!?()—-:;").lower() for w in text.split()]
    stop = {"и", "в", "на", "не", "что", "он", "она", "они", "мы", "вы", "он а", "это", "как", "так",
            "но", "а", "to", "the", "of", "and", "для", "с", "по", "к", "от", "из", "за", "ое", "ая", "ое"}
    freq: dict[str, int] = {}
    for w in words:
        if len(w) >= 4 and w not in stop:
            freq[w] = freq.get(w, 0) + 1
    return [w for w, _ in sorted(freq.items(), key=lambda x: -x[1])[:8]]


def _send_telegram(message: str) -> None:
    """Уведомление в Telegram (on_failure_callback и успех). Без токена — только лог."""
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "")
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "")
    if not token or not chat_id:
        print(f"[telegram off] {message}")
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": message},
            timeout=15,
        )
    except requests.exceptions.RequestException as e:
        print(f"[telegram error] {e}")


def _on_failure_callback(context) -> None:
    ti = context.get("ti")
    dag_run_id = context.get("dag_run").run_id if context.get("dag_run") else "?"
    task_id = context.get("task_instance").task_id if context.get("task_instance") else "?"
    _send_telegram(
        f"🔥 DAG rag_reindex_incremental упал\n"
        f"run: {dag_run_id}\nзадача: {task_id}\n"
        f"время: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
    )


def _mlflow_run(run_name: str, task_id: str):
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    mlflow.set_experiment(MLFLOW_EXPERIMENT)
    return mlflow.start_run(run_name=f"{run_name}-{task_id}")


def _load_state() -> dict:
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    return {"checksums": {}, "last_run": None, "runs_history": []}


def _save_state(state: dict) -> None:
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(STATE_FILE)


# ------------------------------------------------------------------ tasks

def extract_task(**context) -> list[str]:
    """Шаг 1: найти изменённые/новые документы (инкрементальность)."""
    t0 = time.time()
    if not TOYDATA_DIR.is_dir():
        raise FileNotFoundError(f"Каталог toy-данных не примонтирован: {TOYDATA_DIR}")

    files = sorted(TOYDATA_DIR.glob("*.txt"))
    checksums = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in files}
    state = _load_state()
    changed = [name for name, h in checksums.items() if state["checksums"].get(name) != h]

    with _mlflow_run(context["ds_nodash"], "extract") as run:
        mlflow.log_params({
            "task": "extract",
            "total_docs": len(files),
            "state_checksums_known": len(state["checksums"]),
        })
        mlflow.log_metrics({
            "changed_docs": len(changed),
            "extract_seconds": round(time.time() - t0, 3),
        })

    context["ti"].xcom_push(key="changed_files", value=changed)
    context["ti"].xcom_push(key="checksums", value=checksums)
    print(f"extract: всего {len(files)}, изменено {len(changed)}")
    return changed


def embed_task(**context) -> int:
    """Шаг 2: эмбеддинги изменённых документов + MLflow Tracking + Model Registry."""
    t0 = time.time()
    changed: list[str] = context["ti"].xcom_pull(task_ids="extract", key="changed_files") or []

    vectors: dict[str, list[float]] = {}
    for name in changed:
        text = (TOYDATA_DIR / name).read_text(encoding="utf-8-sig")
        vectors[name] = _mock_embed(text[:8000])  # обрезка под mock-контекст

    with _mlflow_run(context["ds_nodash"], "embed") as run:
        mlflow.log_params({
            "task": "embed",
            "embedder_version": EMBEDDER_VERSION,
            "embed_dim": EMBED_DIM,
            "docs_embedded": len(vectors),
        })
        mlflow.log_metrics({
            "embed_seconds": round(time.time() - t0, 3),
            "avg_vector_norm": round(sum(sum(x * x for x in v) ** 0.5 for v in vectors.values()) / max(len(vectors), 1), 4),
        })
        # артефакт: список заэмбеженных документов (в проде — state-отчёт чанкинга)
        artifact = REPORT_DIR / f"embedded_{context['ds_nodash']}.json"
        artifact.parent.mkdir(parents=True, exist_ok=True)
        artifact.write_text(json.dumps(sorted(vectors), ensure_ascii=False, indent=2), encoding="utf-8")
        mlflow.log_artifact(str(artifact))

        # --- Model Registry: «миграция модели эмбеддингов» как новая версия ---
        # MLflow 3.x: стадии (Staging/Production) объявлены deprecated и у ModelVersion больше нет
        # атрибута .stage; идиоматичная замена — aliases. Держим alias 'champion' = «в бою»,
        # а человекочитаемое описание версии задаём через update_model_version (у log_model
        # больше нет аргумента description; он переехал в metadata/tags).
        # Регистрируем только когда реально появились векторы: прогон без изменений не должен
        # плодить по версии в день (иначе Registry превращается в свалку).
        if vectors:
            client = MlflowClient()
            model_name = "rag-embedder"
            mlflow.pyfunc.log_model(
                name="embedder",                       # MLflow 3.x: name вместо artifact_path
                python_model=MockEmbedderPyfunc(),
                registered_model_name=model_name,
                metadata={"description": f"Mock-эмбеддер {EMBEDDER_VERSION} (прототип замены на bge-m3)"},
            )
            versions = client.search_model_versions(f"name='{model_name}'")
            latest = max(versions, key=lambda v: int(v.version))
            client.update_model_version(
                model_name, latest.version,
                description=f"Mock-эмбеддер {EMBEDDER_VERSION} (прототип замены на bge-m3)",
            )
            client.set_registered_model_alias(model_name, "champion", latest.version)
            print(f"registry: версия {latest.version} модели '{model_name}' → alias champion")
            mlflow.log_params({"registry_version": latest.version, "registry_alias": "champion"})
        else:
            print("registry: изменений нет — версию модели не регистрируем")

    context["ti"].xcom_push(key="embedded_count", value=len(vectors))
    return len(vectors)


def enrich_task(**context) -> dict[str, list[str]]:
    """Шаг 3: обогащение ключевыми словами (MOCK; под замену на llm_client)."""
    t0 = time.time()
    changed: list[str] = context["ti"].xcom_pull(task_ids="extract", key="changed_files") or []

    enriched: dict[str, list[str]] = {}
    errors = 0
    for name in changed:
        try:
            text = (TOYDATA_DIR / name).read_text(encoding="utf-8-sig")
            enriched[name] = _extract_keywords(text)
        except Exception as e:  # noqa: BLE001 — считаем ошибки как в проде (метрика, не падение)
            errors += 1
            print(f"enrich error {name}: {e}")

    with _mlflow_run(context["ds_nodash"], "enrich") as run:
        mlflow.log_params({"task": "enrich", "enricher_version": ENRICHER_VERSION})
        mlflow.log_metrics({
            "enrich_seconds": round(time.time() - t0, 3),
            "enriched_docs": len(enriched),
            "enrich_errors": errors,
        })

    context["ti"].xcom_push(key="enriched", value=enriched)
    return enriched


def upsert_task(**context) -> int:
    """Шаг 4: upsert точек в Qdrant (retries даёт сам Airflow)."""
    t0 = time.time()
    changed: list[str] = context["ti"].xcom_pull(task_ids="extract", key="changed_files") or []
    enriched: dict[str, list[str]] = context["ti"].xcom_pull(task_ids="enrich", key="enriched") or {}

    client = QdrantClient(url=QDRANT_URL)
    collections = [c.name for c in client.get_collections().collections]
    if QDRANT_COLLECTION not in collections:
        client.create_collection(
            collection_name=QDRANT_COLLECTION,
            vectors_config=VectorParams(size=EMBED_DIM, distance=Distance.COSINE),
        )
        print(f"qdrant: коллекция '{QDRANT_COLLECTION}' создана")

    points = []
    for name in changed:
        text = (TOYDATA_DIR / name).read_text(encoding="utf-8-sig")
        points.append(PointStruct(
            id=int(hashlib.sha256(name.encode()).hexdigest()[:16], 16),
            vector=_mock_embed(text[:8000]),
            payload={
                "source": name,
                "snippet": text[:300],
                "keywords": enriched.get(name, []),
                "embedded_at": datetime.now().isoformat(timespec="seconds"),
            },
        ))
    if points:
        client.upsert(collection_name=QDRANT_COLLECTION, points=points)

    with _mlflow_run(context["ds_nodash"], "upsert") as run:
        mlflow.log_params({"task": "upsert", "collection": QDRANT_COLLECTION, "qdrant_url": QDRANT_URL})
        mlflow.log_metrics({
            "upsert_seconds": round(time.time() - t0, 3),
            "points_upserted": len(points),
        })

    context["ti"].xcom_push(key="upserted_count", value=len(points))
    return len(points)


def report_task(**context) -> dict:
    """Шаг 5: state-отчёт (артефакт в MLflow + файл) и уведомление."""
    ti = context["ti"]
    changed: list[str] = ti.xcom_pull(task_ids="extract", key="changed_files") or []
    checksums: dict = ti.xcom_pull(task_ids="extract", key="checksums") or {}
    embedded = ti.xcom_pull(task_ids="embed", key="embedded_count") or 0
    upserted = ti.xcom_pull(task_ids="upsert", key="upserted_count") or 0

    state = _load_state()
    report = {
        "dag_run_id": context["dag_run"].run_id,
        "logical_date": str(context["ds"]),
        "total_docs": len(checksums),
        "changed_docs": len(changed),
        "embedded": embedded,
        "upserted": upserted,
        "finished_at": datetime.now().isoformat(timespec="seconds"),
    }

    # обновляем состояние инкрементальности (успешный прогон «запоминает» checksums)
    state["checksums"] = checksums
    state["last_run"] = report
    state.setdefault("runs_history", []).append(report)
    state["runs_history"] = state["runs_history"][-50:]  # храним последние 50 прогонов
    _save_state(state)

    report_path = REPORT_DIR / f"report_{context['ds_nodash']}.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")

    with _mlflow_run(context["ds_nodash"], "report") as run:
        mlflow.log_params({"task": "report"})
        mlflow.log_metrics({
            "changed_docs": len(changed),
            "upserted_points": upserted,
        })
        mlflow.log_artifact(str(report_path))

    _send_telegram(
        f"✅ rag_reindex_incremental: обработано {len(changed)} док. "
        f"(всего {len(checksums)}), upserted {upserted}"
    )
    return report


# ------------------------------------------------------------------ DAG

default_args = {
    "owner": "ml-ops-lab",
    "retries": 2,                          # аналог MaxRetries=3 из продакшн-оркестратора
    "retry_delay": timedelta(minutes=1),   # аналог паузы 10 мин (тут короче — пилот)
    "start_date": datetime(2026, 1, 1),
    "on_failure_callback": _on_failure_callback,
}

with DAG(
    dag_id="rag_reindex_incremental",
    description="Инкрементальная доиндексация toy-RAG: extract → embed → enrich → upsert → report",
    schedule="0 3 * * *",   # ежедневно в 03:00 — «периодическая доиндексация» вместо ручной после релиза
    catchup=False,          # не догонять пропущенные расписания (пилот)
    max_active_runs=1,      # один прогон за раз (аналог блокировки ручного процесса в проде)
    default_args=default_args,
    tags=["rag", "pilot", "mlflow", "qdrant"],
) as dag:
    t_extract = PythonOperator(task_id="extract", python_callable=extract_task)
    t_embed = PythonOperator(task_id="embed", python_callable=embed_task)
    t_enrich = PythonOperator(task_id="enrich", python_callable=enrich_task)
    t_upsert = PythonOperator(task_id="upsert", python_callable=upsert_task)
    t_report = PythonOperator(task_id="report", python_callable=report_task)

    t_extract >> t_embed >> t_enrich >> t_upsert >> t_report