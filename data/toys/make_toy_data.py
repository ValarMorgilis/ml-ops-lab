r"""
Генератор toy-документов для DAG rag_reindex_incremental.

Создаёт 30 синтетических «страховых» документов (договоры/заявления/полисы —
авторский текст, без лицензионных ограничений) в data/toys/docs/.
Повторный запуск идемпотентен: существующие файлы не перезаписываются,
новые добавляются. Для проверки инкрементальности DAG'а измените любой файл —
следующий прогон переиндексирует только его.

Запуск:  python make_toy_data.py [--count 30]
"""

from __future__ import annotations

import argparse
import random
from pathlib import Path

OUT_DIR = Path(__file__).parent / "docs"

CLIENTS = ["ООО «Ромашка»", "ИП Петров А.В.", "АО «Восход»", "ООО «СтройГарант»",
           "ИП Сидорова М.К.", "ООО «ТехноПарк»", "АО «Меркурий»", "ООО «Финансист»"]
RISKS = ["автоКАСКО", "страхование имущества", "ответственность перед третьими лицами",
         "страхование сотрудников от НС", "кибер-риск", "страхование профессиональной ответственности"]
REGIONS = ["Москва", "Санкт-Петербург", "Казань", "Новосибирск", "Екатеринбург", "Нижний Новгород"]
DECISIONS = ["продлить на тех же условиях", "пересчитать тариф с учётом убыточности",
             "запросить additional документы по объекту", "отказать в связи с истёкшим сроком",
             "согласовать индивидуальный тариф"]


def make_doc(i: int, rng: random.Random) -> str:
    client = rng.choice(CLIENTS)
    risk = rng.choice(RISKS)
    region = rng.choice(REGIONS)
    number = f"{rng.randint(100000, 999999)}/{rng.randint(2024, 2026)}"
    amount = rng.choice(["1 250 000", "380 500", "12 400 000", "97 800", "2 130 000"])
    premium = rng.choice(["18 400", "5 620", "134 900", "1 270", "27 350"])
    decision = rng.choice(DECISIONS)
    return (
        f"Договор страхования № {number} (дело {i:04d}).\n\n"
        f"Страхователь: {client}, регион деятельности — {region}. "
        f"Предмет страхования: {risk}. Страховая сумма: {amount} руб. "
        f"Премия по договору: {premium} руб. Срок действия: с 01.02.2026 по 31.01.2027.\n\n"
        f"История обращений: за отчётный период зафиксировано {rng.randint(0, 3)} "
        f"страховых событий; выплаты составили {rng.choice(['0', '85 000', '412 000'])} руб. "
        f"Коэффициент бонус-малус пересмотрен в сторону {rng.choice(['увеличения', 'снижения'])}.\n\n"
        f"Результат рассмотрения на комитете: {decision}. "
        f"Ответственный менеджер — отдел {rng.choice(['корпоративного', 'розничного', 'перестраховочного'])} "
        f"страхования. Документ подлежит включению в единый реестр договоров и "
        f"периодической переиндексации в поисковой системе корпоративных знаний."
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=30)
    args = parser.parse_args()

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    rng = random.Random(42)
    created = 0
    for i in range(1, args.count + 1):
        path = OUT_DIR / f"doc_{i:04d}.txt"
        if path.exists():
            continue
        path.write_text(make_doc(i, rng), encoding="utf-8")
        created += 1
    total = len(list(OUT_DIR.glob("*.txt")))
    print(f"Создано новых: {created}, всего документов в {OUT_DIR}: {total}")


if __name__ == "__main__":
    main()