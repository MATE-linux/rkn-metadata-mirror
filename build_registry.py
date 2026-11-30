"""build_registry.py — снапшот реестра РКН (blockedin.org) -> registry.sqlite.gz

Замена первой версии скрипта: первая версия сохраняла из API только домен
и название органа (authority.name), выбрасывая дату внесения, дату и номер
решения, IP-адреса и URL.

Что даёт снапшот (https://blockedin.org/api/v3/snapshot/):
  {
    "2026-11-29": [                       # ключ — дата выгрузки
        {
          "appearDate":    "16-01-2026",  # дата внесения записи в реестр
          "applyDate":     "16-01-2026",  # дата вступления в силу
          "authority":     {"id": 189, "name": "ФНС"},
          "decisionDate":  "12-01-2026",  # дата решения
          "decisionNumber":"2-6-14/2026-01-02-13877-АИ",
          "domains":       ["*.1win-x9hjd.buzz"],
          "entryType":     "1",
          "id":            9288010,       # номер записи реестра РКН
          "ips":           ["104.21.14.70", "2606:4700:3032::ac43:9e28"],
          "status":        "1",
          "urls":          []
        }, ...
    ], ...
  }

Схема базы v2 (расширяет v1: старые колонки на месте, приложение с любой
версией кода работает с любой версией дампа):
  domains(domain TEXT PRIMARY KEY, block_type TEXT, reason TEXT,
          decision_date TEXT,   -- дата решения, ISO yyyy-mm-dd
          appear_date   TEXT,   -- дата внесения, ISO yyyy-mm-dd
          decision_number TEXT) -- номер решения
  meta(key TEXT PRIMARY KEY, value TEXT)  -- source_url/dump_updated/...

Даты хранятся в ISO (сортируются лексикографически: MAX(appear_date) —
самая свежая запись, это «данные реестра от ...» в статусе приложения).

Wildcard-домены ("*.dom.ru") НЕ разворачиваются: строка остаётся с "*.",
приложение само ищет wildcard-записи при проверке поддоменов — так
семантика реестра (домен закрыт wildcard-ом) не теряется.

Флаги (переменные окружения, 1/0):
  RKN_INCLUDE_IPS=0   (по умолчанию 0) — колонка ips TEXT, адреса через "|"
  RKN_INCLUDE_URLS=0  (по умолчанию 0) — колонка urls TEXT, адреса через "|"

IP и URL по умолчанию выкл.: файл обязан оставаться < 100 МБ (жёсткий лимит
GitHub на размер файла в репозитории, без LFS). С датами и номерами решений
файл выходит ~85-95 МБ; с IP/URL будет заметно больше — включай только для
локальной сборки или заливай asset-ом в GitHub Releases (лимит 2 ГБ).

Запуск:  python build_registry.py   (в корне репо, результат: registry.sqlite.gz)
"""

import asyncio
import copy
import gzip
import os
import sqlite3
from datetime import datetime

import aiohttp

SNAPSHOT_URL = "https://blockedin.org/api/v3/snapshot/"
OUTPUT_FILE = "registry.sqlite.gz"
DB_PATH = "registry.sqlite"

# См. комментарий к флагам в шапке файла
INCLUDE_IPS = os.environ.get("RKN_INCLUDE_IPS", "0") == "1"
INCLUDE_URLS = os.environ.get("RKN_INCLUDE_URLS", "0") == "1"

BLOCK_TYPE = "registry"
DEFAULT_REASON = "Внесён в реестр запрещённых сайтов"

# Защита от патологического раздутия строк при слиянии повторных записей
MAX_REASON_CHARS = 300
MAX_DECISION_NUMBERS = 3

# Лимит GitHub на файл в репозитории
GITHUB_WARN_MB = 95.0

_BASE_EMPTY = {
    "reasons": [],
    "numbers": [],
    "decision_dates": [],
    "appear_dates": [],
    "ips": [],
    "urls": [],
}


def to_iso_date(value) -> str:
    """'16-01-2026' -> '2026-01-16'. Неизвестный формат -> строка как есть."""
    s = str(value or "").strip()
    if not s:
        return ""
    for fmt in ("%d-%m-%Y", "%d.%m.%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(s, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return s


def clean_domain(raw) -> str:
    """Чистка домена: пробелы, lower, срез http(s):// и путей.

    Wildcard сохраняется ("*.dom.ru" остаётся как есть) — приложение само
    ищет wildcard-записи при проверке поддоменов.
    """
    domain = str(raw or "").strip().lower()
    if domain.startswith(("http://", "https://")):
        domain = domain.split("://", 1)[1].split("/")[0]
    if "/" in domain:
        domain = domain.split("/")[0]
    domain = domain.strip(".")
    if not domain or domain == "*":
        return ""
    return domain


def _join_cap(values: list, cap_chars: int) -> str:
    joined = "; ".join(v for v in values if v)
    if len(joined) > cap_chars:
        joined = joined[:cap_chars].rsplit(";", 1)[0].strip(" ;") + "; …"
    return joined


def build_from_snapshot(data) -> dict:
    """Строит sqlite-базу из разобранного JSON снапшота.

    Отдельная функция — чтобы можно было гонять на мини-данных в тестах
    без скачивания 977 МБ.
    """
    if not isinstance(data, dict):
        raise ValueError(f"снапшот: ожидался dict, пришёл {type(data).__name__}")

    domains_data: dict = {}
    total_records = 0
    for records_list in data.values():
        if not isinstance(records_list, list):
            continue
        for item in records_list:
            if not isinstance(item, dict):
                continue
            total_records += 1
            raw_domains = item.get("domains") or []
            authority = item.get("authority") or {}
            reason = str(authority.get("name") or DEFAULT_REASON).strip()
            decision_number = str(item.get("decisionNumber") or "").strip()
            decision_date = to_iso_date(item.get("decisionDate"))
            appear_date = to_iso_date(item.get("appearDate"))
            ips = item.get("ips") or []
            urls = item.get("urls") or []

            for raw in raw_domains:
                domain = clean_domain(raw)
                if not domain:
                    continue
                rec = domains_data.get(domain)
                if rec is None:
                    rec = domains_data[domain] = copy.deepcopy(_BASE_EMPTY)
                if reason and reason not in rec["reasons"]:
                    rec["reasons"].append(reason)
                if decision_number and decision_number not in rec["numbers"]:
                    rec["numbers"].append(decision_number)
                for src, key in (
                    (decision_date, "decision_dates"),
                    (appear_date, "appear_dates"),
                ):
                    if src:
                        if not rec[key]:
                            rec[key].append(src)
                        elif src < rec[key][0]:
                            rec[key][0] = src  # держим минимум (раннюю дату)
                if INCLUDE_IPS:
                    for ip in ips:
                        ip = str(ip).strip()
                        if ip and ip not in rec["ips"]:
                            rec["ips"].append(ip)
                if INCLUDE_URLS:
                    for u in urls:
                        u = str(u).strip()
                        if u and u not in rec["urls"]:
                            rec["urls"].append(u)

    if not domains_data:
        raise ValueError("снапшот пуст: ни одного домена не извлечено")

    wildcard = sum(1 for d in domains_data if d.startswith("*."))

    # --- sqlite ---
    if os.path.exists(DB_PATH):
        os.remove(DB_PATH)
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA synchronous = OFF")
    conn.execute("PRAGMA journal_mode = MEMORY")
    cols = (
        "domain TEXT PRIMARY KEY, block_type TEXT, reason TEXT, "
        "decision_date TEXT, appear_date TEXT, decision_number TEXT"
    )
    if INCLUDE_IPS:
        cols += ", ips TEXT"
    if INCLUDE_URLS:
        cols += ", urls TEXT"
    conn.execute(f"CREATE TABLE domains ({cols})")
    conn.execute("CREATE INDEX idx_domain ON domains(domain)")

    n_base_cols = 6
    placeholders = ", ".join("?" * (n_base_cols + int(INCLUDE_IPS) + int(INCLUDE_URLS)))

    def row_for(domain: str, rec: dict) -> tuple:
        numbers = rec["numbers"][:MAX_DECISION_NUMBERS]
        if len(rec["numbers"]) > MAX_DECISION_NUMBERS:
            numbers = numbers + ["…"]
        row = [
            domain,
            BLOCK_TYPE,
            _join_cap(rec["reasons"], MAX_REASON_CHARS),
            rec["decision_dates"][0] if rec["decision_dates"] else "",
            rec["appear_dates"][0] if rec["appear_dates"] else "",
            "; ".join(numbers),
        ]
        if INCLUDE_IPS:
            row.append("|".join(rec["ips"]))
        if INCLUDE_URLS:
            row.append("|".join(rec["urls"]))
        return tuple(row)

    conn.executemany(
        f"INSERT INTO domains VALUES ({placeholders})",
        (row_for(d, rec) for d, rec in domains_data.items()),
    )

    now = datetime.now()
    conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)")
    conn.executemany(
        "INSERT INTO meta (key, value) VALUES (?, ?)",
        [
            ("source_url", SNAPSHOT_URL),
            ("dump_updated", now.strftime("%Y-%m-%d")),
            ("generated_at", now.isoformat(timespec="seconds")),
            ("snapshot_records", str(total_records)),
            ("unique_domains", str(len(domains_data))),
            ("wildcard_domains", str(wildcard)),
        ],
    )
    conn.commit()

    stats = {
        "records": total_records,
        "domains": len(domains_data),
        "wildcard": wildcard,
        "sqlite_mb": os.path.getsize(DB_PATH) / 1024 / 1024,
    }
    conn.close()
    return stats


async def fetch_snapshot() -> dict:
    timeout = aiohttp.ClientTimeout(total=1800, sock_read=120)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.get(SNAPSHOT_URL) as resp:
            resp.raise_for_status()
            return await resp.json()


async def main():
    print(f"📥 Загрузка снапшота реестра ({SNAPSHOT_URL})...")
    data = await fetch_snapshot()
    print("✅ Снапшот получен, разбираем записи...")

    stats = build_from_snapshot(data)

    print(
        f"✅ Записей в снапшоте: {stats['records']:,}. "
        f"Уникальных доменов: {stats['domains']:,} "
        f"(wildcard: {stats['wildcard']:,})"
    )
    print(f"💾 SQLite: {stats['sqlite_mb']:.1f} MB -> сжимаем...")

    with open(DB_PATH, "rb") as f_in, gzip.open(OUTPUT_FILE, "wb", compresslevel=9) as f_out:
        while chunk := f_in.read(4 * 1024 * 1024):
            f_out.write(chunk)
    os.remove(DB_PATH)

    size_mb = os.path.getsize(OUTPUT_FILE) / 1024 / 1024
    print(f"✅ Успешно создано: {OUTPUT_FILE} ({size_mb:.1f} MB)")
    if size_mb >= GITHUB_WARN_MB:
        print(
            f"⚠️ ВНИМАНИЕ: {size_mb:.1f} MB близко к лимиту GitHub (100 MB на файл). "
            "Если push не пройдёт — залей файл asset-ом в GitHub Releases "
            "(лимит 2 GB) и добавь этот URL первым зеркалом в настройках "
            "приложения."
        )


if __name__ == "__main__":
    asyncio.run(main())
