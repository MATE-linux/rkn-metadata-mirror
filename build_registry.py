import asyncio
import aiohttp
import sqlite3
import gzip
import os
from urllib.parse import urlparse

SNAPSHOT_URL = "https://blockedin.org/api/v3/snapshot/"
OUTPUT_FILE = "registry.sqlite.gz"

async def main():
    domains_data = {}
    
    print("📥 Загрузка снапшота реестра (blockedin.org/snapshot)...")
    try:
        async with aiohttp.ClientSession() as session:
            # Увеличиваем таймаут, так как снапшот может быть тяжелым
            async with session.get(SNAPSHOT_URL, timeout=aiohttp.ClientTimeout(total=180)) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    if isinstance(data, list):
                        print(f"✅ Получено записей: {len(data)}. Обрабатываем...")
                        for item in data:
                            # Гибкое извлечение домена (может быть ключ 'domain' или 'url')
                            raw_domain = item.get("domain") or item.get("url")
                            if not raw_domain:
                                continue

                            # Если пришел полный URL, вырезаем из него только домен
                            if str(raw_domain).startswith("http"):
                                raw_domain = urlparse(str(raw_domain)).netloc

                            domain = str(raw_domain).strip().lower()
                            # Убираем возможные порты или пути, если они просочились
                            domain = domain.split("/")[0].split(":")[0]
                            
                            if not domain:
                                continue

                            # Извлекаем причину и тип (адаптивно под возможные названия ключей в API)
                            reason = item.get("reason") or item.get("block_reason") or "Не указана"
                            block_type_raw = str(item.get("block_type") or item.get("type") or "registry").lower()

                            # Нормализуем тип блокировки для нашего UI
                            if "dpi" in block_type_raw or "тспу" in str(reason).lower():
                                final_type = "dpi"
                            else:
                                final_type = "registry"

                            # Если домен уже встречался (дубликаты в реестре), объединяем причины
                            if domain in domains_data:
                                if final_type == "dpi" and domains_data[domain]["type"] == "registry":
                                    domains_data[domain]["type"] = "both"
                                
                                existing_reason = domains_data[domain]["reason"]
                                if reason != "Не указана" and reason not in existing_reason:
                                    domains_data[domain]["reason"] = f"{existing_reason}; {reason}"
                            else:
                                domains_data[domain] = {
                                    "type": final_type,
                                    "reason": reason
                                }
                    else:
                        print(f"⚠️ API вернул не список, а тип: {type(data)}")
                else:
                    print(f"⚠️ Ошибка HTTP {resp.status} при загрузке снапшота")
    except Exception as e:
        print(f"⚠️ Исключение при загрузке снапшота: {e}")

    if not domains_data:
        print("❌ КРИТИЧЕСКАЯ ОШИБКА: Не удалось получить данные из снапшота. Прерывание.")
        return

    # 3. Сохранение в SQLite
    db_path = "registry.sqlite"
    if os.path.exists(db_path):
        os.remove(db_path)
    
    print(f"💾 Сохранение {len(domains_data)} уникальных записей в SQLite...")
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    # Добавляем индекс для ускорения поиска
    cursor.execute("CREATE TABLE domains (domain TEXT PRIMARY KEY, block_type TEXT, reason TEXT)")
    cursor.execute("CREATE INDEX idx_domain ON domains(domain)")
    
    data_to_insert = [(d, info["type"], info["reason"]) for d, info in domains_data.items()]
    cursor.executemany("INSERT INTO domains VALUES (?, ?, ?)", data_to_insert)
    conn.commit()
    conn.close()

    # 4. Сжатие GZIP
    print("🗜️ Сжатие файла...")
    with open(db_path, 'rb') as f_in:
        with gzip.open(OUTPUT_FILE, 'wb') as f_out:
            f_out.writelines(f_in)
    
    os.remove(db_path)
    size_mb = os.path.getsize(OUTPUT_FILE) / 1024 / 1024
    print(f"✅ Успешно создано: {OUTPUT_FILE} ({size_mb:.2f} MB)")

if __name__ == "__main__":
    asyncio.run(main())
