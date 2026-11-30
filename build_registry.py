import asyncio
import aiohttp
import sqlite3
import gzip
import os

SNAPSHOT_URL = "https://blockedin.org/api/v3/snapshot/"
OUTPUT_FILE = "registry.sqlite.gz"

async def main():
    domains_data = {}
    
    print("📥 Загрузка снапшота реестра (blockedin.org/snapshot)...")
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(SNAPSHOT_URL, timeout=aiohttp.ClientTimeout(total=180)) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    
                    # ИСПРАВЛЕНИЕ: data - это словарь, где ключи - даты, а значения - списки записей
                    if isinstance(data, dict):
                        print(f"✅ Получен словарь с датами. Обрабатываем записи...")
                        total_records = 0
                        
                        for date_key, records_list in data.items():
                            if not isinstance(records_list, list):
                                continue
                                
                            for item in records_list:
                                total_records += 1
                                
                                # Извлекаем список доменов из записи
                                raw_domains = item.get("domains", [])
                                if not raw_domains:
                                    continue
                                
                                # Извлекаем причину (орган, вынесший решение)
                                authority = item.get("authority", {})
                                reason = authority.get("name", "Внесён в реестр запрещённых сайтов")
                                
                                for raw_domain in raw_domains:
                                    if not raw_domain:
                                        continue
                                    
                                    # Очистка домена: убираем wildcard (*.), пробелы, приводим к нижнему регистру
                                    domain = str(raw_domain).strip().lower()
                                    if domain.startswith("*."):
                                        domain = domain[2:] # Убираем *.
                                    
                                    # Дополнительная защита от URL вместо доменов
                                    if domain.startswith("http://") or domain.startswith("https://"):
                                        domain = domain.replace("http://", "").replace("https://", "").split("/")[0]
                                        
                                    if not domain:
                                        continue
                                    
                                    # Сохраняем или объединяем причины, если домен встречается несколько раз
                                    if domain in domains_data:
                                        existing_reason = domains_data[domain]["reason"]
                                        if reason not in existing_reason:
                                            domains_data[domain]["reason"] = f"{existing_reason}; {reason}"
                                    else:
                                        domains_data[domain] = {
                                            "type": "registry",
                                            "reason": reason
                                        }
                        
                        print(f"✅ Обработано записей: {total_records}. Уникальных доменов: {len(domains_data)}")
                    else:
                        print(f"⚠️ API вернул неожиданный тип: {type(data)}")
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
    cursor.execute("CREATE TABLE domains (domain TEXT PRIMARY KEY, block_type TEXT, reason TEXT)")
    cursor.execute("CREATE INDEX idx_domain ON domains(domain)") # Индекс для мгновенного поиска
    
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
