import asyncio
import aiohttp
import sqlite3
import gzip
import os

ANTIFILTER_URL = "https://antifilter.download/list/domains.lst"
BLOCKEDIN_DPI_URL = "https://blockedin.org/api/v3/dpi/"
OUTPUT_FILE = "registry.sqlite.gz"

async def main():
    domains_data = {} # domain -> {"type": "...", "reason": "..."}

    print("📥 Загрузка данных из antifilter.download...")
    async with aiohttp.ClientSession() as session:
        # 1. Официальный реестр
        try:
            async with session.get(ANTIFILTER_URL, timeout=60) as resp:
                if resp.status == 200:
                    text = await resp.text()
                    for line in text.splitlines():
                        d = line.strip().lower()
                        if d:
                            domains_data[d] = {
                                "type": "registry", 
                                "reason": "Внесён в единый реестр запрещённых сайтов"
                            }
        except Exception as e:
            print(f"⚠️ Ошибка загрузки antifilter: {e}")

        # 2. Список DPI (ТСПУ)
        print("📥 Загрузка данных о блокировках через ТСПУ (blockedin.org)...")
        try:
            async with session.get(BLOCKEDIN_DPI_URL, timeout=60) as resp:
                if resp.status == 200:
                    dpi_domains = await resp.json()
                    for d in dpi_domains:
                        d = str(d).strip().lower()
                        if d:
                            if d in domains_data:
                                domains_data[d]["type"] = "both"
                                domains_data[d]["reason"] = "Реестр + блокировка через ТСПУ (DPI)"
                            else:
                                domains_data[d] = {
                                    "type": "dpi", 
                                    "reason": "Заблокирован через ТСПУ (DPI) без внесения в реестр"
                                }
        except Exception as e:
            print(f"⚠️ Ошибка загрузки blockedin DPI: {e}")

    # 3. Сохранение в SQLite
    db_path = "registry.sqlite"
    if os.path.exists(db_path):
        os.remove(db_path)
    
    print(f"💾 Сохранение {len(domains_data)} записей в SQLite...")
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE domains (domain TEXT PRIMARY KEY, block_type TEXT, reason TEXT)")
    
    data_to_insert = [(d, info["type"], info["reason"]) for d, info in domains_data.items()]
    cursor.executemany("INSERT INTO domains VALUES (?, ?, ?)", data_to_insert)
    conn.commit()
    conn.close()

    # 4. Сжатие GZIP
    print("🗜️ Сжатие файла...")
    with open(db_path, 'rb') as f_in:
        with gzip.open(OUTPUT_FILE, 'wb') as f_out:
            f_out.writelines(f_in)
    
    # Очистка несжатого файла
    os.remove(db_path)
    print(f"✅ Успешно создано: {OUTPUT_FILE} ({os.path.getsize(OUTPUT_FILE) / 1024 / 1024:.2f} MB)")

if __name__ == "__main__":
    asyncio.run(main())
