"""
Скрипт для асинхронной загрузки персонажей Star Wars из API в SQLite
(альтернатива PostgreSQL)
"""
import asyncio
import aiohttp
import aiosqlite
import os
from typing import Optional, Dict

# Настройки
API_BASE_URL = "https://www.swapi.tech/api/people/"
DB_PATH = os.getenv('DB_PATH', 'starwars.db')

# Настройки загрузки
MAX_CONCURRENT_REQUESTS = 10
MAX_PERSON_ID = 100


class StarWarsLoaderSQLite:
    """Класс для асинхронной загрузки данных Star Wars в SQLite"""
    
    def __init__(self, db_path: str, max_concurrent: int = 10):
        self.db_path = db_path
        self.semaphore = asyncio.Semaphore(max_concurrent)
        self.session: Optional[aiohttp.ClientSession] = None
        self.successful_loads = 0
        self.failed_loads = 0
        # Для SQLite используем блокировку, так как он не поддерживает параллельную запись
        self.db_lock = asyncio.Lock()
        
    async def __aenter__(self):
        """Инициализация при входе в контекстный менеджер"""
        self.session = aiohttp.ClientSession()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Очистка ресурсов при выходе"""
        if self.session:
            await self.session.close()
    
    async def fetch_person(self, person_id: int) -> Optional[Dict]:
        """Асинхронно получает данные о персонаже из API"""
        async with self.semaphore:
            url = f"{API_BASE_URL}{person_id}/"
            
            try:
                async with self.session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as response:
                    if response.status == 404:
                        return None
                    
                    response.raise_for_status()
                    data = await response.json()
                    
                    if data.get('message') == 'ok' and 'result' in data:
                        properties = data['result']['properties']
                        
                        return {
                            'id': person_id,
                            'birth_year': properties.get('birth_year'),
                            'eye_color': properties.get('eye_color'),
                            'gender': properties.get('gender'),
                            'hair_color': properties.get('hair_color'),
                            'homeworld': properties.get('homeworld'),
                            'mass': properties.get('mass'),
                            'name': properties.get('name'),
                            'skin_color': properties.get('skin_color'),
                        }
                    
                    return None
                    
            except asyncio.TimeoutError:
                print(f"⏱ Timeout при загрузке персонажа {person_id}")
                return None
            except aiohttp.ClientError as e:
                print(f"✗ Ошибка HTTP при загрузке персонажа {person_id}: {e}")
                return None
            except Exception as e:
                print(f"✗ Неожиданная ошибка при загрузке персонажа {person_id}: {e}")
                return None
    
    async def save_person(self, person_data: Dict) -> bool:
        """Асинхронно сохраняет данные персонажа в SQLite"""
        query = """
        INSERT OR REPLACE INTO people 
        (id, birth_year, eye_color, gender, hair_color, homeworld, mass, name, skin_color, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP);
        """
        
        try:
            # SQLite не поддерживает параллельную запись, используем блокировку
            async with self.db_lock:
                async with aiosqlite.connect(self.db_path) as db:
                    await db.execute(
                        query,
                        (
                            person_data['id'],
                            person_data['birth_year'],
                            person_data['eye_color'],
                            person_data['gender'],
                            person_data['hair_color'],
                            person_data['homeworld'],
                            person_data['mass'],
                            person_data['name'],
                            person_data['skin_color']
                        )
                    )
                    await db.commit()
                    return True
                    
        except Exception as e:
            print(f"✗ Ошибка при сохранении персонажа {person_data.get('name', 'Unknown')}: {e}")
            return False
    
    async def load_person(self, person_id: int) -> bool:
        """Загружает персонажа из API и сохраняет в БД"""
        person_data = await self.fetch_person(person_id)
        
        if person_data is None:
            return False
        
        success = await self.save_person(person_data)
        
        if success:
            print(f"✓ Персонаж #{person_id} '{person_data['name']}' загружен успешно")
            self.successful_loads += 1
        else:
            self.failed_loads += 1
        
        return success
    
    async def load_all_people(self, max_id: int = MAX_PERSON_ID):
        """Загружает всех персонажей из API"""
        print(f"Начинаем загрузку персонажей (ID 1-{max_id})...")
        print(f"Максимум одновременных запросов: {MAX_CONCURRENT_REQUESTS}")
        print("-" * 60)
        
        tasks = [self.load_person(i) for i in range(1, max_id + 1)]
        await asyncio.gather(*tasks, return_exceptions=True)
        
        print("-" * 60)
        print(f"Загрузка завершена!")
        print(f"✓ Успешно загружено: {self.successful_loads}")
        print(f"✗ Не найдено/ошибки: {self.failed_loads}")
        print(f"Всего проверено ID: {max_id}")


async def get_person_count() -> int:
    """Получает количество персонажей в базе данных"""
    try:
        async with aiosqlite.connect(DB_PATH) as db:
            async with db.execute("SELECT COUNT(*) FROM people;") as cursor:
                result = await cursor.fetchone()
                return result[0] if result else 0
    except Exception as e:
        print(f"✗ Ошибка при получении количества записей: {e}")
        return 0


async def main():
    """Основная функция загрузки"""
    print("=" * 60)
    print("Загрузка персонажей Star Wars из API в SQLite")
    print("=" * 60)
    print()
    
    async with StarWarsLoaderSQLite(DB_PATH, max_concurrent=MAX_CONCURRENT_REQUESTS) as loader:
        await loader.load_all_people(max_id=MAX_PERSON_ID)
    
    print()
    print("=" * 60)
    
    count = await get_person_count()
    print(f"Всего персонажей в базе данных: {count}")
    print(f"База данных: {DB_PATH}")
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
