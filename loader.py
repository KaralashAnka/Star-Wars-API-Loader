"""
Скрипт для асинхронной загрузки персонажей Star Wars из API в базу данных
"""
import asyncio
import aiohttp
import asyncpg
import os
from typing import Optional, Dict, List
from dotenv import load_dotenv

load_dotenv()

# Настройки
API_BASE_URL = "https://www.swapi.tech/api/people/"
DB_CONFIG = {
    'host': os.getenv('DB_HOST', 'localhost'),
    'port': int(os.getenv('DB_PORT', 5432)),
    'user': os.getenv('DB_USER', 'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'database': os.getenv('DB_NAME', 'starwars'),
}

# Настройки загрузки
MAX_CONCURRENT_REQUESTS = 10  # Максимальное количество одновременных запросов
MAX_PERSON_ID = 100  # Максимальный ID для проверки (можно увеличить)


class StarWarsLoader:
    """Класс для асинхронной загрузки данных Star Wars"""
    
    def __init__(self, db_config: Dict, max_concurrent: int = 10):
        self.db_config = db_config
        self.semaphore = asyncio.Semaphore(max_concurrent)
        self.session: Optional[aiohttp.ClientSession] = None
        self.db_pool: Optional[asyncpg.Pool] = None
        self.successful_loads = 0
        self.failed_loads = 0
        
    async def __aenter__(self):
        """Инициализация при входе в контекстный менеджер"""
        # Создаем HTTP сессию
        self.session = aiohttp.ClientSession()
        
        # Создаем пул соединений к БД
        self.db_pool = await asyncpg.create_pool(**self.db_config, min_size=5, max_size=20)
        
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Очистка ресурсов при выходе"""
        if self.session:
            await self.session.close()
        if self.db_pool:
            await self.db_pool.close()
    
    async def fetch_person(self, person_id: int) -> Optional[Dict]:
        """
        Асинхронно получает данные о персонаже из API
        
        Args:
            person_id: ID персонажа
            
        Returns:
            Словарь с данными персонажа или None, если персонаж не найден
        """
        async with self.semaphore:  # Ограничиваем количество одновременных запросов
            url = f"{API_BASE_URL}{person_id}/"
            
            try:
                async with self.session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as response:
                    if response.status == 404:
                        return None
                    
                    response.raise_for_status()
                    data = await response.json()
                    
                    # Извлекаем нужные поля из ответа API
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
        """
        Асинхронно сохраняет данные персонажа в базу данных
        
        Args:
            person_data: Словарь с данными персонажа
            
        Returns:
            True если сохранение успешно, False в противном случае
        """
        query = """
        INSERT INTO people (id, birth_year, eye_color, gender, hair_color, 
                           homeworld, mass, name, skin_color)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        ON CONFLICT (id) DO UPDATE SET
            birth_year = EXCLUDED.birth_year,
            eye_color = EXCLUDED.eye_color,
            gender = EXCLUDED.gender,
            hair_color = EXCLUDED.hair_color,
            homeworld = EXCLUDED.homeworld,
            mass = EXCLUDED.mass,
            name = EXCLUDED.name,
            skin_color = EXCLUDED.skin_color,
            updated_at = CURRENT_TIMESTAMP;
        """
        
        try:
            async with self.db_pool.acquire() as conn:
                await conn.execute(
                    query,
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
                return True
                
        except Exception as e:
            print(f"✗ Ошибка при сохранении персонажа {person_data.get('name', 'Unknown')}: {e}")
            return False
    
    async def load_person(self, person_id: int) -> bool:
        """
        Загружает персонажа из API и сохраняет в БД
        
        Args:
            person_id: ID персонажа
            
        Returns:
            True если загрузка успешна, False в противном случае
        """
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
        """
        Загружает всех персонажей из API
        
        Args:
            max_id: Максимальный ID для проверки
        """
        print(f"Начинаем загрузку персонажей (ID 1-{max_id})...")
        print(f"Максимум одновременных запросов: {MAX_CONCURRENT_REQUESTS}")
        print("-" * 60)
        
        # Создаем задачи для всех ID
        tasks = [self.load_person(i) for i in range(1, max_id + 1)]
        
        # Запускаем все задачи параллельно
        await asyncio.gather(*tasks, return_exceptions=True)
        
        print("-" * 60)
        print(f"Загрузка завершена!")
        print(f"✓ Успешно загружено: {self.successful_loads}")
        print(f"✗ Не найдено/ошибки: {self.failed_loads}")
        print(f"Всего проверено ID: {max_id}")


async def get_person_count() -> int:
    """Получает количество персонажей в базе данных"""
    try:
        conn = await asyncpg.connect(**DB_CONFIG)
        count = await conn.fetchval("SELECT COUNT(*) FROM people;")
        await conn.close()
        return count
    except Exception as e:
        print(f"✗ Ошибка при получении количества записей: {e}")
        return 0


async def main():
    """Основная функция загрузки"""
    print("=" * 60)
    print("Загрузка персонажей Star Wars из API в базу данных")
    print("=" * 60)
    print()
    
    # Используем контекстный менеджер для автоматической очистки ресурсов
    async with StarWarsLoader(DB_CONFIG, max_concurrent=MAX_CONCURRENT_REQUESTS) as loader:
        await loader.load_all_people(max_id=MAX_PERSON_ID)
    
    print()
    print("=" * 60)
    
    # Показываем статистику
    count = await get_person_count()
    print(f"Всего персонажей в базе данных: {count}")
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
