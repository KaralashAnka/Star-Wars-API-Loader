"""
Скрипт миграции базы данных для персонажей Star Wars
"""
import asyncio
import asyncpg
import os
from dotenv import load_dotenv

load_dotenv()

# Настройки подключения к БД
DB_CONFIG = {
    'host': os.getenv('DB_HOST', 'localhost'),
    'port': int(os.getenv('DB_PORT', 5432)),
    'user': os.getenv('DB_USER', 'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'database': os.getenv('DB_NAME', 'starwars'),
}


async def create_database():
    """Создание базы данных, если она не существует"""
    try:
        # Подключаемся к системной БД postgres для создания нашей БД
        conn = await asyncpg.connect(
            host=DB_CONFIG['host'],
            port=DB_CONFIG['port'],
            user=DB_CONFIG['user'],
            password=DB_CONFIG['password'],
            database='postgres'
        )
        
        # Проверяем существование БД
        db_exists = await conn.fetchval(
            "SELECT 1 FROM pg_database WHERE datname = $1",
            DB_CONFIG['database']
        )
        
        if not db_exists:
            await conn.execute(f"CREATE DATABASE {DB_CONFIG['database']}")
            print(f"✓ База данных '{DB_CONFIG['database']}' создана")
        else:
            print(f"✓ База данных '{DB_CONFIG['database']}' уже существует")
        
        await conn.close()
    except Exception as e:
        print(f"✗ Ошибка при создании базы данных: {e}")
        raise


async def create_table():
    """Создание таблицы персонажей"""
    try:
        conn = await asyncpg.connect(**DB_CONFIG)
        
        # SQL для создания таблицы
        create_table_query = """
        CREATE TABLE IF NOT EXISTS people (
            id INTEGER PRIMARY KEY,
            birth_year VARCHAR(50),
            eye_color VARCHAR(50),
            gender VARCHAR(50),
            hair_color VARCHAR(50),
            homeworld VARCHAR(255),
            mass VARCHAR(50),
            name VARCHAR(255) NOT NULL,
            skin_color VARCHAR(50),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
        
        await conn.execute(create_table_query)
        print("✓ Таблица 'people' создана успешно")
        
        # Создаем индексы для ускорения поиска
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_people_name ON people(name);")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_people_homeworld ON people(homeworld);")
        print("✓ Индексы созданы")
        
        await conn.close()
        
    except Exception as e:
        print(f"✗ Ошибка при создании таблицы: {e}")
        raise


async def drop_table():
    """Удаление таблицы (для пересоздания)"""
    try:
        conn = await asyncpg.connect(**DB_CONFIG)
        await conn.execute("DROP TABLE IF EXISTS people CASCADE;")
        print("✓ Таблица 'people' удалена")
        await conn.close()
    except Exception as e:
        print(f"✗ Ошибка при удалении таблицы: {e}")
        raise


async def main():
    """Основная функция миграции"""
    print("=" * 50)
    print("Миграция базы данных Star Wars")
    print("=" * 50)
    
    # Создаем базу данных
    await create_database()
    
    # Создаем таблицу
    await create_table()
    
    print("=" * 50)
    print("✓ Миграция завершена успешно!")
    print("=" * 50)


if __name__ == "__main__":
    asyncio.run(main())
