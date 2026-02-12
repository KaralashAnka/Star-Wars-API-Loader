"""
Скрипт миграции базы данных SQLite для персонажей Star Wars
(альтернатива PostgreSQL для простых случаев)
"""
import asyncio
import aiosqlite
import os

DB_PATH = os.getenv('DB_PATH', 'starwars.db')


async def create_table():
    """Создание таблицы персонажей в SQLite"""
    try:
        async with aiosqlite.connect(DB_PATH) as db:
            # SQL для создания таблицы
            create_table_query = """
            CREATE TABLE IF NOT EXISTS people (
                id INTEGER PRIMARY KEY,
                birth_year TEXT,
                eye_color TEXT,
                gender TEXT,
                hair_color TEXT,
                homeworld TEXT,
                mass TEXT,
                name TEXT NOT NULL,
                skin_color TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
            
            await db.execute(create_table_query)
            await db.commit()
            print("✓ Таблица 'people' создана успешно")
            
            # Создаем индексы для ускорения поиска
            await db.execute("CREATE INDEX IF NOT EXISTS idx_people_name ON people(name);")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_people_homeworld ON people(homeworld);")
            await db.commit()
            print("✓ Индексы созданы")
            
    except Exception as e:
        print(f"✗ Ошибка при создании таблицы: {e}")
        raise


async def drop_table():
    """Удаление таблицы (для пересоздания)"""
    try:
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute("DROP TABLE IF EXISTS people;")
            await db.commit()
            print("✓ Таблица 'people' удалена")
    except Exception as e:
        print(f"✗ Ошибка при удалении таблицы: {e}")
        raise


async def main():
    """Основная функция миграции"""
    print("=" * 50)
    print("Миграция базы данных Star Wars (SQLite)")
    print("=" * 50)
    
    # Создаем таблицу
    await create_table()
    
    print("=" * 50)
    print(f"✓ Миграция завершена успешно!")
    print(f"База данных: {DB_PATH}")
    print("=" * 50)


if __name__ == "__main__":
    asyncio.run(main())
