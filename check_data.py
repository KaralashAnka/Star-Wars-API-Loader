"""
Скрипт для проверки загруженных данных
"""
import asyncio
import asyncpg
import os
from dotenv import load_dotenv

load_dotenv()

DB_CONFIG = {
    'host': os.getenv('DB_HOST', 'localhost'),
    'port': int(os.getenv('DB_PORT', 5432)),
    'user': os.getenv('DB_USER', 'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'database': os.getenv('DB_NAME', 'starwars'),
}


async def show_statistics():
    """Показывает статистику по загруженным данным"""
    try:
        conn = await asyncpg.connect(**DB_CONFIG)
        
        print("=" * 70)
        print("СТАТИСТИКА ЗАГРУЖЕННЫХ ДАННЫХ")
        print("=" * 70)
        print()
        
        # Общее количество
        total = await conn.fetchval("SELECT COUNT(*) FROM people;")
        print(f"📊 Всего персонажей: {total}")
        print()
        
        # По полу
        print("👤 Распределение по полу:")
        gender_stats = await conn.fetch(
            "SELECT gender, COUNT(*) as count FROM people GROUP BY gender ORDER BY count DESC;"
        )
        for row in gender_stats:
            print(f"   {row['gender'] or 'unknown':15} - {row['count']}")
        print()
        
        # По цвету глаз
        print("👁️  Топ-5 цветов глаз:")
        eye_stats = await conn.fetch(
            "SELECT eye_color, COUNT(*) as count FROM people GROUP BY eye_color ORDER BY count DESC LIMIT 5;"
        )
        for row in eye_stats:
            print(f"   {row['eye_color'] or 'unknown':15} - {row['count']}")
        print()
        
        # Первые 10 персонажей
        print("🌟 Первые 10 персонажей:")
        people = await conn.fetch(
            "SELECT id, name, gender, birth_year FROM people ORDER BY id LIMIT 10;"
        )
        for person in people:
            print(f"   #{person['id']:3} - {person['name']:25} | {person['gender']:10} | {person['birth_year']}")
        print()
        
        # Самые недавние записи
        print("🕐 Последние 5 добавленных:")
        recent = await conn.fetch(
            "SELECT name, created_at FROM people ORDER BY created_at DESC LIMIT 5;"
        )
        for row in recent:
            print(f"   {row['name']:30} - {row['created_at']}")
        
        print()
        print("=" * 70)
        
        await conn.close()
        
    except Exception as e:
        print(f"✗ Ошибка при получении статистики: {e}")


async def search_person(name: str):
    """Поиск персонажа по имени"""
    try:
        conn = await asyncpg.connect(**DB_CONFIG)
        
        people = await conn.fetch(
            "SELECT * FROM people WHERE LOWER(name) LIKE LOWER($1);",
            f"%{name}%"
        )
        
        if not people:
            print(f"Персонаж '{name}' не найден")
        else:
            print(f"\nНайдено персонажей: {len(people)}")
            print("-" * 70)
            for person in people:
                print(f"\n🌟 {person['name']}")
                print(f"   ID: {person['id']}")
                print(f"   Пол: {person['gender']}")
                print(f"   Год рождения: {person['birth_year']}")
                print(f"   Цвет глаз: {person['eye_color']}")
                print(f"   Цвет волос: {person['hair_color']}")
                print(f"   Цвет кожи: {person['skin_color']}")
                print(f"   Масса: {person['mass']}")
                print(f"   Родная планета: {person['homeworld']}")
        
        await conn.close()
        
    except Exception as e:
        print(f"✗ Ошибка при поиске: {e}")


async def main():
    """Основная функция"""
    import sys
    
    if len(sys.argv) > 1:
        # Если передан аргумент - ищем персонажа
        search_query = " ".join(sys.argv[1:])
        await search_person(search_query)
    else:
        # Иначе показываем статистику
        await show_statistics()


if __name__ == "__main__":
    asyncio.run(main())
