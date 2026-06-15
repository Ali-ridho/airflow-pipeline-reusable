from sqlalchemy import create_engine, text
from config.settings import settings


def get_engine():
    engine = create_engine(
        settings.get_database_url(),
        pool_pre_ping=True,
        pool_recycle=3600,
    )
    return engine


def test_connection():
    print("🔎 Checking database config...")
    print(f"DB_HOST = {settings.DB_HOST}")
    print(f"DB_PORT = {settings.DB_PORT}")
    print(f"DB_NAME = {settings.DB_NAME}")
    print(f"DB_USER = {settings.DB_USER}")

    engine = get_engine()

    with engine.connect() as conn:
        result = conn.execute(text("SELECT DATABASE() AS current_database"))
        row = result.fetchone()

        print("✅ Database connected!")
        print(f"📌 Current database: {row.current_database}")


if __name__ == "__main__":
    test_connection()