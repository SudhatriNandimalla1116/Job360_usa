import asyncio
import os
from pathlib import Path
from dotenv import load_dotenv
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

load_dotenv(Path(__file__).resolve().parent / ".env")

async def main():
    url = os.getenv("DATABASE_URL")
    engine = create_async_engine(url)

    try:
        async with engine.connect() as conn:
            result = await conn.execute(text("SELECT 1"))
            print("Database connection successful:", result.scalar())
    except Exception as e:
        print("Database connection failed:", repr(e))
    finally:
        await engine.dispose()

asyncio.run(main())