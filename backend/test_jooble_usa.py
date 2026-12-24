
import asyncio
import os
from pathlib import Path

import httpx
from dotenv import load_dotenv

from app.modules.jobs.aggregators import fetch_jooble_usa

load_dotenv(Path(__file__).resolve().parent / ".env")

async def main():
    api_key = os.getenv("JOOBLE_API_KEY")

    if not api_key:
        print("Jooble API key not found in .env")
        return

    async with httpx.AsyncClient(timeout=30.0) as client:
        jobs = await fetch_jooble_usa(
            client,
            "Software Developer",
            api_key
        )

    print(f"\nUSA jobs fetched: {len(jobs)}")

    for job in jobs[:10]:
        print("-" * 50)
        print("Title:", job["title"])
        print("Company:", job["company"])
        print("Location:", job["location"])
        print("Source:", job["source_name"])
        print("URL:", job["source_url"])

asyncio.run(main())
