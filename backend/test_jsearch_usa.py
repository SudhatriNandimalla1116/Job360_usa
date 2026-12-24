
import asyncio
import os
from pathlib import Path
import httpx
from dotenv import load_dotenv

from app.modules.jobs.aggregators import fetch_jsearch_usa

load_dotenv(Path(__file__).resolve().parent / ".env")

async def main():
    api_key = os.getenv("JSEARCH_RAPIDAPI_KEY")

    if not api_key:
        print("JSearch API key not found in .env")
        return

    async with httpx.AsyncClient(timeout=30.0) as client:
        jobs = await fetch_jsearch_usa(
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

asyncio.run(main())
