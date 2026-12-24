
import asyncio
import os
from pathlib import Path

import httpx
from dotenv import load_dotenv

from app.modules.jobs.aggregators import fetch_adzuna_usa

load_dotenv(Path(__file__).resolve().parent / ".env")

JOB_ROLES = [
    "Software Engineer",
    "Python Developer",
    "Java Developer",
    "Full Stack Developer",
    "Frontend Developer",
    "Backend Developer",
    "Data Analyst",
    "Data Scientist",
    "Machine Learning Engineer",
    "DevOps Engineer",
    "Cloud Engineer",
    "Cybersecurity Analyst",
]


async def main():
    app_id = os.getenv("ADZUNA_APP_ID")
    app_key = os.getenv("ADZUNA_APP_KEY")

    if not app_id or not app_key:
        print("Adzuna credentials missing in .env")
        return

    all_jobs = []
    seen_jobs = set()

    async with httpx.AsyncClient(timeout=40.0) as client:

        for role in JOB_ROLES:
            print(f"\nFetching: {role}")

            jobs = await fetch_adzuna_usa(
                client=client,
                query=role,
                app_id=app_id,
                app_key=app_key,
                max_pages=2,
            )

            new_count = 0

            for job in jobs:
                unique_key = (
                    job["source_url"].strip().lower()
                    or (
                        job["title"].strip().lower(),
                        job["company"].strip().lower(),
                        job["location"].strip().lower(),
                    )
                )

                if unique_key in seen_jobs:
                    continue

                seen_jobs.add(unique_key)
                all_jobs.append(job)
                new_count += 1

            print(
                f"{role}: {len(jobs)} fetched, "
                f"{new_count} unique jobs"
            )

    print("\n" + "=" * 60)
    print("ADZUNA USA FETCH SUMMARY")
    print("=" * 60)
    print("Roles searched:", len(JOB_ROLES))
    print("Total unique jobs:", len(all_jobs))

    for job in all_jobs[:30]:
        print("-" * 50)
        print("Role:", job["title"])
        print("Company:", job["company"])
        print("Location:", job["location"])
        print("URL:", job["source_url"])


asyncio.run(main())
