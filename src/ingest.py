from dotenv import load_dotenv
load_dotenv(override=True)
import json
import logging
import os
import sqlite3
import time
from pathlib import Path

import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

START_DATE = "2025-01-01T00:00:00Z"
END_DATE = "2026-06-30T23:59:59Z"

TARGET_REPOSITORIES = """pandas-dev/pandas scikit-learn/scikit-learn numpy/numpy
matplotlib/matplotlib huggingface/transformers streamlit/streamlit
apache/airflow PrefectHQ/prefect ansible/ansible vitejs/vite
sveltejs/svelte denoland/deno astral-sh/ruff astral-sh/uv
pydantic/pydantic jupyterlab/jupyterlab""".split()

DB_PATH = Path(
    os.environ.get(
        "GITHUB_DB_PATH",
        Path(__file__).resolve().parent.parent / "data" / "github.db",
    )
)
DB_PATH.parent.mkdir(parents=True, exist_ok=True)


github_session = requests.Session()
github_session.headers.update({
    "Authorization": f"Bearer {os.environ['GITHUB_TOKEN']}",
    "Accept": "application/vnd.github+json",
})


def fetch_with_retry(url, query_params=None):
    for attempt in range(5):
        try:
            response = github_session.get(url, params=query_params, timeout=30)
        except requests.RequestException as network_error:
            wait_seconds = 2 ** attempt
            logger.warning("Network error (%s), retrying in %ds...", network_error, wait_seconds)
            time.sleep(wait_seconds)
            continue

        if response.status_code == 200:
            return response

        if response.status_code in (403, 429):  # Rate limited
            if "retry-after" in response.headers:
                wait_seconds = int(response.headers["retry-after"])
            elif response.headers.get("x-ratelimit-remaining") == "0":
                wait_seconds = int(response.headers["x-ratelimit-reset"]) - time.time() + 5
            else:
                wait_seconds = 60
        elif response.status_code >= 500:
            wait_seconds = 2 ** attempt
        else:
            response.raise_for_status()

        logger.warning("Status %d on %s, sleeping %.0fs...", response.status_code, url, wait_seconds)
        time.sleep(max(wait_seconds, 1))

    raise RuntimeError(f"Failed after 5 attempts: {url}")



def init_db(db_path: Path) -> sqlite3.Connection:
    db_connection = sqlite3.connect(db_path, timeout=30.0)
    db_connection.execute("PRAGMA journal_mode=WAL;")
    db_connection.execute("PRAGMA synchronous=NORMAL;")

    with db_connection:
        db_connection.execute("""
            CREATE TABLE IF NOT EXISTS repos (
                repo TEXT PRIMARY KEY,
                raw TEXT NOT NULL,
                ingested_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        db_connection.execute("""
            CREATE TABLE IF NOT EXISTS issues (
                repo TEXT NOT NULL,
                number INTEGER NOT NULL,
                is_pr INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                raw TEXT NOT NULL,
                ingested_at TEXT DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (repo, number)
            )
        """)
        db_connection.execute("""
            CREATE INDEX IF NOT EXISTS idx_issues_created_at
            ON issues (created_at)
        """)
        db_connection.execute("""
            CREATE INDEX IF NOT EXISTS idx_issues_repo_pr_created
            ON issues (repo, is_pr, created_at)
        """)

    return db_connection



def main():
    db_connection = init_db(DB_PATH)
    try:
        for repository_name in TARGET_REPOSITORIES:
            try:
                repository_base_url = f"https://api.github.com/repos/{repository_name}"
                repository_metadata = fetch_with_retry(repository_base_url).json()

                with db_connection:
                    db_connection.execute(
                        "INSERT OR REPLACE INTO repos (repo, raw) VALUES (?, ?)",
                        (repository_name, json.dumps(repository_metadata)),
                    )

                
                row = db_connection.execute(
                    "SELECT MAX(created_at) FROM issues WHERE repo = ?",
                    (repository_name,),
                ).fetchone()
                effective_start_date = max(START_DATE, row[0]) if row and row[0] else START_DATE

                current_page_url = f"{repository_base_url}/issues"
                query_params = {
                    "state": "all",
                    "sort": "created",
                    "direction": "desc",
                    "per_page": 100,
                }
                reached_cutoff = False
                total_saved = 0

                while current_page_url and not reached_cutoff:
                    response = fetch_with_retry(current_page_url, query_params)
                    batch_rows = []

                    for issue_data in response.json():
                        created_at = issue_data["created_at"]
                        if created_at > END_DATE:
                            continue
                        if created_at < effective_start_date:
                            reached_cutoff = True
                            break

                        batch_rows.append((
                            repository_name,
                            issue_data["number"],
                            int("pull_request" in issue_data),
                            created_at,
                            json.dumps(issue_data),
                        ))

                    if batch_rows:
                        with db_connection:
                            db_connection.executemany(
                                """
                                INSERT OR REPLACE INTO issues (repo, number, is_pr, created_at, raw)
                                VALUES (?, ?, ?, ?, ?)
                                """,
                                batch_rows,
                            )
                        total_saved += len(batch_rows)

                    current_page_url = response.links.get("next", {}).get("url")
                    query_params = None

                logger.info(
                    "%s done (%d issues saved, cutoff=%s)",
                    repository_name,
                    total_saved,
                    effective_start_date,
                )

            except Exception:
                logger.exception("Failed to ingest %s; skipping to next repo", repository_name)
    finally:
        db_connection.close()


if __name__ == "__main__":
    main()