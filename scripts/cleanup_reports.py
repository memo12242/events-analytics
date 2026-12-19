import sys
from pathlib import Path

sys.path.insert(
    0,
    str(Path(__file__).resolve().parent.parent / "app")
)

import asyncio
import logging

from deps import init_asyncpg_pool, close_asyncpg_pool, get_async_conn
from config import settings


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("cleanup_reports.log"),
        logging.StreamHandler(),
    ],
)

logger = logging.getLogger(__name__)


async def cleanup_reports():
    await init_asyncpg_pool()

    try:
        async with get_async_conn() as conn:
            result = await conn.execute(
                """
                DELETE FROM raw_reports
                WHERE date_bucket <
                    CURRENT_DATE - $1::INTEGER;
                """,
                settings.analytics_retention_days,
            )

            deleted_count = int(result.split()[-1])

            logger.info(
                "Deleted %s old reports (retention: %s days)",
                deleted_count,
                settings.analytics_retention_days,
            )

    except Exception:
        logger.exception("Failed to clean up old reports")
        raise

    finally:
        await close_asyncpg_pool()


if __name__ == "__main__":
    asyncio.run(cleanup_reports())