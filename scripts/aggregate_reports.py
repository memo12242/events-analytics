
import sys
from pathlib import Path
from datetime import timedelta

sys.path.insert(
    0,
    str(Path(__file__).resolve().parent.parent / "app")
)

import asyncio
import logging

from deps import init_asyncpg_pool, close_asyncpg_pool, get_async_conn
from config import settings


# ============================================================
# Configuration
# ============================================================

# Raw retentionより1日短くして、削除との境界に余裕を持たせる
AGGREGATION_DAYS = max(
    1,
    settings.analytics_retention_days - 1,
)

# payload.metaから取得するDimension
DIMENSIONS = (
    "country",
    "language",
    "timezone",
    "os",
    "os_major",
    "os_minor",
    "os_patch",
    "device_model",
    "app_major",
    "app_minor",
    "app_patch",
    "app_version",
    "os_version",
)


# ============================================================
# Logging
# ============================================================

LOG_DIR = Path(__file__).resolve().parent.parent / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(
            LOG_DIR / "aggregate_reports.log",
            encoding="utf-8",
        ),
        logging.StreamHandler(),
    ],
)

logger = logging.getLogger(__name__)


# ============================================================
# SQL
# ============================================================

# Actionの分類ルール
#
# view_  -> view
# error_ -> error
# その他 -> event
#
# 例:
# event_app_launch -> event
# view_camera      -> view
# error_camera     -> error


ACTION_CTE = """
    SELECT
        r.id AS report_pk,
        r.date_bucket,
        r.app,
        a.name,
        a.action_count,

        CASE
            WHEN a.name LIKE 'view\\_%' ESCAPE '\\'
                THEN 'view'
            WHEN a.name LIKE 'error\\_%' ESCAPE '\\'
                THEN 'error'
            ELSE 'event'
        END AS category

    FROM raw_reports r

    CROSS JOIN LATERAL (
        SELECT
            item->>'name' AS name,

            SUM(
                COALESCE(
                    (item->>'count')::bigint,
                    0
                )
            ) AS action_count

        FROM jsonb_array_elements(
            CASE
                WHEN jsonb_typeof(r.payload->'events') = 'array'
                    THEN r.payload->'events'
                ELSE '[]'::jsonb
            END
        ) AS item

        WHERE item->>'name' IS NOT NULL

        GROUP BY item->>'name'
    ) a

    WHERE r.date_bucket = $1
"""


# ============================================================
# Dimension SQL
# ============================================================

# Rawのmetaから取得するDimensionに加えて、
# app_major/minor/patch、os_major/minor/patchから
# app_version、os_versionを生成する。


REPORT_DIMENSIONS_CTE = """
    SELECT
        r.id AS report_pk,
        r.date_bucket,
        r.app,
        d.key AS dimension,
        d.value #>> '{}' AS dimension_value

    FROM raw_reports r

    CROSS JOIN LATERAL jsonb_each(
        CASE
            WHEN jsonb_typeof(r.payload->'meta') = 'object'
                THEN r.payload->'meta'
            ELSE '{}'::jsonb
        END
    ) AS d

    WHERE
        r.date_bucket = $1
        AND d.key = ANY($2::text[])
        AND d.key NOT IN ('app_version', 'os_version')
        AND d.value <> 'null'::jsonb

    UNION ALL

    SELECT
        r.id AS report_pk,
        r.date_bucket,
        r.app,
        'app_version' AS dimension,

        CONCAT(
            r.payload->'meta'->>'app_major',
            '.',
            r.payload->'meta'->>'app_minor',
            '.',
            r.payload->'meta'->>'app_patch'
        ) AS dimension_value

    FROM raw_reports r

    WHERE
        r.date_bucket = $1
        AND r.payload->'meta'->>'app_major' IS NOT NULL
        AND r.payload->'meta'->>'app_minor' IS NOT NULL
        AND r.payload->'meta'->>'app_patch' IS NOT NULL

    UNION ALL

    SELECT
        r.id AS report_pk,
        r.date_bucket,
        r.app,
        'os_version' AS dimension,

        CONCAT(
            r.payload->'meta'->>'os_major',
            '.',
            r.payload->'meta'->>'os_minor',
            '.',
            r.payload->'meta'->>'os_patch'
        ) AS dimension_value

    FROM raw_reports r

    WHERE
        r.date_bucket = $1
        AND r.payload->'meta'->>'os_major' IS NOT NULL
        AND r.payload->'meta'->>'os_minor' IS NOT NULL
        AND r.payload->'meta'->>'os_patch' IS NOT NULL
"""


# ------------------------------------------------------------
# 1. daily_app_stats
# ------------------------------------------------------------

INSERT_APP_STATS = """
    WITH report_actions AS (
        SELECT
            r.id,
            r.date_bucket,
            r.app,

            COALESCE(
                SUM(a.action_count) FILTER (
                    WHERE a.category = 'event'
                ),
                0
            ) AS event_count,

            COALESCE(
                SUM(a.action_count) FILTER (
                    WHERE a.category = 'view'
                ),
                0
            ) AS view_count,

            COALESCE(
                SUM(a.action_count) FILTER (
                    WHERE a.name = 'event_app_launch'
                ),
                0
            ) AS launch_count,

            COALESCE(
                SUM(a.action_count) FILTER (
                    WHERE a.name = 'event_app_foreground'
                ),
                0
            ) AS foreground_count,

            COALESCE(
                SUM(a.action_count) FILTER (
                    WHERE a.category = 'error'
                ),
                0
            ) AS error_count

        FROM raw_reports r

        LEFT JOIN LATERAL (
            SELECT
                item->>'name' AS name,

                CASE
                    WHEN item->>'name' LIKE 'view\\_%' ESCAPE '\\'
                        THEN 'view'
                    WHEN item->>'name' LIKE 'error\\_%' ESCAPE '\\'
                        THEN 'error'
                    ELSE 'event'
                END AS category,

                COALESCE(
                    (item->>'count')::bigint,
                    0
                ) AS action_count

            FROM jsonb_array_elements(
                CASE
                    WHEN jsonb_typeof(r.payload->'events') = 'array'
                        THEN r.payload->'events'
                    ELSE '[]'::jsonb
                END
            ) AS item

            WHERE item->>'name' IS NOT NULL

        ) a ON TRUE

        WHERE r.date_bucket = $1

        GROUP BY
            r.id,
            r.date_bucket,
            r.app
    )

    INSERT INTO daily_app_stats (
        date_bucket,
        app,
        report_count,
        launch_count,
        foreground_count,
        event_count,
        view_count,
        error_report_count,
        error_count
    )

    SELECT
        date_bucket,
        app,
        COUNT(*),
        SUM(launch_count),
        SUM(foreground_count),
        SUM(event_count),
        SUM(view_count),

        COUNT(*) FILTER (
            WHERE error_count > 0
        ),

        SUM(error_count)

    FROM report_actions

    GROUP BY date_bucket, app
"""


# ------------------------------------------------------------
# 2. daily_dimension_stats
# ------------------------------------------------------------

INSERT_DIMENSION_STATS = f"""
    WITH dimensions AS (
        {REPORT_DIMENSIONS_CTE}
    )

    INSERT INTO daily_dimension_stats (
        date_bucket,
        app,
        dimension,
        dimension_value,
        report_count
    )

    SELECT
        date_bucket,
        app,
        dimension,
        dimension_value,
        COUNT(DISTINCT report_pk)

    FROM dimensions

    GROUP BY
        date_bucket,
        app,
        dimension,
        dimension_value
"""


# ------------------------------------------------------------
# 3. daily_action_stats
# ------------------------------------------------------------

INSERT_ACTION_STATS = f"""
    WITH actions AS (
        {ACTION_CTE}
    )

    INSERT INTO daily_action_stats (
        date_bucket,
        app,
        category,
        name,
        report_count,
        total_count
    )

    SELECT
        date_bucket,
        app,
        category,
        name,
        COUNT(DISTINCT report_pk),
        SUM(action_count)

    FROM actions

    GROUP BY
        date_bucket,
        app,
        category,
        name
"""


# ------------------------------------------------------------
# 4. daily_dimension_action_stats
# ------------------------------------------------------------

INSERT_DIMENSION_ACTION_STATS = f"""
    WITH actions AS (
        {ACTION_CTE}
    ),

    dimensions AS (
        {REPORT_DIMENSIONS_CTE}
    )

    INSERT INTO daily_dimension_action_stats (
        date_bucket,
        app,
        dimension,
        dimension_value,
        category,
        name,
        report_count,
        total_count
    )

    SELECT
        a.date_bucket,
        a.app,
        d.dimension,
        d.dimension_value,
        a.category,
        a.name,
        COUNT(DISTINCT a.report_pk),
        SUM(a.action_count)

    FROM actions a

    INNER JOIN dimensions d
        ON d.report_pk = a.report_pk

    GROUP BY
        a.date_bucket,
        a.app,
        d.dimension,
        d.dimension_value,
        a.category,
        a.name
"""


# ============================================================
# Aggregation
# ============================================================

async def aggregate_date(conn, date_bucket):
    """
    指定日のRawデータから4つの集計テーブルを再生成する。
    1日分を1トランザクションで処理する。
    """

    async with conn.transaction():

        # 既存の集計値を削除
        await conn.execute(
            """
            DELETE FROM daily_dimension_action_stats
            WHERE date_bucket = $1;
            """,
            date_bucket,
        )

        await conn.execute(
            """
            DELETE FROM daily_action_stats
            WHERE date_bucket = $1;
            """,
            date_bucket,
        )

        await conn.execute(
            """
            DELETE FROM daily_dimension_stats
            WHERE date_bucket = $1;
            """,
            date_bucket,
        )

        await conn.execute(
            """
            DELETE FROM daily_app_stats
            WHERE date_bucket = $1;
            """,
            date_bucket,
        )

        # 1. アプリ全体
        await conn.execute(
            INSERT_APP_STATS,
            date_bucket,
        )

        # 2. Dimension
        await conn.execute(
            INSERT_DIMENSION_STATS,
            date_bucket,
            list(DIMENSIONS),
        )

        # 3. Event / View / Error
        await conn.execute(
            INSERT_ACTION_STATS,
            date_bucket,
        )

        # 4. Dimension × Action
        await conn.execute(
            INSERT_DIMENSION_ACTION_STATS,
            date_bucket,
            list(DIMENSIONS),
        )


# ============================================================
# Main
# ============================================================

async def aggregate_reports():
    await init_asyncpg_pool()

    try:
        async with get_async_conn() as conn:

            logger.info(
                "Starting aggregation (days: %s)",
                AGGREGATION_DAYS,
            )

            # PostgreSQLのCURRENT_DATEを基準にする
            today = await conn.fetchval(
                "SELECT CURRENT_DATE"
            )

            success_count = 0
            failed_count = 0

            for offset in range(AGGREGATION_DAYS):
                date_bucket = today - timedelta(days=offset)

                try:
                    await aggregate_date(
                        conn,
                        date_bucket,
                    )

                    success_count += 1

                    logger.info(
                        "Aggregated: %s",
                        date_bucket,
                    )

                except Exception:
                    failed_count += 1

                    logger.exception(
                        "Failed to aggregate: %s",
                        date_bucket,
                    )

            logger.info(
                "Aggregation finished: success=%s, failed=%s",
                success_count,
                failed_count,
            )

            if failed_count > 0:
                raise RuntimeError(
                    f"{failed_count} date(s) failed aggregation"
                )

    except Exception:
        logger.exception("Aggregation process failed")
        raise

    finally:
        await close_asyncpg_pool()


if __name__ == "__main__":
    asyncio.run(aggregate_reports())
