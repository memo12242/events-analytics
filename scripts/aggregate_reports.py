
import sys
from pathlib import Path
from datetime import timedelta

sys.path.insert(
    0,
    str(Path(__file__).resolve().parent.parent / "app")
)

import asyncio
import json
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
# Device Model Mapping
# ============================================================

# device_modelの内部識別子は既存Dimensionにそのまま保存し、
# device_nameとして人間向けの製品名を別Dimensionで追加する。
IPHONE_MODELS = {
    # iPhone 18
    "iPhone19,4": "iPhone Duo",
    "iPhone19,2": "iPhone 18 Pro",
    "iPhone19,3": "iPhone 18 Pro Max",
    "iPhone19,7": "iPhone 18 Pro Max",

    # iPhone 17
    "iPhone18,1": "iPhone 17 Pro",
    "iPhone18,2": "iPhone 17 Pro Max",
    "iPhone18,3": "iPhone 17",
    "iPhone18,4": "iPhone Air",
    "iPhone18,5": "iPhone 17e",

    # iPhone 16
    "iPhone17,1": "iPhone 16 Pro",
    "iPhone17,2": "iPhone 16 Pro Max",
    "iPhone17,3": "iPhone 16",
    "iPhone17,4": "iPhone 16 Plus",
    "iPhone17,5": "iPhone 16e",

    # iPhone 15
    "iPhone16,1": "iPhone 15 Pro",
    "iPhone16,2": "iPhone 15 Pro Max",
    "iPhone15,4": "iPhone 15",
    "iPhone15,5": "iPhone 15 Plus",

    # iPhone 14
    "iPhone15,2": "iPhone 14 Pro",
    "iPhone15,3": "iPhone 14 Pro Max",
    "iPhone14,7": "iPhone 14",
    "iPhone14,8": "iPhone 14 Plus",
    "iPhone14,6": "iPhone SE (第3世代)",

    # iPhone 13
    "iPhone14,2": "iPhone 13 Pro",
    "iPhone14,3": "iPhone 13 Pro Max",
    "iPhone14,4": "iPhone 13 mini",
    "iPhone14,5": "iPhone 13",

    # iPhone 12
    "iPhone13,1": "iPhone 12 mini",
    "iPhone13,2": "iPhone 12",
    "iPhone13,3": "iPhone 12 Pro",
    "iPhone13,4": "iPhone 12 Pro Max",
    "iPhone12,8": "iPhone SE (第2世代)",

    # iPhone 11
    "iPhone12,1": "iPhone 11",
    "iPhone12,3": "iPhone 11 Pro",
    "iPhone12,5": "iPhone 11 Pro Max",

    # iPhone XS / XR
    "iPhone11,2": "iPhone XS",
    "iPhone11,4": "iPhone XS Max",
    "iPhone11,6": "iPhone XS Max",
    "iPhone11,8": "iPhone XR",

    # iPhone X / 8
    "iPhone10,1": "iPhone 8",
    "iPhone10,4": "iPhone 8",
    "iPhone10,2": "iPhone 8 Plus",
    "iPhone10,5": "iPhone 8 Plus",
    "iPhone10,3": "iPhone X",
    "iPhone10,6": "iPhone X",

    # iPhone 7
    "iPhone9,1": "iPhone 7",
    "iPhone9,3": "iPhone 7",
    "iPhone9,2": "iPhone 7 Plus",
    "iPhone9,4": "iPhone 7 Plus",

    # iPhone SE (第1世代) / 6s
    "iPhone8,4": "iPhone SE (第1世代)",
    "iPhone8,1": "iPhone 6s",
    "iPhone8,2": "iPhone 6s Plus",

    # iPhone 6
    "iPhone7,2": "iPhone 6",
    "iPhone7,1": "iPhone 6 Plus",

    # iPhone 5s / 5c / 5
    "iPhone6,1": "iPhone 5s",
    "iPhone6,2": "iPhone 5s",
    "iPhone5,3": "iPhone 5c",
    "iPhone5,4": "iPhone 5c",
    "iPhone5,1": "iPhone 5",
    "iPhone5,2": "iPhone 5",

    # iPhone 4 / 3GS / 3G / 初代
    "iPhone4,1": "iPhone 4s",
    "iPhone3,1": "iPhone 4",
    "iPhone3,2": "iPhone 4",
    "iPhone3,3": "iPhone 4",
    "iPhone2,1": "iPhone 3GS",
    "iPhone1,2": "iPhone 3G",
    "iPhone1,1": "iPhone",
}

IPHONE_MODELS_JSON = json.dumps(
    IPHONE_MODELS,
    ensure_ascii=False,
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
# app_version、os_versionを生成する。os_versionにはOS名も含める。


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
            r.payload->'meta'->>'os',
            ' ',
            r.payload->'meta'->>'os_major',
            '.',
            r.payload->'meta'->>'os_minor',
            '.',
            r.payload->'meta'->>'os_patch'
        ) AS dimension_value

    FROM raw_reports r

    WHERE
        r.date_bucket = $1
        AND r.payload->'meta'->>'os' IS NOT NULL
        AND r.payload->'meta'->>'os_major' IS NOT NULL
        AND r.payload->'meta'->>'os_minor' IS NOT NULL
        AND r.payload->'meta'->>'os_patch' IS NOT NULL

    UNION ALL

    -- device_modelは従来どおり保持し、製品名をdevice_nameとして追加する。
    SELECT
        r.id AS report_pk,
        r.date_bucket,
        r.app,
        'device_name' AS dimension,

        COALESCE(
            $3::jsonb ->> (r.payload->'meta'->>'device_model'),
            r.payload->'meta'->>'device_model'
        ) AS dimension_value

    FROM raw_reports r

    WHERE
        r.date_bucket = $1
        AND r.payload->'meta'->>'device_model' IS NOT NULL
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
            IPHONE_MODELS_JSON,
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
            IPHONE_MODELS_JSON,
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
