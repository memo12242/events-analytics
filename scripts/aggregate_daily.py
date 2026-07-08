#!/usr/bin/env python3
from __future__ import annotations

import argparse
import asyncio
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

import asyncpg


# scripts/ から app/config.py を読めるようにする
ROOT_DIR = Path(__file__).resolve().parents[1]
APP_DIR = ROOT_DIR / "app"
sys.path.insert(0, str(APP_DIR))

from config import settings  # noqa: E402


AGGREGATE_SQL = """
WITH expanded AS (
    SELECT
        r.date_bucket,
        r.app,
        e ->> 'name' AS event_name,

        concat_ws(
            '.',
            r.payload #>> '{meta,app_major}',
            r.payload #>> '{meta,app_minor}',
            r.payload #>> '{meta,app_patch}'
        ) AS app_version,

        COALESCE(r.payload #>> '{meta,os}', 'unknown') AS os,
        COALESCE((r.payload #>> '{meta,os_major}')::int, 0) AS os_major,
        COALESCE((r.payload #>> '{meta,os_minor}')::int, 0) AS os_minor,

        COALESCE(r.payload #>> '{meta,language}', 'unknown') AS language,
        COALESCE(r.payload #>> '{meta,country}', 'unknown') AS country,

        COALESCE((e ->> 'count')::bigint, 0) AS event_count
    FROM raw_reports r
    CROSS JOIN LATERAL jsonb_array_elements(r.payload -> 'events') AS e
    WHERE r.date_bucket >= $1
      AND r.date_bucket <= $2
),
aggregated AS (
    SELECT
        date_bucket,
        app,
        event_name,
        app_version,
        os,
        os_major,
        os_minor,
        language,
        country,
        SUM(event_count)::bigint AS count
    FROM expanded
    WHERE event_name IS NOT NULL
      AND event_name <> ''
    GROUP BY
        date_bucket,
        app,
        event_name,
        app_version,
        os,
        os_major,
        os_minor,
        language,
        country
)
INSERT INTO daily_event_counts (
    date_bucket,
    app,
    event_name,
    app_version,
    os,
    os_major,
    os_minor,
    language,
    country,
    count,
    updated_at
)
SELECT
    date_bucket,
    app,
    event_name,
    app_version,
    os,
    os_major,
    os_minor,
    language,
    country,
    count,
    now()
FROM aggregated
ON CONFLICT (
    date_bucket,
    app,
    event_name,
    app_version,
    os,
    os_major,
    os_minor,
    language,
    country
)
DO UPDATE SET
    count = EXCLUDED.count,
    updated_at = now()
;
"""


DELETE_DAILY_SQL = """
DELETE FROM daily_event_counts
WHERE date_bucket >= $1
  AND date_bucket <= $2
;
"""


COUNT_RAW_SQL = """
SELECT COUNT(*)
FROM raw_reports
WHERE date_bucket >= $1
  AND date_bucket <= $2
;
"""


COUNT_DAILY_SQL = """
SELECT COUNT(*)
FROM daily_event_counts
WHERE date_bucket >= $1
  AND date_bucket <= $2
;
"""


def parse_date(value: str) -> date:
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError as e:
        raise argparse.ArgumentTypeError(
            f"Invalid date: {value}. Use YYYY-MM-DD."
        ) from e


def default_start_date(days: int) -> date:
    return date.today() - timedelta(days=days - 1)


async def aggregate(
    start_date: date,
    end_date: date,
    dry_run: bool,
) -> None:
    if start_date > end_date:
        raise ValueError("start_date must be <= end_date")

    conn = await asyncpg.connect(settings.db_dsn)

    try:
        async with conn.transaction():
            raw_count = await conn.fetchval(COUNT_RAW_SQL, start_date, end_date)

            print(f"対象期間: {start_date} 〜 {end_date}")
            print(f"raw_reports: {raw_count} 件")

            if dry_run:
                print("dry-run のためDBは更新しません")
                return

            # 再実行しても二重加算・古い集計残りが起きないように、
            # 対象期間の集計済みデータだけ一度削除する
            deleted_daily = await conn.execute(
                DELETE_DAILY_SQL,
                start_date,
                end_date,
            )
            print(f"daily_event_counts 削除: {deleted_daily}")

            await conn.execute(
                AGGREGATE_SQL,
                start_date,
                end_date,
            )

            daily_count = await conn.fetchval(
                COUNT_DAILY_SQL,
                start_date,
                end_date,
            )
            print(f"daily_event_counts 作成後: {daily_count} 行")

    finally:
        await conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Aggregate raw_reports into daily_event_counts."
    )

    parser.add_argument(
        "--start",
        type=parse_date,
        default=None,
        help="集計開始日。例: 2026-07-01",
    )
    parser.add_argument(
        "--end",
        type=parse_date,
        default=None,
        help="集計終了日。例: 2026-07-08",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=14,
        help="--start/--end 未指定時に、直近何日分を集計するか。デフォルト14日。",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="件数確認だけ行い、DBは更新しない。",
    )

    args = parser.parse_args()

    end_date = args.end or date.today()
    start_date = args.start or default_start_date(args.days)

    asyncio.run(
        aggregate(
            start_date=start_date,
            end_date=end_date,
            dry_run=args.dry_run,
        )
    )


if __name__ == "__main__":
    main()