"""Download a reproducible NYC 311 master dataset as Parquet.

The Socrata API returns at most 50,000 rows per request. This script pages over
the latest one million service requests, preserving a stable sort, and writes a
columnar Parquet file for reuse by Elasticsearch, Spark, DuckDB, and other tools.
"""

import argparse
import json
import os
import time
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pyarrow as pa
import pyarrow.parquet as pq


PROJECT_DIR = Path(__file__).resolve().parents[1]
DEFAULT_OUTPUT = PROJECT_DIR / "data" / "nyc311-master.parquet"
DATASET_URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
DEFAULT_ROW_LIMIT = 1_000_000
MAX_PAGE_SIZE = 50_000
DEFAULT_PAGE_SIZE = 10_000

SCHEMA = pa.schema(
    [
        pa.field("unique_key", pa.string(), nullable=False),
        pa.field("created_date", pa.string()),
        pa.field("closed_date", pa.string()),
        pa.field("resolution_action_updated_date", pa.string()),
        pa.field("agency", pa.string()),
        pa.field("agency_name", pa.string()),
        pa.field("complaint_type", pa.string()),
        pa.field("descriptor", pa.string()),
        pa.field("descriptor_2", pa.string()),
        pa.field("location_type", pa.string()),
        pa.field("incident_zip", pa.string()),
        pa.field("incident_address", pa.string()),
        pa.field("city", pa.string()),
        pa.field("borough", pa.string()),
        pa.field("status", pa.string()),
        pa.field("resolution_description", pa.string()),
        pa.field("open_data_channel_type", pa.string()),
        pa.field("latitude", pa.float64()),
        pa.field("longitude", pa.float64()),
    ]
)

FIELD_NAMES = [field.name for field in SCHEMA]
STRING_FIELDS = {
    field.name for field in SCHEMA if field.type == pa.string()
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download a reusable NYC 311 master Parquet dataset."
    )
    parser.add_argument(
        "--rows",
        type=int,
        default=DEFAULT_ROW_LIMIT,
        help=f"Number of most recent records to download (default: {DEFAULT_ROW_LIMIT:,}).",
    )
    parser.add_argument(
        "--page-size",
        type=int,
        default=DEFAULT_PAGE_SIZE,
        help=f"Socrata page size, at most {MAX_PAGE_SIZE:,} (default: %(default)s).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT,
        help=f"Parquet output path (default: {DEFAULT_OUTPUT}).",
    )
    return parser.parse_args()


def fetch_page(offset: int, limit: int) -> list[dict[str, Any]]:
    params = {
        "$select": ",".join(FIELD_NAMES),
        "$order": "created_date DESC, unique_key DESC",
        "$limit": str(limit),
        "$offset": str(offset),
    }
    url = f"{DATASET_URL}?{urlencode(params)}"
    request = Request(
        url,
        headers={
            "User-Agent": "TAP-NYC311-master/1.0",
            "Accept": "application/json",
        },
    )

    for attempt in range(1, 6):
        try:
            with urlopen(request, timeout=180) as response:
                return json.load(response)
        except HTTPError as error:
            retryable = error.code in (429, 500, 502, 503, 504)
            if not retryable or attempt == 5:
                raise
            retry_after = error.headers.get("Retry-After")
            delay = float(retry_after) if retry_after else 2**attempt
            print(f"HTTP {error.code}; retrying page in {delay:.0f}s")
        except URLError:
            if attempt == 5:
                raise
            delay = 2**attempt
            print(f"Network error; retrying page in {delay:.0f}s")
        time.sleep(delay)

    raise RuntimeError("Unreachable retry state")


def normalize_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    normalized = []
    for row in rows:
        document = {
            field: (
                str(row[field])
                if field in STRING_FIELDS and row.get(field) not in (None, "")
                else row.get(field)
            )
            for field in FIELD_NAMES
        }
        for field in ("latitude", "longitude"):
            value = document[field]
            document[field] = float(value) if value not in (None, "") else None
        normalized.append(document)
    return normalized


def download_master(row_limit: int, page_size: int, output: Path) -> int:
    if row_limit < 1:
        raise ValueError("--rows must be at least 1")
    if not 1 <= page_size <= MAX_PAGE_SIZE:
        raise ValueError(f"--page-size must be between 1 and {MAX_PAGE_SIZE:,}")

    output = output.resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary_output = output.with_suffix(f"{output.suffix}.part")
    if temporary_output.exists():
        temporary_output.unlink()

    downloaded = 0
    started_at = time.monotonic()
    with pq.ParquetWriter(
        temporary_output,
        SCHEMA,
        compression="zstd",
        use_dictionary=True,
    ) as writer:
        while downloaded < row_limit:
            limit = min(page_size, row_limit - downloaded)
            rows = fetch_page(downloaded, limit)
            if not rows:
                raise RuntimeError(
                    f"Source exhausted at {downloaded:,} rows; requested {row_limit:,}"
                )
            table = pa.Table.from_pylist(normalize_rows(rows), schema=SCHEMA)
            writer.write_table(table)
            downloaded += len(rows)
            elapsed = time.monotonic() - started_at
            rate = downloaded / elapsed if elapsed else 0
            print(
                f"Downloaded {downloaded:,}/{row_limit:,} rows "
                f"({rate:,.0f} rows/s)",
                flush=True,
            )

    os.replace(temporary_output, output)
    return downloaded


def main() -> None:
    args = parse_args()
    rows = download_master(args.rows, args.page_size, args.output)
    parquet_file = pq.ParquetFile(args.output)
    print(
        f"Wrote {rows:,} rows to {args.output.resolve()} "
        f"({parquet_file.metadata.serialized_size:,} metadata bytes)"
    )


if __name__ == "__main__":
    main()
