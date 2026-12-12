"""Chunked zstd Parquet export with optional Google Cloud Storage upload."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from importlib import import_module
from itertools import islice
from pathlib import Path
from typing import Any


@dataclass(frozen=True, slots=True)
class ExportResult:
    path: Path
    rows_exported: int
    chunks_written: int
    gcs_uri: str | None = None


def export_parquet(
    rows: Iterable[Mapping[str, object]],
    output_path: Path,
    *,
    max_rows_per_chunk: int,
    gcs_bucket: str | None = None,
    gcs_object_name: str | None = None,
) -> ExportResult:
    """Write bounded batches to a zstd Parquet file and optionally upload it."""
    if max_rows_per_chunk <= 0:
        raise ValueError("max_rows_per_chunk must be greater than zero")
    try:
        pyarrow: Any = import_module("pyarrow")
        parquet: Any = import_module("pyarrow.parquet")
    except ImportError as exc:
        raise RuntimeError(
            "Parquet export requires pyarrow; install the 'export' extra."
        ) from exc

    output_path.parent.mkdir(parents=True, exist_ok=True)
    row_iterator = iter(rows)
    first_chunk = list(islice(row_iterator, max_rows_per_chunk))
    if not first_chunk:
        raise ValueError("cannot export an empty row iterator without a schema")

    first_table = pyarrow.Table.from_pylist(first_chunk)
    schema = first_table.schema
    row_count = len(first_chunk)
    chunks_written = 1
    with parquet.ParquetWriter(
        str(output_path),
        schema,
        compression="zstd",
    ) as writer:
        writer.write_table(first_table)
        while chunk := list(islice(row_iterator, max_rows_per_chunk)):
            table = pyarrow.Table.from_pylist(chunk, schema=schema)
            writer.write_table(table)
            row_count += len(chunk)
            chunks_written += 1

    gcs_uri: str | None = None
    if gcs_bucket is not None:
        try:
            storage: Any = import_module("google.cloud.storage")
        except ImportError as exc:
            raise RuntimeError(
                "GCS upload requires google-cloud-storage and Application "
                "Default Credentials."
            ) from exc
        object_name = gcs_object_name or output_path.name
        storage.Client().bucket(gcs_bucket).blob(object_name).upload_from_filename(
            str(output_path)
        )
        gcs_uri = f"gs://{gcs_bucket}/{object_name}"

    return ExportResult(
        path=output_path,
        rows_exported=row_count,
        chunks_written=chunks_written,
        gcs_uri=gcs_uri,
    )
