from __future__ import annotations

from typing import Any

import pandas as pd
from sqlalchemy import inspect, text

from config.settings import settings
from load.db_connection import get_engine
from utils.logger import get_logger


logger = get_logger(__name__)


def get_existing_table_columns(table_name: str, schema_name: str | None = None) -> list[str]:
    """
    Mengambil daftar kolom yang sudah ada di tabel MySQL.

    Fungsi ini tidak membuat kolom baru.
    Loader hanya akan memasukkan kolom yang memang sudah ada di tabel target.
    """
    engine = get_engine()
    inspector = inspect(engine)

    if not inspector.has_table(table_name, schema=schema_name):
        raise ValueError(
            f"Tabel target tidak ditemukan: {schema_name or settings.DB_NAME}.{table_name}"
        )

    columns = inspector.get_columns(table_name, schema=schema_name)
    return [col["name"] for col in columns]


def filter_dataframe_to_table_columns(
    df: pd.DataFrame,
    table_name: str,
    schema_name: str | None = None,
) -> tuple[pd.DataFrame, list[str]]:
    """
    Menyesuaikan DataFrame dengan struktur tabel target.

    Kolom yang tidak ada di tabel target akan di-skip agar proses load aman.
    Return:
    - DataFrame yang hanya berisi kolom valid
    - list kolom yang di-skip
    """
    existing_columns = get_existing_table_columns(
        table_name=table_name,
        schema_name=schema_name,
    )

    df_columns = df.columns.tolist()

    valid_columns = [col for col in df_columns if col in existing_columns]
    skipped_columns = [col for col in df_columns if col not in existing_columns]

    df_filtered = df[valid_columns].copy()

    return df_filtered, skipped_columns


def convert_nan_to_none(df: pd.DataFrame) -> pd.DataFrame:
    """
    Mengubah NaN / NaT / pd.NA menjadi None agar aman dikirim ke MySQL.
    """
    return df.where(pd.notnull(df), None)


def load_dataframe_append(
    df: pd.DataFrame,
    table_name: str,
    schema_name: str | None = None,
    batch_size: int | None = None,
    dry_run: bool | None = None,
) -> dict[str, Any]:
    """
    Load DataFrame ke tabel MySQL menggunakan mode append.

    Catatan:
    - Fungsi ini tidak auto-add column.
    - Kolom yang tidak ada di tabel target akan di-skip.
    - Cocok untuk raw layer tahap awal.
    """
    if batch_size is None:
        batch_size = settings.BATCH_SIZE

    if dry_run is None:
        dry_run = settings.DRY_RUN

    if df.empty:
        logger.warning("DataFrame kosong. Tidak ada data yang diload.")
        return {
            "status": "skipped",
            "reason": "empty_dataframe",
            "rows_input": 0,
            "rows_loaded": 0,
            "skipped_columns": [],
        }

    df_filtered, skipped_columns = filter_dataframe_to_table_columns(
        df=df,
        table_name=table_name,
        schema_name=schema_name,
    )

    if df_filtered.empty:
        logger.warning(
            "Tidak ada kolom DataFrame yang cocok dengan tabel target %s.",
            table_name,
        )
        return {
            "status": "skipped",
            "reason": "no_matching_columns",
            "rows_input": len(df),
            "rows_loaded": 0,
            "skipped_columns": skipped_columns,
        }

    if skipped_columns:
        logger.warning(
            "Ada %s kolom yang di-skip karena tidak ada di tabel %s: %s",
            len(skipped_columns),
            table_name,
            skipped_columns,
        )

    df_filtered = convert_nan_to_none(df_filtered)

    logger.info(
        "Siap load ke table=%s | rows=%s | columns=%s | dry_run=%s",
        table_name,
        len(df_filtered),
        len(df_filtered.columns),
        dry_run,
    )

    if dry_run:
        logger.info("DRY_RUN aktif. Data tidak benar-benar dimasukkan ke database.")
        return {
            "status": "dry_run",
            "rows_input": len(df),
            "rows_loaded": 0,
            "columns_loaded": df_filtered.columns.tolist(),
            "skipped_columns": skipped_columns,
        }

    engine = get_engine()

    with engine.begin() as conn:
        df_filtered.to_sql(
            name=table_name,
            con=conn,
            schema=schema_name,
            if_exists="append",
            index=False,
            chunksize=batch_size,
            method="multi",
        )

    logger.info(
        "Load append selesai. table=%s | rows_loaded=%s",
        table_name,
        len(df_filtered),
    )

    return {
        "status": "success",
        "rows_input": len(df),
        "rows_loaded": len(df_filtered),
        "columns_loaded": df_filtered.columns.tolist(),
        "skipped_columns": skipped_columns,
    }


def count_table_rows(table_name: str, schema_name: str | None = None) -> int:
    """
    Menghitung jumlah row di tabel target.
    Berguna untuk validasi ringan setelah load.
    """
    engine = get_engine()

    full_table_name = f"`{table_name}`"
    if schema_name:
        full_table_name = f"`{schema_name}`.`{table_name}`"

    query = text(f"SELECT COUNT(*) AS total_rows FROM {full_table_name}")

    with engine.connect() as conn:
        result = conn.execute(query)
        row = result.fetchone()

    return int(row.total_rows)