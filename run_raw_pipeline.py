from __future__ import annotations

import argparse
import hashlib
from datetime import datetime
from typing import Any

import pandas as pd

from config.schema_registry import get_schema_registry
from core.etl_core import prepare_dataframe_with_registry, feedback_to_dataframe
from extract.gsheet_extractor import extract_sources_by_config_tab
from load.load_to_db import load_dataframe_append, count_table_rows
from transform.transformer import combine_source_data
from utils.logger import get_logger


logger = get_logger(__name__)


def generate_unique_id(row: pd.Series) -> str:
    """
    Membuat unique_id readable untuk raw layer.

    Format:
    source_label_00001

    Contoh:
    iklan-dan-meta1_00001
    iklan-dan-meta1_00002
    iklan-dan-meta2_00001
    """

    source_label = str(row.get("source_label", "")).strip()

    row_identifier = (
        row.get("no")
        or row.get("row")
        or row.get("id")
        or row.name
    )

    try:
        row_number = int(float(row_identifier))
        row_number_text = str(row_number).zfill(5)
    except Exception:
        row_number_text = str(row_identifier).strip()

    if not source_label:
        source_label = "unknown_source"

    return f"{source_label}_{row_number_text}"


def generate_row_hash(row: pd.Series) -> str:
    """
    Membuat hash isi row untuk mendeteksi perubahan data.

    Kolom teknis tidak dimasukkan ke hash agar perubahan timestamp
    tidak membuat row_hash selalu berubah.
    """

    exclude_columns = {
        "row_hash",
        "created_at",
        "updated_at",
    }

    values = []

    for col in sorted(row.index):
        if col in exclude_columns:
            continue

        values.append(f"{col}={row.get(col, '')}")

    raw_value = "|".join(values)

    return hashlib.md5(raw_value.encode("utf-8")).hexdigest()


def sort_raw_dataframe(
    df: pd.DataFrame,
    source_order: list[str] | None = None,
) -> pd.DataFrame:
    """
    Mengurutkan data raw sebelum masuk ke database.

    Urutan:
    1. Urutan source sesuai config tab
    2. Nomor row dari kolom no / id

    Tujuannya agar data yang di-insert ke database sudah rapi:
    iklan-dan-meta1 id 1..n
    iklan-dan-meta2 id 1..n
    iklan-dan-meta3 id 1..n
    """

    df = df.copy()

    if "source_label" not in df.columns:
        return df.reset_index(drop=True)

    if source_order:
        source_order_map = {
            str(source_label): index
            for index, source_label in enumerate(source_order)
        }

        df["_sort_source_order"] = (
            df["source_label"]
            .astype(str)
            .map(source_order_map)
            .fillna(999999)
            .astype(int)
        )
    else:
        df["_sort_source_order"] = 0

    if "no" in df.columns:
        df["_sort_row_number"] = pd.to_numeric(df["no"], errors="coerce")
    elif "id" in df.columns:
        df["_sort_row_number"] = pd.to_numeric(df["id"], errors="coerce")
    else:
        df["_sort_row_number"] = range(1, len(df) + 1)

    df["_sort_row_number"] = df["_sort_row_number"].fillna(999999999)

    df = df.sort_values(
        by=["_sort_source_order", "_sort_row_number"],
        ascending=[True, True],
        kind="mergesort",
    ).reset_index(drop=True)

    df = df.drop(
        columns=[
            "_sort_source_order",
            "_sort_row_number",
        ]
    )

    return df


def add_raw_technical_columns(df: pd.DataFrame) -> pd.DataFrame:
    """
    Menambahkan kolom teknis raw layer secara reusable.

    Kolom teknis:
    - unique_id
    - row_hash
    - sync
    - created_at
    - updated_at
    """

    df = df.copy()

    now = datetime.now()

    df["unique_id"] = df.apply(generate_unique_id, axis=1)
    df["row_hash"] = df.apply(generate_row_hash, axis=1)
    df["sync"] = "ACTIVE"
    df["created_at"] = now
    df["updated_at"] = now

    return df


def run_raw_pipeline(
    config_tab_name: str,
    project_name: str,
    target_table: str,
    dry_run: bool = True,
) -> dict[str, Any]:
    """
    Runner reusable untuk raw pipeline.

    Alur:
    1. Extract source aktif dari config tab
    2. Gabungkan DataFrame
    3. Urutkan data berdasarkan source dan nomor row
    4. Tambahkan kolom teknis raw layer
    5. Ambil schema registry
    6. Validasi dan mapping kolom via etl_core
    7. Load ke MySQL atau dry run
    """

    logger.info(
        "RAW PIPELINE START | config_tab=%s | project=%s | target_table=%s | dry_run=%s",
        config_tab_name,
        project_name,
        target_table,
        dry_run,
    )

    source_data = extract_sources_by_config_tab(config_tab_name)

    if not source_data:
        logger.warning("Tidak ada source data yang berhasil diextract.")
        return {
            "status": "skipped",
            "reason": "no_source_data",
            "rows_extracted": 0,
            "rows_prepared": 0,
            "rows_loaded": 0,
        }

    source_order = list(source_data.keys())

    df_raw = combine_source_data(source_data)

    if df_raw.empty:
        logger.warning("DataFrame raw kosong setelah combine.")
        return {
            "status": "skipped",
            "reason": "empty_combined_dataframe",
            "rows_extracted": 0,
            "rows_prepared": 0,
            "rows_loaded": 0,
        }

    logger.info(
        "Data berhasil digabung | rows=%s | columns=%s",
        len(df_raw),
        len(df_raw.columns),
    )

    df_raw = sort_raw_dataframe(
        df=df_raw,
        source_order=source_order,
    )

    df_raw = add_raw_technical_columns(df_raw)

    registry_df = get_schema_registry(
        project_name=project_name,
        target_table=target_table,
    )

    prepared_df, feedbacks = prepare_dataframe_with_registry(
        df=df_raw,
        registry_df=registry_df,
        project_name=project_name,
        target_table=target_table,
        source_label=config_tab_name,
    )

    feedback_df = feedback_to_dataframe(feedbacks)

    logger.info(
        "Core validation selesai | rows_prepared=%s | feedback_count=%s",
        len(prepared_df),
        len(feedback_df),
    )

    if not feedback_df.empty:
        print("\n=== FEEDBACK SUMMARY ===")
        print(feedback_df["feedback_type"].value_counts())

        print("\n=== FEEDBACK PREVIEW ===")
        print(feedback_df.head(20))

    print("\n=== PREPARED DATA PREVIEW ===")
    print(f"Rows   : {len(prepared_df)}")
    print(f"Columns: {prepared_df.columns.tolist()}")
    print(prepared_df.head(10))

    load_result = load_dataframe_append(
        df=prepared_df,
        table_name=target_table,
        schema_name=None,
        dry_run=dry_run,
    )

    logger.info("Load result: %s", load_result)

    table_count_after = None

    if not dry_run and load_result.get("status") == "success":
        table_count_after = count_table_rows(target_table)

    return {
        "status": load_result.get("status"),
        "config_tab_name": config_tab_name,
        "project_name": project_name,
        "target_table": target_table,
        "dry_run": dry_run,
        "rows_extracted": len(df_raw),
        "rows_prepared": len(prepared_df),
        "rows_loaded": load_result.get("rows_loaded", 0),
        "feedback_count": len(feedback_df),
        "skipped_columns": load_result.get("skipped_columns", []),
        "table_count_after": table_count_after,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Reusable raw ETL pipeline runner"
    )

    parser.add_argument(
        "--config-tab",
        required=True,
        help="Nama config tab, contoh: contents, CTWA_leads, everpro_leads",
    )

    parser.add_argument(
        "--project",
        required=True,
        help="Nama project untuk schema registry, contoh: CONTENTS, CTWA, EVERPRO",
    )

    parser.add_argument(
        "--target-table",
        required=True,
        help="Nama tabel target raw, contoh: contents_raw_data",
    )

    parser.add_argument(
        "--run",
        action="store_true",
        help="Jika diberikan, data benar-benar diload ke database. Default-nya dry run.",
    )

    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()

    result = run_raw_pipeline(
        config_tab_name=args.config_tab,
        project_name=args.project,
        target_table=args.target_table,
        dry_run=not args.run,
    )

    print("\n=== PIPELINE RESULT ===")
    print(result)