from __future__ import annotations

import argparse
import hashlib
from datetime import datetime
from typing import Any

import pandas as pd
from sqlalchemy import text

from extract.gsheet_extractor import extract_sources_by_config_tab
from load.db_connection import get_engine
from utils.logger import get_logger


logger = get_logger(__name__)


# ============================================================
# KONFIGURASI UTAMA LP FORM
# ============================================================

CONFIG_TAB_NAME = "insert_lead"
PROJECT_NAME = "LP_FORM"
TARGET_TABLE = "leads_master_v2"


# ============================================================
# KOLOM YANG SENGAJA DIABAIKAN
# ============================================================

IGNORED_COLUMNS = {
    # metadata extractor yang belum dipakai di target table
    "source_project",
    "source_config_tab",
    "source_spreadsheet_id",
    "source_tab_name",

    # kolom eksperimen / kolom tidak dipakai
    "test_kolom",
    "new_kolom",
    "kolom_baru_dua",
    "kolom_baru",
    "kolom_reni",
    "kolom_baru_lah_pokoknya",
    "test",
}


# ============================================================
# SCHEMA REGISTRY LP FORM
# ============================================================

LP_FORM_SCHEMA = [
    # Kolom unik / source di kiri
    {"source_column": "row", "target_column": "source_id", "python_type": "integer", "default_value": None},
    {"source_column": "source_label", "target_column": "source_sheet", "python_type": "string", "default_value": None},

    # Kolom data utama
    {"source_column": "row", "target_column": "row", "python_type": "integer", "default_value": None},
    {"source_column": "entry_year", "target_column": "entry_year", "python_type": "integer", "default_value": None},
    {"source_column": "entry_month", "target_column": "entry_month", "python_type": "string", "default_value": None},
    {"source_column": "entry_date", "target_column": "entry_date", "python_type": "date", "default_value": None},
    {"source_column": "input_date", "target_column": "input_date", "python_type": "date", "default_value": None},
    {"source_column": "unit", "target_column": "unit", "python_type": "string", "default_value": None},
    {"source_column": "team", "target_column": "team", "python_type": "string", "default_value": None},
    {"source_column": "lead_name", "target_column": "lead_name", "python_type": "string", "default_value": None},
    {"source_column": "phone_number", "target_column": "phone_number", "python_type": "string", "default_value": None},
    {"source_column": "whatsapp_link", "target_column": "link_whatsapp", "python_type": "string", "default_value": None},
    {"source_column": "lead_category", "target_column": "lead_category", "python_type": "string", "default_value": None},
    {"source_column": "lead_source", "target_column": "lead_source", "python_type": "string", "default_value": None},
    {"source_column": "lead_type", "target_column": "lead_type", "python_type": "string", "default_value": None},
    {"source_column": "is_valid", "target_column": "is_valid", "python_type": "boolean", "default_value": None},
    {"source_column": "product_name", "target_column": "product_name", "python_type": "string", "default_value": None},
    {"source_column": "advertiser", "target_column": "advertiser", "python_type": "string", "default_value": None},
    {"source_column": "customer_service", "target_column": "customer_service", "python_type": "string", "default_value": None},
    {"source_column": "landing_page", "target_column": "landing_page", "python_type": "string", "default_value": None},
    {"source_column": "content_name", "target_column": "content_name", "python_type": "string", "default_value": None},
    {"source_column": "content_type", "target_column": "content_type", "python_type": "string", "default_value": None},
    {"source_column": "campaign_issue", "target_column": "campaign_issue", "python_type": "string", "default_value": None},
    {"source_column": "content_month", "target_column": "content_month", "python_type": "string", "default_value": None},
    {"source_column": "response", "target_column": "response", "python_type": "string", "default_value": None},
    {"source_column": "description", "target_column": "description", "python_type": "string", "default_value": None},
    {"source_column": "standard_price", "target_column": "standard_price", "python_type": "integer", "default_value": None},
    {"source_column": "quantity", "target_column": "quantity", "python_type": "integer", "default_value": None},
    {"source_column": "district", "target_column": "district", "python_type": "string", "default_value": None},
    {"source_column": "regency", "target_column": "regency", "python_type": "string", "default_value": None},
    {"source_column": "province", "target_column": "province", "python_type": "string", "default_value": None},
    {"source_column": "complaint", "target_column": "complaint", "python_type": "string", "default_value": None},
    {"source_column": "age", "target_column": "age", "python_type": "integer", "default_value": None},
    {"source_column": "gender", "target_column": "gender", "python_type": "string", "default_value": None},
    {"source_column": "category_consumption", "target_column": "category_consumption", "python_type": "string", "default_value": None},
]


# ============================================================
# URUTAN KOLOM FINAL DI DATABASE
# ============================================================

FINAL_COLUMN_ORDER = [
    # kolom unik/source di kiri
    "unique_id",
    "source_id",
    "source_sheet",

    # data utama
    "row",
    "entry_year",
    "entry_month",
    "entry_date",
    "input_date",
    "unit",
    "team",
    "lead_name",
    "phone_number",
    "link_whatsapp",
    "lead_category",
    "lead_source",
    "lead_type",
    "is_valid",
    "product_name",
    "advertiser",
    "customer_service",
    "landing_page",
    "content_name",
    "content_type",
    "campaign_issue",
    "content_month",
    "response",
    "description",
    "standard_price",
    "quantity",
    "district",
    "regency",
    "province",
    "complaint",
    "age",
    "gender",
    "category_consumption",

    # kolom teknis
    "row_hash",
    "sync_status",

    # timestamp paling kanan
    "created_at",
    "updated_at",
]


# ============================================================
# HELPER: NORMALISASI DAN COMBINE DATA
# ============================================================

def normalize_column_name(column_name: str) -> str:
    """
    Standarisasi nama kolom agar aman diproses Python dan database.
    """
    col = str(column_name).strip().lower()

    replacements = {
        " ": "_",
        "-": "_",
        "/": "_",
        "\\": "_",
        ".": "_",
        "(": "",
        ")": "",
        "[": "",
        "]": "",
        "\n": "_",
        "\r": "",
    }

    for old, new in replacements.items():
        col = col.replace(old, new)

    while "__" in col:
        col = col.replace("__", "_")

    return col.strip("_")


def normalize_dataframe_columns(df: pd.DataFrame) -> pd.DataFrame:
    """
    Normalisasi seluruh nama kolom DataFrame.
    """
    df = df.copy()
    df.columns = [normalize_column_name(col) for col in df.columns]
    return df


def combine_lp_form_data(source_data: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """
    Menggabungkan seluruh source LP Form menjadi satu DataFrame.
    """
    frames = []

    for source_label, df in source_data.items():
        if df.empty:
            logger.warning("Skip source kosong: %s", source_label)
            continue

        df_clean = normalize_dataframe_columns(df)
        frames.append(df_clean)

    if not frames:
        return pd.DataFrame()

    combined_df = pd.concat(frames, ignore_index=True, sort=False)

    return combined_df


# ============================================================
# HELPER: DROP KOLOM YANG TIDAK DIPAKAI
# ============================================================

def drop_ignored_columns(df: pd.DataFrame) -> pd.DataFrame:
    """
    Menghapus kolom yang memang tidak digunakan di target database.
    """
    df = df.copy()

    existing_ignored_columns = [
        col for col in IGNORED_COLUMNS
        if col in df.columns
    ]

    if existing_ignored_columns:
        logger.info("Drop ignored columns: %s", existing_ignored_columns)
        df = df.drop(columns=existing_ignored_columns)

    return df


# ============================================================
# HELPER: MAPPING SCHEMA
# ============================================================

def apply_schema_mapping(df: pd.DataFrame) -> pd.DataFrame:
    """
    Mapping kolom source ke kolom target berdasarkan LP_FORM_SCHEMA.
    Hanya kolom yang terdaftar di LP_FORM_SCHEMA yang akan diproses.
    """
    df = df.copy()
    output_df = pd.DataFrame(index=df.index)

    for rule in LP_FORM_SCHEMA:
        source_column = rule["source_column"]
        target_column = rule["target_column"]
        default_value = rule.get("default_value")

        if source_column in df.columns:
            output_df[target_column] = df[source_column]
        else:
            output_df[target_column] = default_value
            logger.warning(
                "Source column tidak ditemukan, pakai default | source=%s | target=%s",
                source_column,
                target_column,
            )

    return output_df


# ============================================================
# HELPER: CAST TIPE DATA
# ============================================================

def cast_boolean_value(value):
    """
    Mengubah berbagai bentuk boolean menjadi 1/0.
    """
    if pd.isna(value):
        return pd.NA

    value_text = str(value).strip().lower()

    true_values = {"true", "1", "yes", "y", "valid", "aktif", "active"}
    false_values = {"false", "0", "no", "n", "invalid", "tidak", "nonaktif", "inactive"}

    if value_text in true_values:
        return 1

    if value_text in false_values:
        return 0

    return pd.NA


def cast_series(series: pd.Series, python_type: str) -> pd.Series:
    """
    Mengubah tipe data Series berdasarkan python_type di schema.
    """
    python_type = str(python_type).strip().lower()

    if python_type == "string":
        return series.astype("string").where(series.notna(), None)

    if python_type == "integer":
        return pd.to_numeric(series, errors="coerce").astype("Int64")

    if python_type == "float":
        return pd.to_numeric(series, errors="coerce")

    if python_type == "date":
        return pd.to_datetime(series, errors="coerce").dt.date

    if python_type == "datetime":
        return pd.to_datetime(series, errors="coerce")

    if python_type == "boolean":
        return series.apply(cast_boolean_value).astype("Int64")

    return series


def cast_dataframe_types(df: pd.DataFrame) -> pd.DataFrame:
    """
    Casting semua kolom output berdasarkan LP_FORM_SCHEMA.
    """
    df = df.copy()

    for rule in LP_FORM_SCHEMA:
        target_column = rule["target_column"]
        python_type = rule["python_type"]

        if target_column in df.columns:
            df[target_column] = cast_series(df[target_column], python_type)

    return df


# ============================================================
# HELPER: KOLOM TEKNIS
# ============================================================

def generate_unique_id(row: pd.Series) -> str:
    """
    Membuat unique_id readable untuk LP Form.

    Format:
    source_sheet_00001
    """
    source_sheet = str(row.get("source_sheet", "")).strip()

    row_identifier = (
        row.get("source_id")
        or row.get("row")
        or row.name
    )

    try:
        row_number = int(float(row_identifier))
        row_number_text = str(row_number).zfill(5)
    except Exception:
        row_number_text = str(row_identifier).strip()

    if not source_sheet:
        source_sheet = "unknown_source"

    return f"{source_sheet}_{row_number_text}"


def generate_row_hash(row: pd.Series) -> str:
    """
    Membuat row_hash dari isi row untuk mendeteksi perubahan data.
    Timestamp tidak dimasukkan ke hash.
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


def add_technical_columns(df: pd.DataFrame) -> pd.DataFrame:
    """
    Menambahkan kolom teknis.
    """
    df = df.copy()
    now = datetime.now()

    df["unique_id"] = df.apply(generate_unique_id, axis=1)
    df["row_hash"] = df.apply(generate_row_hash, axis=1)
    df["sync_status"] = "ACTIVE"
    df["created_at"] = now
    df["updated_at"] = now

    return df


# ============================================================
# HELPER: URUTAN KOLOM FINAL
# ============================================================

def reorder_columns(df: pd.DataFrame) -> pd.DataFrame:
    """
    Mengatur urutan kolom final sesuai standar.
    """
    df = df.copy()

    final_columns = [
        col for col in FINAL_COLUMN_ORDER
        if col in df.columns
    ]

    extra_columns = [
        col for col in df.columns
        if col not in final_columns
    ]

    if extra_columns:
        logger.warning(
            "Ada kolom di luar FINAL_COLUMN_ORDER, akan ditaruh sebelum timestamp: %s",
            extra_columns,
        )

    timestamp_columns = [
        col for col in ["created_at", "updated_at"]
        if col in final_columns
    ]

    non_timestamp_final_columns = [
        col for col in final_columns
        if col not in timestamp_columns
    ]

    ordered_columns = (
        non_timestamp_final_columns
        + extra_columns
        + timestamp_columns
    )

    return df[ordered_columns]


# ============================================================
# MAIN PREPARATION: DATAFRAME LP FORM
# ============================================================

def prepare_lp_form_dataframe(source_data: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """
    Menyiapkan data LP Form dari hasil extract agar siap masuk database.
    """
    logger.info("Mulai prepare LP Form dataframe")

    df = combine_lp_form_data(source_data)

    if df.empty:
        logger.warning("DataFrame LP Form kosong setelah combine.")
        return pd.DataFrame()

    logger.info(
        "Data berhasil digabung | rows=%s | columns=%s",
        len(df),
        len(df.columns),
    )

    df = drop_ignored_columns(df)
    df = apply_schema_mapping(df)
    df = cast_dataframe_types(df)
    df = add_technical_columns(df)
    df = reorder_columns(df)

    logger.info(
        "Prepare LP Form selesai | rows=%s | columns=%s",
        len(df),
        len(df.columns),
    )

    return df


# ============================================================
# DATABASE HELPER: LOAD, COUNT, DAN SYNC
# ============================================================

def convert_nan_to_none(df: pd.DataFrame) -> pd.DataFrame:
    """
    Mengubah NaN / NaT / pd.NA menjadi None agar aman masuk ke MySQL.
    """
    return df.where(pd.notnull(df), None)


def load_dataframe_to_mysql(
    df: pd.DataFrame,
    table_name: str = TARGET_TABLE,
    dry_run: bool = True,
) -> dict[str, Any]:
    """
    Load DataFrame ke MySQL dengan mode append.

    Catatan:
    Fungsi ini hanya dipakai untuk insert data baru.
    """
    if df.empty:
        logger.warning("DataFrame kosong. Tidak ada data yang diload.")
        return {
            "status": "skipped",
            "reason": "empty_dataframe",
            "rows_loaded": 0,
        }

    df = convert_nan_to_none(df)

    logger.info(
        "Siap load ke table=%s | rows=%s | columns=%s | dry_run=%s",
        table_name,
        len(df),
        len(df.columns),
        dry_run,
    )

    if dry_run:
        logger.info("DRY RUN aktif. Data tidak dimasukkan ke database.")
        return {
            "status": "dry_run",
            "rows_loaded": 0,
            "rows_input": len(df),
            "columns": df.columns.tolist(),
        }

    engine = get_engine()

    with engine.begin() as conn:
        df.to_sql(
            name=table_name,
            con=conn,
            if_exists="append",
            index=False,
            chunksize=1000,
            method="multi",
        )

    logger.info(
        "Load insert selesai | table=%s | rows_loaded=%s",
        table_name,
        len(df),
    )

    return {
        "status": "success",
        "rows_loaded": len(df),
        "rows_input": len(df),
        "columns": df.columns.tolist(),
    }


def count_table_rows(table_name: str = TARGET_TABLE) -> int:
    """
    Menghitung jumlah row di tabel target.
    """
    engine = get_engine()

    query = text(f"SELECT COUNT(*) AS total_rows FROM `{table_name}`")

    with engine.connect() as conn:
        result = conn.execute(query)
        row = result.fetchone()

    return int(row.total_rows)


def get_existing_sync_data(table_name: str = TARGET_TABLE) -> pd.DataFrame:
    """
    Mengambil data existing dari database untuk kebutuhan sync.
    """
    engine = get_engine()

    query = text(
        f"""
        SELECT
            unique_id,
            row_hash,
            sync_status
        FROM `{table_name}`
        """
    )

    with engine.connect() as conn:
        existing_df = pd.read_sql(query, conn)

    logger.info(
        "Existing data loaded | table=%s | rows=%s",
        table_name,
        len(existing_df),
    )

    return existing_df


def compare_sync_data(
    prepared_df: pd.DataFrame,
    existing_df: pd.DataFrame,
) -> dict[str, pd.DataFrame]:
    """
    Membandingkan data terbaru dari Google Sheet dengan data existing di database.

    Hasil:
    - insert_df: data baru yang belum ada di database
    - update_df: data yang sudah ada tapi row_hash berubah
    - inactive_df: data di database yang tidak ada lagi di sheet terbaru
    """
    prepared_df = prepared_df.copy()
    existing_df = existing_df.copy()

    if prepared_df.empty:
        return {
            "insert_df": pd.DataFrame(),
            "update_df": pd.DataFrame(),
            "inactive_df": existing_df,
        }

    if existing_df.empty:
        return {
            "insert_df": prepared_df,
            "update_df": pd.DataFrame(),
            "inactive_df": pd.DataFrame(),
        }

    prepared_unique_ids = set(prepared_df["unique_id"].astype(str))
    existing_unique_ids = set(existing_df["unique_id"].astype(str))

    insert_ids = prepared_unique_ids - existing_unique_ids
    common_ids = prepared_unique_ids & existing_unique_ids
    inactive_ids = existing_unique_ids - prepared_unique_ids

    insert_df = prepared_df[
        prepared_df["unique_id"].astype(str).isin(insert_ids)
    ].copy()

    existing_hash_map = dict(
        zip(
            existing_df["unique_id"].astype(str),
            existing_df["row_hash"].astype(str),
        )
    )

    common_df = prepared_df[
        prepared_df["unique_id"].astype(str).isin(common_ids)
    ].copy()

    common_df["_existing_row_hash"] = (
        common_df["unique_id"]
        .astype(str)
        .map(existing_hash_map)
    )

    update_df = common_df[
        common_df["row_hash"].astype(str)
        != common_df["_existing_row_hash"].astype(str)
    ].copy()

    if "_existing_row_hash" in update_df.columns:
        update_df = update_df.drop(columns=["_existing_row_hash"])

    inactive_df = existing_df[
        existing_df["unique_id"].astype(str).isin(inactive_ids)
    ].copy()

    logger.info(
        "Sync comparison selesai | insert=%s | update=%s | inactive=%s",
        len(insert_df),
        len(update_df),
        len(inactive_df),
    )

    return {
        "insert_df": insert_df,
        "update_df": update_df,
        "inactive_df": inactive_df,
    }


# ============================================================
# RUNNER UTAMA LP FORM PIPELINE
# ============================================================

def run_lp_form_pipeline(dry_run: bool = True) -> dict[str, Any]:
    """
    Menjalankan pipeline LP Form dari Google Sheets ke MySQL.

    Mode sekarang:
    - dry_run=True  : extract, prepare, lalu bandingkan dengan database
    - dry_run=False : belum dieksekusi sampai fungsi insert/update/inactive selesai

    Catatan:
    Tidak ada truncate di runner ini.
    """
    logger.info(
        "LP FORM PIPELINE START | config_tab=%s | target_table=%s | dry_run=%s",
        CONFIG_TAB_NAME,
        TARGET_TABLE,
        dry_run,
    )

    source_data = extract_sources_by_config_tab(CONFIG_TAB_NAME)

    if not source_data:
        logger.warning("Tidak ada source data LP Form yang berhasil diextract.")
        return {
            "status": "skipped",
            "reason": "no_source_data",
            "rows_prepared": 0,
            "rows_insert": 0,
            "rows_update": 0,
            "rows_inactive": 0,
        }

    df_prepared = prepare_lp_form_dataframe(source_data)

    if df_prepared.empty:
        logger.warning("DataFrame hasil prepare kosong.")
        return {
            "status": "skipped",
            "reason": "empty_prepared_dataframe",
            "rows_prepared": 0,
            "rows_insert": 0,
            "rows_update": 0,
            "rows_inactive": 0,
        }

    print("\n=== LP FORM PREPARED DATA PREVIEW ===")
    print(f"Rows   : {len(df_prepared)}")
    print(f"Columns: {df_prepared.columns.tolist()}")
    print(df_prepared.head(10))

    table_count_before = count_table_rows(TARGET_TABLE)

    logger.info(
        "Table count before sync | table=%s | rows=%s",
        TARGET_TABLE,
        table_count_before,
    )

    existing_df = get_existing_sync_data(TARGET_TABLE)

    sync_result = compare_sync_data(
        prepared_df=df_prepared,
        existing_df=existing_df,
    )

    insert_df = sync_result["insert_df"]
    update_df = sync_result["update_df"]
    inactive_df = sync_result["inactive_df"]

    print("\n=== LP FORM SYNC SUMMARY ===")
    print(f"Rows prepared : {len(df_prepared)}")
    print(f"Rows existing : {len(existing_df)}")
    print(f"Rows insert   : {len(insert_df)}")
    print(f"Rows update   : {len(update_df)}")
    print(f"Rows inactive : {len(inactive_df)}")

    if not dry_run:
        raise RuntimeError(
            "Mode --run untuk sync belum diaktifkan. "
            "Kita harus membuat fungsi eksekusi insert/update/inactive dulu."
        )

    table_count_after = count_table_rows(TARGET_TABLE)

    result = {
        "status": "sync_dry_run",
        "dry_run": dry_run,
        "config_tab_name": CONFIG_TAB_NAME,
        "target_table": TARGET_TABLE,
        "rows_prepared": len(df_prepared),
        "rows_existing": len(existing_df),
        "rows_insert": len(insert_df),
        "rows_update": len(update_df),
        "rows_inactive": len(inactive_df),
        "table_count_before": table_count_before,
        "table_count_after": table_count_after,
    }

    logger.info("LP FORM PIPELINE RESULT: %s", result)

    return result


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="LP Form ETL Pipeline"
    )

    parser.add_argument(
        "--run",
        action="store_true",
        help=(
            "Jika diberikan, data benar-benar diload ke database. "
            "Untuk saat ini mode run sync belum diaktifkan."
        ),
    )

    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()

    result = run_lp_form_pipeline(
        dry_run=not args.run,
    )

    print("\n=== LP FORM PIPELINE RESULT ===")
    print(result)