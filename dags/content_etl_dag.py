# dags/content_etl_dag.py
from __future__ import annotations
import argparse
import os
import sys
from pathlib import Path
from datetime import datetime, timedelta
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from dotenv import load_dotenv

CURRENT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = CURRENT_DIR if (CURRENT_DIR / "extract").exists() else CURRENT_DIR.parent
if str(PROJECT_ROOT) not in sys.path: sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(dotenv_path=PROJECT_ROOT / ".env", override=True)
os.environ["DB_HOST"] = "host.docker.internal"

# Import alat-alat dari kotak perkakas (core.py)
import pipelines.core as core
from extract.gsheet_extractor import extract_sources_by_config_tab
from utils.logger import get_logger

logger = get_logger(__name__)

# ============================================================
# KONFIGURASI 
# ============================================================
CONFIG_TAB_NAME = "contents"
PROJECT_NAME = "Contents_Dags"
TARGET_TABLE = "content_raw_data"
DELETE_MODE = "hard" 

IGNORED_COLUMNS = {"source_project", "source_config_tab", "source_spreadsheet_id", "source_tab_name", "no"}

SCHEMA_REGISTRY = [
    # PERBAIKAN DI SINI: source_column diubah menjadi "source_label"
    {"source_column": "source_label", "target_column": "source_sheet", "python_type": "string", "default_value": None},
    {"source_column": "ad_name", "target_column": "ad_name", "python_type": "string", "default_value": None},
    {"source_column": "product_name", "target_column": "product_name", "python_type": "string", "default_value": None},
    {"source_column": "campaign_type", "target_column": "campaign_type", "python_type": "string", "default_value": None},
    {"source_column": "campaign_issue", "target_column": "campaign_issue", "python_type": "string", "default_value": None},
    {"source_column": "customer_segment", "target_column": "customer_segment", "python_type": "string", "default_value": None},
    {"source_column": "main_keyword", "target_column": "main_keyword", "python_type": "string", "default_value": None},
    {"source_column": "creative_keyword", "target_column": "creative_keyword", "python_type": "string", "default_value": None},
    {"source_column": "creator_pic", "target_column": "creator_pic", "python_type": "string", "default_value": None},
    {"source_column": "status", "target_column": "status", "python_type": "string", "default_value": None},
    {"source_column": "is_posted", "target_column": "is_posted", "python_type": "string", "default_value": None},
    {"source_column": "creative_title", "target_column": "creative_title", "python_type": "string", "default_value": None},
    {"source_column": "month", "target_column": "month", "python_type": "string", "default_value": None},
    {"source_column": "post_date", "target_column": "post_date", "python_type": "date", "default_value": None},
    {"source_column": "advertiser_pic", "target_column": "advertiser_pic", "python_type": "string", "default_value": None},
    {"source_column": "lp_code", "target_column": "lp_code", "python_type": "string", "default_value": None},
    {"source_column": "year", "target_column": "year", "python_type": "integer", "default_value": None},
    {"source_column": "test_column", "target_column": "test_column", "python_type": "integer", "default_value": None},
    {"source_column": "test_again", "target_column": "test_again", "python_type": "bool", "default_value": None},
    {"source_column": "test_decimal", "target_column": "test_decimal", "python_type": "decimal", "default_value": None},
    {"source_column": "test_rupiah", "target_column": "test_rupiah", "python_type": "rupiah", "default_value": None},
    {"source_column": "test_date", "target_column": "test_date", "python_type": "date", "default_value": None}





]

FINAL_COLUMN_ORDER = [
    "unique_id", "source_sheet", "ad_name", "product_name", "campaign_type", "campaign_issue", "customer_segment",
    "main_keyword", "creative_keyword", "creator_pic", "status", "is_posted", "creative_title", "month", "post_date",
    "advertiser_pic", "lp_code", "year", "row_hash", "sync", "created_at", "updated_at","test_column","test_again","test_decimal","test_rupiah","test_date"
]

# ============================================================
# ALUR PIPELINE DISATUKAN DI SINI (Memanggil core.py)
# ============================================================
def run_contents_etl(dry_run: bool = True):
    logger.info("PIPELINE START | project=%s | target=%s | dry_run=%s", PROJECT_NAME, TARGET_TABLE, dry_run)
    
    # 1. Ekstrak Data
    source_data = extract_sources_by_config_tab(CONFIG_TAB_NAME)
    active_source_labels = set(source_data.keys()) if source_data else set()
    
    if not source_data:
        existing_df = core.get_existing_sync_data(TARGET_TABLE)
        off_rows = core.mark_off_source_rows(existing_df, TARGET_TABLE, dry_run)
        return {"status": "success", "rows_off": off_rows}
        
    # 2. Transformasi Data (Satu per satu fungsi dipanggil)
    df = core.combine_source_data(source_data)
    if df.empty: return {"status": "skipped", "reason": "empty_dataframe"}
    
    df = core.drop_ignored_columns(df, IGNORED_COLUMNS)
    df = core.apply_schema_mapping(df, SCHEMA_REGISTRY)
    df = core.cast_dataframe_types(df, SCHEMA_REGISTRY)
    df = core.add_technical_columns(df)
    df_prepared = core.reorder_columns(df, FINAL_COLUMN_ORDER)
    
    # 3. Sinkronisasi Database
    existing_df = core.get_existing_sync_data(TARGET_TABLE)
    sync_compare = core.compare_sync_data(df_prepared, existing_df, active_source_labels)
    
    off_rows = core.mark_off_source_rows(sync_compare["off_df"], TARGET_TABLE, dry_run)
    inserted_rows = core.insert_new_rows(sync_compare["insert_df"], TARGET_TABLE, dry_run)
    updated_rows = core.update_changed_rows(sync_compare["update_df"], TARGET_TABLE, dry_run)
    
    hard_del = (DELETE_MODE == "hard")
    deleted_rows = core.delete_missing_rows(sync_compare["delete_df"], TARGET_TABLE, dry_run, hard_del)
    
    return {
        "status": "success", "target_table": TARGET_TABLE,
        "rows_inserted": inserted_rows, "rows_updated": updated_rows, 
        "rows_deleted": deleted_rows, "rows_off": off_rows
    }

# ============================================================
# DEFINISI DAG AIRFLOW
# ============================================================
waktu_lokal = pendulum.timezone("Asia/Jakarta")

with DAG(
    dag_id="content_etl_dag",
    default_args={"owner": "etl-team", "retries": 1, "retry_delay": timedelta(minutes=5)},
    # 🚀 Gunakan pendulum.datetime agar Airflow tahu ini jam WIB
    start_date=pendulum.datetime(2026, 6, 1, tz=waktu_lokal),
    # Jadwal: menit ke-0, jam 8 pagi sampai 17 sore, setiap hari
    schedule="0 8-17 * * *",
    catchup=False,
    tags=["etl", "contents", "google-sheet", "mysql"],
) as dag:
    PythonOperator(
        task_id="run_contents_pipeline", 
        python_callable=lambda: run_contents_etl(dry_run=False)
    )

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", action="store_true")
    is_dry_run = not parser.parse_args().run
    print(run_contents_etl(dry_run=is_dry_run))