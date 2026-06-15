# dags/sample_fake_orders_etl_dag.py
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
CONFIG_TAB_NAME = "sample_fake_orders"
PROJECT_NAME = "Sample_Fake_Orders_Dags"
TARGET_TABLE = "sample_fake_orders_raw_data"
DELETE_MODE = "hard" 

IGNORED_COLUMNS = {"source_project", "source_config_tab", "source_spreadsheet_id", "source_tab_name"}

SCHEMA_REGISTRY = [
    # Technical Source
    {"source_column": "source_label", "target_column": "source_sheet", "python_type": "string", "default_value": None},
    
    # Data Kolom Sheet
    {"source_column": "order_year", "target_column": "order_year", "python_type": "integer", "default_value": None},
    {"source_column": "order_month", "target_column": "order_month", "python_type": "string", "default_value": None},
    {"source_column": "order_date", "target_column": "order_date", "python_type": "date", "default_value": None},
    {"source_column": "platforms", "target_column": "platforms", "python_type": "string", "default_value": None},
    {"source_column": "payment_method", "target_column": "payment_method", "python_type": "string", "default_value": None},
    {"source_column": "account_code", "target_column": "account_code", "python_type": "string", "default_value": None},
    {"source_column": "advertiser", "target_column": "advertiser", "python_type": "string", "default_value": None},
    {"source_column": "customer_service", "target_column": "customer_service", "python_type": "string", "default_value": None},
    {"source_column": "invoice_number", "target_column": "invoice_number", "python_type": "string", "default_value": None},
    {"source_column": "tracking_number", "target_column": "tracking_number", "python_type": "string", "default_value": None},
    {"source_column": "customer_phone_number", "target_column": "customer_phone_number", "python_type": "string", "default_value": None},
    {"source_column": "customer_display_name", "target_column": "customer_display_name", "python_type": "string", "default_value": None},
    {"source_column": "billing_address", "target_column": "billing_address", "python_type": "string", "default_value": None},
    {"source_column": "province", "target_column": "province", "python_type": "string", "default_value": None},
    {"source_column": "regency", "target_column": "regency", "python_type": "string", "default_value": None},
    {"source_column": "district", "target_column": "district", "python_type": "string", "default_value": None},
    {"source_column": "discount_name", "target_column": "discount_name", "python_type": "string", "default_value": None},
    {"source_column": "sku", "target_column": "sku", "python_type": "string", "default_value": None},
    {"source_column": "quantity", "target_column": "quantity", "python_type": "integer", "default_value": None},
    {"source_column": "expedition", "target_column": "expedition", "python_type": "string", "default_value": None},
    {"source_column": "seller_price_discount", "target_column": "seller_price_discount", "python_type": "rupiah", "default_value": None},
    {"source_column": "shipping_cost", "target_column": "shipping_cost", "python_type": "rupiah", "default_value": None},
    {"source_column": "shipping_cost_discount", "target_column": "shipping_cost_discount", "python_type": "rupiah", "default_value": None},
    {"source_column": "cod_fee", "target_column": "cod_fee", "python_type": "rupiah", "default_value": None},
    {"source_column": "cod_fee_discount", "target_column": "cod_fee_discount", "python_type": "rupiah", "default_value": None},
    {"source_column": "total_shipping_fee", "target_column": "total_shipping_fee", "python_type": "rupiah", "default_value": None},
    {"source_column": "payment_amount", "target_column": "payment_amount", "python_type": "rupiah", "default_value": None},
    {"source_column": "warehouse", "target_column": "warehouse", "python_type": "string", "default_value": None},
    {"source_column": "final_status", "target_column": "final_status", "python_type": "string", "default_value": None},
    {"source_column": "product_name", "target_column": "product_name", "python_type": "string", "default_value": None},
    {"source_column": "total_cost_of_goods_sold", "target_column": "total_cost_of_goods_sold", "python_type": "rupiah", "default_value": None},
    {"source_column": "fulfillment_cost", "target_column": "fulfillment_cost", "python_type": "rupiah", "default_value": None},
    {"source_column": "packing_cost", "target_column": "packing_cost", "python_type": "rupiah", "default_value": None},
    {"source_column": "withdrawal_amount", "target_column": "withdrawal_amount", "python_type": "rupiah", "default_value": None},
    {"source_column": "affiliate_commission", "target_column": "affiliate_commission", "python_type": "rupiah", "default_value": None},
    {"source_column": "discount", "target_column": "discount", "python_type": "rupiah", "default_value": None},
    {"source_column": "platform_commission", "target_column": "platform_commission", "python_type": "rupiah", "default_value": None},
    {"source_column": "shipping_discount", "target_column": "shipping_discount", "python_type": "rupiah", "default_value": None},
    {"source_column": "transaction_type", "target_column": "transaction_type", "python_type": "string", "default_value": None},
    {"source_column": "recipient_username", "target_column": "recipient_username", "python_type": "string", "default_value": None},
]

FINAL_COLUMN_ORDER = [
    "unique_id", "source_sheet", 
    "order_year", "order_month", "order_date", "platforms", "payment_method", "account_code", 
    "advertiser", "customer_service", "invoice_number", "tracking_number", "customer_phone_number", 
    "customer_display_name", "billing_address", "province", "regency", "district", "discount_name", 
    "sku", "quantity", "expedition", "seller_price_discount", "shipping_cost", "shipping_cost_discount", 
    "cod_fee", "cod_fee_discount", "total_shipping_fee", "payment_amount", "warehouse", "final_status", 
    "product_name", "total_cost_of_goods_sold", "fulfillment_cost", "packing_cost", "withdrawal_amount", 
    "affiliate_commission", "discount", "platform_commission", "shipping_discount", "transaction_type", 
    "recipient_username",
    "row_hash", "sync", "created_at", "updated_at",
]

# ============================================================
# ALUR PIPELINE DISATUKAN DI SINI (Memanggil core.py)
# ============================================================
def run_sample_orders_etl(dry_run: bool = True):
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
    # 🚀 UBAH dag_id agar unik
    dag_id="sample_fake_orders_etl_dag",
    
    default_args={"owner": "etl-team", "retries": 1, "retry_delay": timedelta(minutes=5)},
    # Gunakan pendulum.datetime agar Airflow tahu ini jam WIB
    start_date=pendulum.datetime(2026, 6, 1, tz=waktu_lokal),
    # Jadwal: menit ke-0, jam 8 pagi sampai 17 sore, setiap hari
    schedule="0 8-17 * * *",
    catchup=False,
    
    # 🚀 UBAH tags agar sesuai
    tags=["etl", "sample_fake_orders", "google-sheet", "mysql"],
) as dag:
    
    PythonOperator(
        # 🚀 UBAH task_id dan fungsi yang dipanggil
        task_id="run_sample_orders_pipeline", 
        python_callable=lambda: run_sample_orders_etl(dry_run=False)
    )

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", action="store_true")
    is_dry_run = not parser.parse_args().run
    
    # 🚀 UBAH juga fungsi yang dipanggil di bawah sini
    print(run_sample_orders_etl(dry_run=is_dry_run))