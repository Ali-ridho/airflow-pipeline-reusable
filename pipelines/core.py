# pipelines/core.py
from __future__ import annotations
import hashlib
from datetime import datetime
import pandas as pd
from sqlalchemy import text
from utils.logger import get_logger
from load.db_connection import get_engine

logger = get_logger(__name__)

BLANK_VALUES = {"", "nan", "none", "null", "<na>"}
STOP_ON_TYPE_ERROR = True
PRIMARY_KEY_COLUMN = "unique_id"
SYNC_COLUMN = "sync"

# ============================================================
# HELPER: DATA CLEANING & NORMALIZATION
# ============================================================
def normalize_column_name(column_name: str) -> str:
    col = str(column_name).strip().lower()
    replacements = {" ": "_", "-": "_", "/": "_", "\\": "_", ".": "_", "(": "", ")": "", "[": "", "]": "", "\n": "_", "\r": ""}
    for old, new in replacements.items(): col = col.replace(old, new)
    while "__" in col: col = col.replace("__", "_")
    return col.strip("_")

def normalize_dataframe_columns(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df.columns = [normalize_column_name(col) for col in df.columns]
    return df

def combine_source_data(source_data: dict[str, pd.DataFrame]) -> pd.DataFrame:
    frames = []
    for source_label, df in source_data.items():
        if df.empty:
            logger.warning("Skip source kosong: %s", source_label)
            continue
        frames.append(normalize_dataframe_columns(df))
    if not frames: return pd.DataFrame()
    return pd.concat(frames, ignore_index=True, sort=False)

def drop_ignored_columns(df: pd.DataFrame, ignored_columns: set) -> pd.DataFrame:
    df = df.copy()
    existing_ignored_columns = [col for col in ignored_columns if col in df.columns]
    if existing_ignored_columns:
        logger.info("Drop ignored columns: %s", existing_ignored_columns)
        df = df.drop(columns=existing_ignored_columns)
    return df

def apply_schema_mapping(df: pd.DataFrame, schema_registry: list) -> pd.DataFrame:
    df = df.copy()
    output_df = pd.DataFrame(index=df.index)
    for rule in schema_registry:
        source_col, target_col, def_val = rule["source_column"], rule["target_column"], rule.get("default_value")
        if source_col in df.columns:
            output_df[target_col] = df[source_col]
        else:
            output_df[target_col] = def_val
            logger.warning("Source column tidak ditemukan, pakai default | source=%s | target=%s", source_col, target_col)
    return output_df

# ============================================================
# HELPER: CASTING TYPE & VALIDATION
# ============================================================
def get_blank_mask(series: pd.Series) -> pd.Series:
    return series.isna() | series.astype(str).str.strip().str.lower().isin(BLANK_VALUES)

def raise_type_error(column_name: str, expected_type: str, invalid_mask: pd.Series, original_series: pd.Series, context_df: pd.DataFrame | None = None) -> None:
    invalid_rows = int(invalid_mask.sum())
    first_idx = original_series[invalid_mask].index[0]
    sample_val = original_series.loc[first_idx]
    src_sheet = context_df.loc[first_idx, "source_sheet"] if context_df is not None and "source_sheet" in context_df.columns else None
    msg = f"VALIDASI GAGAL | col={column_name} | exp={expected_type} | rows={invalid_rows} | val={sample_val} | sheet={src_sheet}"
    logger.error(msg)
    raise ValueError(msg)

def cast_boolean_value(value):
    if pd.isna(value): return pd.NA
    val_str = str(value).strip().lower()
    if val_str in BLANK_VALUES: return pd.NA
    if val_str in {"true", "1", "yes", "y", "ya", "iya", "valid", "aktif", "active", "on", "enable", "benar"}: return 1
    if val_str in {"false", "0", "no", "n", "tidak", "invalid", "nonaktif", "inactive", "off", "disable", "salah"}: return 0
    return pd.NA

def normalize_decimal_value(value):
    if pd.isna(value): return pd.NA
    val_str = str(value).strip().replace(" ", "")
    if val_str.lower() in BLANK_VALUES: return pd.NA
    if "." in val_str and "," in val_str:
        val_str = val_str.replace(".", "").replace(",", ".") if val_str.rfind(",") > val_str.rfind(".") else val_str.replace(",", "")
    elif "," in val_str: val_str = val_str.replace(",", ".")
    return val_str

def normalize_rupiah_value(value):
    if pd.isna(value): return pd.NA
    val_str = str(value).strip().lower().replace("rp", "").replace("idr", "").replace("rupiah", "").replace(" ", "").replace(",-", "").replace("_", "")
    if val_str in BLANK_VALUES: return pd.NA
    if "." in val_str and "," in val_str:
        val_str = val_str.replace(".", "").replace(",", ".") if val_str.rfind(",") > val_str.rfind(".") else val_str.replace(",", "")
    elif "," in val_str: val_str = val_str.replace(",", ".")
    elif "." in val_str:
        parts = val_str.split(".")
        if len(parts[-1]) == 3 and all(p.isdigit() for p in parts): val_str = val_str.replace(".", "")
    return val_str

def normalize_date_value(value):
    if pd.isna(value): return pd.NA
    val_str = str(value).strip().lower()
    if val_str in BLANK_VALUES: return pd.NA
    month_map = {"januari": "01", "jan": "01", "februari": "02", "feb": "02", "maret": "03", "mar": "03", "april": "04", "apr": "04", "mei": "05", "juni": "06", "jun": "06", "juli": "07", "jul": "07", "agustus": "08", "agus": "08", "agu": "08", "ags": "08", "september": "09", "sep": "09", "oktober": "10", "okt": "10", "november": "11", "nov": "11", "desember": "12", "des": "12"}
    for m_name, m_num in month_map.items(): val_str = val_str.replace(m_name, m_num)
    val_str = val_str.replace(",", " ").replace(".", "-").replace("/", "-").replace(" ", "-")
    while "--" in val_str: val_str = val_str.replace("--", "-")
    return val_str.strip("-")

def cast_series(series: pd.Series, python_type: str, column_name: str, context_df: pd.DataFrame | None = None) -> pd.Series:
    p_type = str(python_type).strip().lower()
    blank_mask = get_blank_mask(series)
    
    if p_type in {"string", "str", "text"}: 
        return series.astype("string").where(~blank_mask, None)
        
    if p_type in {"integer", "int", "bigint"}:
        num = pd.to_numeric(series.mask(blank_mask, None), errors="coerce")
        inv_mask = (num.isna() & ~blank_mask) | (num.notna() & ((num % 1) != 0))
        if inv_mask.any() and STOP_ON_TYPE_ERROR: raise_type_error(column_name, "integer", inv_mask, series, context_df)
        return num.mask(inv_mask, pd.NA).astype("Int64")
        
    if p_type in {"float", "decimal", "double", "numeric"}:
        num = pd.to_numeric(series.apply(normalize_decimal_value).mask(blank_mask, None), errors="coerce")
        if (num.isna() & ~blank_mask).any() and STOP_ON_TYPE_ERROR: raise_type_error(column_name, "decimal", num.isna() & ~blank_mask, series, context_df)
        return num
        
    if p_type in {"rupiah", "currency", "idr"}:
        num = pd.to_numeric(series.apply(normalize_rupiah_value).mask(blank_mask, None), errors="coerce")
        if (num.isna() & ~blank_mask).any() and STOP_ON_TYPE_ERROR: raise_type_error(column_name, "rupiah", num.isna() & ~blank_mask, series, context_df)
        return num
        
    if p_type == "date":
        # 1. Bersihkan string terlebih dahulu
        cleaned_series = series.apply(normalize_date_value).mask(blank_mask, None)
        
        # 2. Coba parse otomatis (default pandas)
        dt_val = pd.to_datetime(cleaned_series, errors="coerce")
        
        # 3. Jika gagal, coba format eksplisit YY-MM-DD (Sesuai arahan mentor)
        missing_mask = dt_val.isna() & ~blank_mask
        if missing_mask.any():
            dt_val = dt_val.fillna(pd.to_datetime(cleaned_series[missing_mask], format="%y-%m-%d", errors="coerce"))
            
        # 4. Jika masih gagal, coba format eksplisit DD-MM-YYYY (Indo standard)
        missing_mask = dt_val.isna() & ~blank_mask
        if missing_mask.any():
            dt_val = dt_val.fillna(pd.to_datetime(cleaned_series[missing_mask], format="%d-%m-%Y", errors="coerce", dayfirst=True))
            
        # 5. Jika masih gagal, gunakan format mixed fallback
        missing_mask = dt_val.isna() & ~blank_mask
        if missing_mask.any():
            dt_val = dt_val.fillna(pd.to_datetime(cleaned_series[missing_mask], errors="coerce", format="mixed"))
            
        # Validasi akhir
        if (dt_val.isna() & ~blank_mask).any() and STOP_ON_TYPE_ERROR: 
            raise_type_error(column_name, "date", dt_val.isna() & ~blank_mask, series, context_df)
            
        return dt_val.dt.date
        
    if p_type in {"datetime", "timestamp"}:
        dt_val = pd.to_datetime(series.mask(blank_mask, None), errors="coerce")
        if (dt_val.isna() & ~blank_mask).any() and STOP_ON_TYPE_ERROR: raise_type_error(column_name, "datetime", dt_val.isna() & ~blank_mask, series, context_df)
        return dt_val
        
    if p_type in {"boolean", "bool"}:
        casted = series.apply(cast_boolean_value).astype("Int64")
        if (casted.isna() & ~blank_mask).any() and STOP_ON_TYPE_ERROR: raise_type_error(column_name, "boolean", casted.isna() & ~blank_mask, series, context_df)
        return casted
        
    return series

def cast_dataframe_types(df: pd.DataFrame, schema_registry: list) -> pd.DataFrame:
    df = df.copy()
    for rule in schema_registry:
        if rule["target_column"] in df.columns:
            df[rule["target_column"]] = cast_series(df[rule["target_column"]], rule["python_type"], rule["target_column"], df)
    return df

# ============================================================
# HELPER: TECHNICAL COLUMNS & SYNC LOGIC
# ============================================================
def generate_unique_id(row: pd.Series) -> str:
    source_sheet = str(row.get("source_sheet", "")).strip() or 'unknown_source'
    row_identifier = row.get("id") or row.get("row") or row.name
    try: row_num = str(int(float(row_identifier))).zfill(5)
    except: row_num = str(row_identifier).strip()
    return f"{source_sheet}_{row_num}"

def generate_row_hash(row: pd.Series) -> str:
    exclude = {"row_hash", "created_at", "updated_at"}
    values = [f"{col}={row.get(col, '')}" for col in sorted(row.index) if col not in exclude]
    return hashlib.md5("|".join(values).encode("utf-8")).hexdigest()

def add_technical_columns(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    now = datetime.now()
    df["unique_id"] = df.apply(generate_unique_id, axis=1)
    df["row_hash"] = df.apply(generate_row_hash, axis=1)
    df["sync"] = "ACTIVE"
    df["created_at"] = now
    df["updated_at"] = now
    return df

def reorder_columns(df: pd.DataFrame, final_column_order: list) -> pd.DataFrame:
    df = df.copy()
    final_cols = [col for col in final_column_order if col in df.columns]
    extra_cols = [col for col in df.columns if col not in final_cols]
    timestamps = [col for col in ["created_at", "updated_at"] if col in final_cols]
    non_timestamps = [col for col in final_cols if col not in timestamps]
    return df[non_timestamps + extra_cols + timestamps]

def convert_nan_to_none(df: pd.DataFrame) -> pd.DataFrame:
    return df.astype(object).where(pd.notnull(df), None)

def get_existing_sync_data(table_name: str) -> pd.DataFrame:
    engine = get_engine()
    with engine.connect() as conn:
        existing_df = pd.read_sql(text(f"SELECT unique_id, row_hash, sync, source_sheet FROM `{table_name}`"), conn)
    return existing_df

def compare_sync_data(prepared_df: pd.DataFrame, existing_df: pd.DataFrame, active_source_labels: set[str]) -> dict[str, pd.DataFrame]:
    prepared_df, existing_df = prepared_df.copy(), existing_df.copy()
    if existing_df.empty: return {"insert_df": prepared_df, "update_df": pd.DataFrame(), "delete_df": pd.DataFrame(), "off_df": pd.DataFrame()}
    
    active_labels = {str(x).strip() for x in active_source_labels}
    existing_df["source_sheet"] = existing_df["source_sheet"].astype(str).str.strip()
    
    off_df = existing_df[~existing_df["source_sheet"].isin(active_labels)].copy()
    existing_active = existing_df[existing_df["source_sheet"].isin(active_labels)].copy()
    
    if prepared_df.empty: return {"insert_df": pd.DataFrame(), "update_df": pd.DataFrame(), "delete_df": pd.DataFrame(), "off_df": off_df}
    
    p_ids = set(prepared_df["unique_id"].astype(str))
    e_ids = set(existing_active["unique_id"].astype(str))
    
    insert_df = prepared_df[prepared_df["unique_id"].astype(str).isin(p_ids - e_ids)].copy()
    delete_df = existing_active[existing_active["unique_id"].astype(str).isin(e_ids - p_ids)].copy()
    
    common_df = prepared_df[prepared_df["unique_id"].astype(str).isin(p_ids & e_ids)].copy()
    hash_map = dict(zip(existing_active["unique_id"].astype(str), existing_active["row_hash"].astype(str)))
    sync_map = dict(zip(existing_active["unique_id"].astype(str), existing_active["sync"].astype(str)))
    common_df["_old_hash"] = common_df["unique_id"].astype(str).map(hash_map)
    common_df["_old_sync"] = common_df["unique_id"].astype(str).map(sync_map)
    
    update_df = common_df[(common_df["row_hash"].astype(str) != common_df["_old_hash"].astype(str)) | (common_df["_old_sync"].astype(str).str.upper() != "ACTIVE")].copy()
    return {"insert_df": insert_df, "update_df": update_df.drop(columns=["_old_hash", "_old_sync"], errors="ignore"), "delete_df": delete_df, "off_df": off_df}

def insert_new_rows(insert_df: pd.DataFrame, table_name: str, dry_run: bool) -> int:
    if insert_df.empty: return 0
    insert_df = convert_nan_to_none(insert_df.drop_duplicates(subset=[PRIMARY_KEY_COLUMN], keep="last"))
    if not dry_run:
        with get_engine().begin() as conn:
            insert_df.to_sql(name=table_name, con=conn, if_exists="append", index=False, chunksize=1000, method="multi")
    return len(insert_df)

def update_changed_rows(update_df: pd.DataFrame, table_name: str, dry_run: bool) -> int:
    if update_df.empty: return 0
    update_df = convert_nan_to_none(update_df.drop_duplicates(subset=[PRIMARY_KEY_COLUMN], keep="last"))
    if SYNC_COLUMN in update_df.columns: update_df[SYNC_COLUMN] = "ACTIVE"
    update_df["updated_at"] = datetime.now()
    cols = [f"`{c}` = :{c}" for c in update_df.columns if c not in {PRIMARY_KEY_COLUMN, "created_at"}]
    if not dry_run:
        with get_engine().begin() as conn:
            conn.execute(text(f"UPDATE `{table_name}` SET {', '.join(cols)} WHERE `{PRIMARY_KEY_COLUMN}` = :{PRIMARY_KEY_COLUMN}"), update_df.to_dict(orient="records"))
    return len(update_df)

def delete_missing_rows(delete_df: pd.DataFrame, table_name: str, dry_run: bool, hard_delete: bool) -> int:
    if delete_df.empty: return 0
    delete_df = delete_df.drop_duplicates(subset=[PRIMARY_KEY_COLUMN], keep="last")
    if not dry_run:
        with get_engine().begin() as conn:
            if hard_delete:
                conn.execute(text(f"DELETE FROM `{table_name}` WHERE `{PRIMARY_KEY_COLUMN}` = :{PRIMARY_KEY_COLUMN}"), [{PRIMARY_KEY_COLUMN: uid} for uid in delete_df[PRIMARY_KEY_COLUMN].tolist()])
            else:
                conn.execute(text(f"UPDATE `{table_name}` SET `{SYNC_COLUMN}` = 'INACTIVE', `updated_at` = :upd WHERE `{PRIMARY_KEY_COLUMN}` = :{PRIMARY_KEY_COLUMN}"), [{PRIMARY_KEY_COLUMN: uid, "upd": datetime.now()} for uid in delete_df[PRIMARY_KEY_COLUMN].tolist()])
    return len(delete_df)

def mark_off_source_rows(off_df: pd.DataFrame, table_name: str, dry_run: bool) -> int:
    if off_df.empty: return 0
    off_df = off_df.drop_duplicates(subset=[PRIMARY_KEY_COLUMN], keep="last")
    if not dry_run:
        with get_engine().begin() as conn:
            conn.execute(text(f"UPDATE `{table_name}` SET `{SYNC_COLUMN}` = 'OFF', `updated_at` = :upd WHERE `{PRIMARY_KEY_COLUMN}` = :{PRIMARY_KEY_COLUMN}"), [{PRIMARY_KEY_COLUMN: uid, "upd": datetime.now()} for uid in off_df[PRIMARY_KEY_COLUMN].tolist()])
    return len(off_df)