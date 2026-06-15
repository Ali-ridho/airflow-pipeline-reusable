from pathlib import Path

import gspread
import pandas as pd
import requests
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

from config.settings import settings


# ============================================================
# 1. GOOGLE SHEETS CLIENT
# ============================================================

def get_gspread_client():
    auth_mode = settings.GOOGLE_AUTH_MODE

    if auth_mode != "service_account":
        raise ValueError(
            f"❌ GOOGLE_AUTH_MODE saat ini: {auth_mode}. "
            f"Untuk step ini gunakan GOOGLE_AUTH_MODE=service_account"
        )

    service_account_path = settings.get_service_account_full_path()

    if not service_account_path.exists():
        raise FileNotFoundError(
            f"❌ File service account tidak ditemukan: {service_account_path}"
        )

    return gspread.service_account(filename=str(service_account_path))


# ============================================================
# 2. HELPER CLEANING
# ============================================================

def clean_cell(value):
    """
    Membersihkan isi cell dari karakter enter, carriage return, dan spasi berlebih.
    """
    if pd.isnull(value):
        return value

    return str(value).replace("\r", "").replace("\n", " ").strip()


def normalize_status(value) -> bool:
    """
    Mengubah value status dari Google Sheet menjadi boolean.
    TRUE, YES, ACTIVE, ON, 1 = aktif.
    Selain itu dianggap tidak aktif.
    """
    status = str(value).strip().upper()
    return status in ["TRUE", "YES", "ACTIVE", "ON", "1"]


# ============================================================
# 3. READ WORKSHEET AS DATAFRAME
# ============================================================

@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=2, min=2, max=10),
    retry=retry_if_exception_type(
        (
            requests.exceptions.RequestException,
            ConnectionError,
            TimeoutError,
        )
    ),
    reraise=True,
)
def read_worksheet_as_df(sheet_id: str, tab_name: str, cell_range: str = "A1:AZ3000") -> pd.DataFrame:
    """
    Membaca Google Sheet berdasarkan spreadsheet_id dan tab_name,
    lalu mengubahnya menjadi pandas DataFrame.

    Fitur:
    - Membatasi area baca (cell_range) untuk mencegah Timeout/Error 503.
    - Retry otomatis jika koneksi Google API terputus.
    - Bisa skip baris kosong di atas header.
    - Membersihkan cell dari karakter aneh.
    - Membuang kolom dengan header kosong.
    """
    client = get_gspread_client()

    spreadsheet = client.open_by_key(sheet_id)
    worksheet = spreadsheet.worksheet(tab_name)

    # 🚀 FIX: Menggunakan get() dengan batasan range, bukan get_all_values()
    values = worksheet.get(cell_range)

    if not values:
        return pd.DataFrame()

    # Cari baris pertama yang tidak kosong sebagai header
    header_row_index = None

    for i, row in enumerate(values):
        cleaned_row = [str(cell).strip() for cell in row]

        if any(cleaned_row):
            header_row_index = i
            break

    if header_row_index is None:
        return pd.DataFrame()

    headers = [str(col).strip() for col in values[header_row_index]]
    rows = values[header_row_index + 1:]

    # Buang baris kosong total
    rows = [
        row for row in rows
        if any(str(cell).strip() for cell in row)
    ]

    # Samakan panjang row dengan jumlah header
    normalized_rows = []

    for row in rows:
        row = row[:len(headers)]

        while len(row) < len(headers):
            row.append("")

        normalized_rows.append(row)

    df = pd.DataFrame(normalized_rows, columns=headers)
    df.columns = df.columns.str.strip()

    # Buang kolom yang header-nya kosong
    df = df.loc[:, df.columns != ""]

    # Bersihkan isi cell
    df = df.map(clean_cell)

    return df


# ============================================================
# 4. READ CONFIG REGISTRY
# ============================================================

def get_active_config_tabs() -> list[str]:
    """
    Membaca tab config_registry untuk mendapatkan daftar tab config aktif.

    Contoh hasil:
    ['insert_lead', 'everpro_leads', 'CTWA_leads', 'contents']
    """
    print("🔎 Membaca config_registry...")

    df_registry = read_worksheet_as_df(
        sheet_id=settings.MASTER_SHEET_ID,
        tab_name=settings.CONFIG_REGISTRY_TAB,
    )

    if df_registry.empty:
        print("⚠️ config_registry kosong.")
        return []

    required_columns = ["config_tab_name", "status"]

    for col in required_columns:
        if col not in df_registry.columns:
            raise ValueError(
                f"❌ Kolom wajib '{col}' tidak ditemukan di tab "
                f"{settings.CONFIG_REGISTRY_TAB}. "
                f"Kolom yang ada: {df_registry.columns.tolist()}"
            )

    df_registry["is_active"] = df_registry["status"].apply(normalize_status)

    active_tabs = (
        df_registry[df_registry["is_active"]]["config_tab_name"]
        .dropna()
        .astype(str)
        .str.strip()
        .tolist()
    )

    print(f"✅ Config tab aktif ditemukan: {active_tabs}")

    return active_tabs


# ============================================================
# 5. READ EACH CONFIG TAB
# ============================================================

def read_single_config_tab(config_tab_name: str) -> pd.DataFrame:
    """
    Membaca satu tab config, misalnya:
    - insert_lead
    - everpro_leads
    - CTWA_leads
    - contents
    """
    print(f"📄 Membaca config tab: {config_tab_name}")

    df = read_worksheet_as_df(
        sheet_id=settings.MASTER_SHEET_ID,
        tab_name=config_tab_name,
    )

    if df.empty:
        print(f"⚠️ Tab {config_tab_name} kosong.")
        return pd.DataFrame()

    df["config_tab_name"] = config_tab_name

    return df


def get_all_source_configs() -> pd.DataFrame:
    """
    Membaca semua tab config aktif dari config_registry,
    lalu menggabungkan semua source config menjadi satu DataFrame.

    Return:
    - Hanya source dengan Status TRUE / ACTIVE.
    """
    active_tabs = get_active_config_tabs()

    if not active_tabs:
        print("⚠️ Tidak ada config tab aktif.")
        return pd.DataFrame()

    all_configs = []

    for tab_name in active_tabs:
        try:
            df_tab = read_single_config_tab(tab_name)

            if not df_tab.empty:
                all_configs.append(df_tab)

        except Exception as e:
            print(f"❌ Gagal membaca tab config '{tab_name}': {e}")

    if not all_configs:
        return pd.DataFrame()

    df_all = pd.concat(all_configs, ignore_index=True)

    # Normalisasi nama kolom agar aman
    rename_map = {
        "Project": "project",
        "project": "project",
        "LABEL": "label",
        "Label": "label",
        "label": "label",
        "Spreadsheet_ID": "spreadsheet_id",
        "spreadsheet_id": "spreadsheet_id",
        "Tab_Name": "tab_name",
        "tab_name": "tab_name",
        "Status": "status",
        "status": "status",
    }

    df_all.rename(columns=rename_map, inplace=True)

    required_columns = [
        "project",
        "label",
        "spreadsheet_id",
        "tab_name",
        "status",
        "config_tab_name",
    ]

    missing_columns = [
        col for col in required_columns if col not in df_all.columns
    ]

    if missing_columns:
        raise ValueError(
            f"❌ Kolom wajib tidak lengkap: {missing_columns}\n"
            f"Kolom yang ada: {df_all.columns.tolist()}"
        )

    # Buat kolom is_active untuk filter TRUE/FALSE
    df_all["is_active"] = df_all["status"].apply(normalize_status)

    df_active = df_all[df_all["is_active"]].copy()
    df_inactive = df_all[~df_all["is_active"]].copy()

    print(f"✅ Total source config terbaca: {len(df_all)}")
    print(f"✅ Total source ACTIVE: {len(df_active)}")
    print(f"🔒 Total source INACTIVE / LOCKED: {len(df_inactive)}")

    if not df_inactive.empty:
        print("\n🔒 Source yang tidak aktif:")
        print(
            df_inactive[
                [
                    "config_tab_name",
                    "project",
                    "label",
                    "spreadsheet_id",
                    "tab_name",
                    "status",
                ]
            ]
        )

    return df_active


# ============================================================
# 6. EXTRACT DATA FROM ACTIVE SOURCES
# ============================================================

def extract_active_source_data() -> dict[str, pd.DataFrame]:
    """
    Membaca semua source aktif berdasarkan hasil dari config_registry.

    Return:
        dict dengan format:
        {
            "Insert Lead Part 1": DataFrame,
            "DIN/MRKT-PROD - Everpro Leads Raw Data 1": DataFrame,
            ...
        }
    """
    print("\n=== EXTRACT ACTIVE SOURCE DATA ===")

    df_configs = get_all_source_configs()

    if df_configs.empty:
        print("⚠️ Tidak ada source aktif untuk dibaca.")
        return {}

    source_data = {}
    success_count = 0
    failed_count = 0

    for _, row in df_configs.iterrows():
        config_tab_name = row["config_tab_name"]
        project = row["project"]
        label = row["label"]
        spreadsheet_id = row["spreadsheet_id"]
        tab_name = row["tab_name"]

        print(f"\n📥 Membaca source: {label}")
        print(f"   Project       : {project}")
        print(f"   Config Tab    : {config_tab_name}")
        print(f"   Spreadsheet ID: {spreadsheet_id}")
        print(f"   Tab Name      : {tab_name}")

        try:
            df_source = read_worksheet_as_df(
                sheet_id=spreadsheet_id,
                tab_name=tab_name,
            )

            # Tambahkan metadata agar nanti saat digabung tetap tahu asal datanya
            df_source["source_label"] = label
            df_source["source_project"] = project
            df_source["source_config_tab"] = config_tab_name
            df_source["source_spreadsheet_id"] = spreadsheet_id
            df_source["source_tab_name"] = tab_name

            source_data[label] = df_source

            if df_source.empty:
                print(f"⚠️ Source kosong: {label}")
            else:
                print(f"✅ Rows loaded: {len(df_source)}")
                print(f"📌 Total columns: {len(df_source.columns)}")

            success_count += 1

        except Exception as e:
            print(f"❌ Gagal membaca source '{label}': {e}")
            failed_count += 1

    print("\n=== EXTRACT SUMMARY ===")
    print(f"✅ Source berhasil dibaca: {success_count}")
    print(f"❌ Source gagal dibaca   : {failed_count}")
    print(f"📦 Total source aktif    : {len(df_configs)}")

    return source_data


def extract_sources_by_config_tab(target_config_tab: str) -> dict[str, pd.DataFrame]:
    """
    Membaca source aktif hanya dari satu config tab tertentu.
    Contoh:
    - contents
    - CTWA_leads
    - everpro_leads

    Fungsi ini berguna untuk testing bertahap agar tidak langsung membaca semua source.
    """
    print(f"\n=== EXTRACT SOURCE BY CONFIG TAB: {target_config_tab} ===")

    df_config = read_single_config_tab(target_config_tab)

    if df_config.empty:
        print(f"⚠️ Config tab {target_config_tab} kosong.")
        return {}

    rename_map = {
        "Project": "project",
        "project": "project",
        "LABEL": "label",
        "Label": "label",
        "label": "label",
        "Spreadsheet_ID": "spreadsheet_id",
        "spreadsheet_id": "spreadsheet_id",
        "Tab_Name": "tab_name",
        "tab_name": "tab_name",
        "Status": "status",
        "status": "status",
    }

    df_config.rename(columns=rename_map, inplace=True)

    required_columns = [
        "project",
        "label",
        "spreadsheet_id",
        "tab_name",
        "status",
    ]

    missing_columns = [
        col for col in required_columns if col not in df_config.columns
    ]

    if missing_columns:
        raise ValueError(
            f"❌ Kolom wajib tidak lengkap di tab {target_config_tab}: {missing_columns}\n"
            f"Kolom yang ada: {df_config.columns.tolist()}"
        )

    df_config["is_active"] = df_config["status"].apply(normalize_status)
    df_active = df_config[df_config["is_active"]].copy()

    if df_active.empty:
        print(f"⚠️ Tidak ada source aktif di config tab {target_config_tab}.")
        return {}

    source_data = {}

    for _, row in df_active.iterrows():
        project = row["project"]
        label = row["label"]
        spreadsheet_id = row["spreadsheet_id"]
        tab_name = row["tab_name"]

        print(f"\n📥 Membaca source content: {label}")
        print(f"   Project       : {project}")
        print(f"   Spreadsheet ID: {spreadsheet_id}")
        print(f"   Tab Name      : {tab_name}")

        try:
            df_source = read_worksheet_as_df(
                sheet_id=spreadsheet_id,
                tab_name=tab_name,
            )

            df_source["source_label"] = label
            df_source["source_project"] = project
            df_source["source_config_tab"] = target_config_tab
            df_source["source_spreadsheet_id"] = spreadsheet_id
            df_source["source_tab_name"] = tab_name

            source_data[label] = df_source

            print(f"✅ Rows loaded: {len(df_source)}")
            print(f"📌 Total columns: {len(df_source.columns)}")

        except Exception as e:
            print(f"❌ Gagal membaca source '{label}': {e}")

    return source_data  


# ============================================================
# 7. TEST FUNCTIONS
# ============================================================

def test_read_all_configs():
    """
    Test hanya untuk membaca config_registry dan semua tab config aktif.
    """
    print("=== TEST GOOGLE SHEETS CONFIG REGISTRY ===")
    print(f"AUTH_MODE = {settings.GOOGLE_AUTH_MODE}")
    print(f"MASTER_SHEET_ID = {settings.MASTER_SHEET_ID}")
    print(f"CONFIG_REGISTRY_TAB = {settings.CONFIG_REGISTRY_TAB}")

    df_configs = get_all_source_configs()

    if df_configs.empty:
        print("⚠️ Tidak ada source config aktif.")
        return

    print("\n📌 Columns:")
    print(df_configs.columns.tolist())

    print("\n📌 Preview source config aktif:")
    print(
        df_configs[
            [
                "config_tab_name",
                "project",
                "label",
                "spreadsheet_id",
                "tab_name",
                "status",
            ]
        ].head(20)
    )


def test_extract_active_sources():
    """
    Test untuk membaca data asli dari semua source aktif.
    """
    source_data = extract_active_source_data()

    if not source_data:
        print("⚠️ Tidak ada data source yang berhasil dibaca.")
        return

    print("\n=== PREVIEW HASIL EXTRACT ===")

    for label, df in source_data.items():
        print(f"\n📄 Source: {label}")
        print(f"Rows   : {len(df)}")
        print(f"Columns: {df.columns.tolist()}")

        if not df.empty:
            print(df.head(3))


# ============================================================
# 8. MAIN TEST RUNNER
# ============================================================

if __name__ == "__main__":
    # Untuk test config saja, gunakan:
    # test_read_all_configs()

    # Untuk test baca semua data source aktif, gunakan:
    test_extract_active_sources()