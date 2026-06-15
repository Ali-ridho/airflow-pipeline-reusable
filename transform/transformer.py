import hashlib
from datetime import datetime

import pandas as pd

from extract.gsheet_extractor import extract_active_source_data


def normalize_column_name(column_name: str) -> str:
    """
    Standarisasi nama kolom agar aman untuk database.
    Contoh:
    'Phone Number' -> 'phone_number'
    'Link_Whatsapp' -> 'link_whatsapp'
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
    Normalisasi semua nama kolom dalam DataFrame.
    """
    df = df.copy()
    df.columns = [normalize_column_name(col) for col in df.columns]
    return df


def generate_unique_id(row: pd.Series) -> str:
    """
    Membuat unique_id stabil per row.
    Kombinasi:
    source_project + source_label + source_tab_name + row/id/no
    """
    row_identifier = (
        row.get("row")
        or row.get("id")
        or row.get("no")
        or row.name
    )

    raw_key = "|".join(
        [
            str(row.get("source_project", "")),
            str(row.get("source_label", "")),
            str(row.get("source_tab_name", "")),
            str(row_identifier),
        ]
    )

    return hashlib.md5(raw_key.encode("utf-8")).hexdigest()


def generate_row_hash(row: pd.Series) -> str:
    """
    Membuat hash dari isi row untuk mendeteksi perubahan data.
    Kolom teknis seperti extracted_at tidak dimasukkan.
    """
    exclude_columns = {
        "row_hash",
        "extracted_at",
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


def combine_source_data(source_data: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """
    Menggabungkan semua DataFrame dari hasil extract menjadi satu DataFrame besar.
    Karena kolom antar source bisa berbeda, pandas akan otomatis membuat union columns.
    """
    all_frames = []

    for label, df in source_data.items():
        if df.empty:
            print(f"⚠️ Skip source kosong: {label}")
            continue

        df_clean = normalize_dataframe_columns(df)
        all_frames.append(df_clean)

    if not all_frames:
        return pd.DataFrame()

    combined_df = pd.concat(all_frames, ignore_index=True, sort=False)

    return combined_df


def transform_final_data() -> pd.DataFrame:
    """
    Main transform function:
    1. Extract semua source aktif
    2. Gabungkan menjadi satu DataFrame
    3. Normalisasi kolom
    4. Tambahkan unique_id
    5. Tambahkan row_hash
    6. Tambahkan timestamp teknis
    """
    print("\n=== TRANSFORM FINAL DATA ===")

    source_data = extract_active_source_data()

    if not source_data:
        print("⚠️ Tidak ada source data untuk ditransform.")
        return pd.DataFrame()

    df_final = combine_source_data(source_data)

    if df_final.empty:
        print("⚠️ DataFrame hasil gabungan kosong.")
        return pd.DataFrame()

    now = datetime.now()

    df_final["unique_id"] = df_final.apply(generate_unique_id, axis=1)
    df_final["row_hash"] = df_final.apply(generate_row_hash, axis=1)
    df_final["sync_status"] = "ACTIVE"
    df_final["extracted_at"] = now
    df_final["created_at"] = now
    df_final["updated_at"] = now

    print(f"✅ Total rows final: {len(df_final)}")
    print(f"✅ Total columns final: {len(df_final.columns)}")

    print("\n📌 Columns final:")
    print(df_final.columns.tolist())

    return df_final


def test_transform_final_data():
    df_final = transform_final_data()

    if df_final.empty:
        print("⚠️ Transform menghasilkan data kosong.")
        return

    print("\n=== PREVIEW TRANSFORM FINAL DATA ===")
    print(df_final.head(10))

    print("\n=== SUMMARY BY SOURCE PROJECT ===")
    if "source_project" in df_final.columns:
        print(df_final["source_project"].value_counts())


if __name__ == "__main__":
    test_transform_final_data()