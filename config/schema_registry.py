import pandas as pd


def get_content_schema_registry() -> pd.DataFrame:
    """
    Schema registry sementara untuk project CONTENTS.

    Catatan:
    - Ini masih registry sementara di Python.
    - Nanti bisa dipindahkan ke MySQL metadata atau Google Sheet schema_registry.
    - Format kolom dibuat reusable agar bisa dipakai oleh core/etl_core.py.
    """

    rows = [
        # Kolom asli dari sheet contents
        ("CONTENTS", "contents_raw_data", "no", "id", "integer", "INT", 0, 1, None, "Nomor row dari spreadsheet"),
        ("CONTENTS", "contents_raw_data", "ad_name", "ad_name", "string", "VARCHAR(255)", 0, 1, None, "Nama ads/content"),
        ("CONTENTS", "contents_raw_data", "product_name", "product_name", "string", "VARCHAR(255)", 0, 1, None, "Nama produk"),
        ("CONTENTS", "contents_raw_data", "campaign_type", "campaign_type", "string", "VARCHAR(100)", 0, 1, None, "Tipe campaign"),
        ("CONTENTS", "contents_raw_data", "campaign_issue", "campaign_issue", "string", "TEXT", 0, 1, None, "Issue campaign"),
        ("CONTENTS", "contents_raw_data", "customer_segment", "customer_segment", "string", "VARCHAR(255)", 0, 1, None, "Segment customer"),
        ("CONTENTS", "contents_raw_data", "main_keyword", "main_keyword", "string", "TEXT", 0, 1, None, "Keyword utama"),
        ("CONTENTS", "contents_raw_data", "creative_keyword", "creative_keyword", "string", "TEXT", 0, 1, None, "Keyword creative"),
        ("CONTENTS", "contents_raw_data", "creator_pic", "creator_pic", "string", "VARCHAR(150)", 0, 1, None, "PIC creator"),
        ("CONTENTS", "contents_raw_data", "status", "status", "string", "VARCHAR(100)", 0, 1, None, "Status content"),
        ("CONTENTS", "contents_raw_data", "is_posted", "is_posted", "boolean", "TINYINT(1)", 0, 1, None, "Status posting"),
        ("CONTENTS", "contents_raw_data", "creative_title", "creative_title", "string", "TEXT", 0, 1, None, "Judul creative"),
        ("CONTENTS", "contents_raw_data", "month", "month", "string", "VARCHAR(50)", 0, 1, None, "Bulan content"),
        ("CONTENTS", "contents_raw_data", "post_date", "post_date", "date", "DATE", 0, 1, None, "Tanggal posting"),
        ("CONTENTS", "contents_raw_data", "advertiser_pic", "advertiser_pic", "string", "VARCHAR(150)", 0, 1, None, "PIC advertiser"),
        ("CONTENTS", "contents_raw_data", "lp_code", "lp_code", "string", "VARCHAR(100)", 0, 1, None, "Landing page code"),
        ("CONTENTS", "contents_raw_data", "year", "year", "integer", "INT", 0, 1, None, "Tahun content"),

        # Mapping metadata dari extractor ke kolom database
        ("CONTENTS", "contents_raw_data", "source_label", "source_sheet", "string", "VARCHAR(150)", 1, 1, None, "Source sheet asal data"),

        # Kolom teknis database
        ("CONTENTS", "contents_raw_data", "unique_id", "unique_id", "string", "VARCHAR(100)", 1, 1, None, "Unique ID data"),
        ("CONTENTS", "contents_raw_data", "row_hash", "row_hash", "string", "VARCHAR(100)", 1, 1, None, "Hash isi row"),
        ("CONTENTS", "contents_raw_data", "sync", "sync", "string", "VARCHAR(50)", 1, 1, "ACTIVE", "Status sync"),
        ("CONTENTS", "contents_raw_data", "created_at", "created_at", "datetime", "DATETIME", 1, 1, None, "Waktu data dibuat"),
        ("CONTENTS", "contents_raw_data", "updated_at", "updated_at", "datetime", "DATETIME", 1, 1, None, "Waktu data diperbarui"),
    ]

    columns = [
        "project_name",
        "target_table",
        "source_column",
        "target_column",
        "python_type",
        "mysql_type",
        "is_required",
        "is_active",
        "default_value",
        "description",
    ]

    return pd.DataFrame(rows, columns=columns)


def get_schema_registry(project_name: str, target_table: str) -> pd.DataFrame:
    """
    Entry point schema registry.

    Untuk sekarang baru support:
    - project_name = CONTENTS
    - target_table = contents_raw_data

    Nanti fungsi ini bisa diubah agar membaca registry dari:
    - MySQL metadata table
    - Google Sheet schema_registry
    - file YAML/JSON
    """

    project_name = str(project_name).strip().upper()
    target_table = str(target_table).strip()

    if project_name == "CONTENTS" and target_table == "contents_raw_data":
        return get_content_schema_registry()

    raise ValueError(
        f"Schema registry belum tersedia untuk project={project_name}, "
        f"target_table={target_table}"
    )