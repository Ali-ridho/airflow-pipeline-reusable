import os
from pathlib import Path
from dotenv import load_dotenv


BASE_DIR = Path(__file__).resolve().parent.parent
ENV_PATH = BASE_DIR / ".env"

load_dotenv(dotenv_path=ENV_PATH)


class Settings:
    # Base path
    BASE_DIR = BASE_DIR

    # Google Sheets API
    GOOGLE_AUTH_MODE = os.getenv("GOOGLE_AUTH_MODE", "service_account").lower()

    GOOGLE_SERVICE_ACCOUNT_PATH = os.getenv(
        "GOOGLE_SERVICE_ACCOUNT_PATH",
        "credentials/service_account.json"
    )

    MASTER_SHEET_ID = os.getenv("MASTER_SHEET_ID")
    CONFIG_REGISTRY_TAB = os.getenv("CONFIG_REGISTRY_TAB", "config_registry")
    SCHEMA_REGISTRY_TAB = os.getenv("SCHEMA_REGISTRY_TAB", "schema_registry")

    # Database
    DB_HOST = os.getenv("DB_HOST", "localhost")
    DB_PORT = os.getenv("DB_PORT", "3306")
    DB_NAME = os.getenv("DB_NAME")
    DB_USER = os.getenv("DB_USER", "root")
    DB_PASSWORD = os.getenv("DB_PASSWORD", "")
    DB_CHARSET = os.getenv("DB_CHARSET", "utf8mb4")
    
    # Metadata Registry
    METADATA_DB_NAME = os.getenv("METADATA_DB_NAME", DB_NAME)
    SCHEMA_REGISTRY_TABLE = os.getenv("SCHEMA_REGISTRY_TABLE","etl_schema_registry")
    FEEDBACK_LOG_TABLE = os.getenv("FEEDBACK_LOG_TABLE", "etl_feedback_log")
    

    # ETL Settings
    MASTER_TABLE = os.getenv("MASTER_TABLE", "leads_master_v2")
    RAW_TABLE_SUFFIX = os.getenv("RAW_TABLE_SUFFIX", "leads_raw_data")
    BATCH_SIZE = int(os.getenv("BATCH_SIZE", "1000"))
    TYPE_INFERENCE_SAMPLE_SIZE = int(os.getenv("TYPE_INFERENCE_SAMPLE_SIZE", "100"))
    TYPE_INFERENCE_THRESHOLD = float(os.getenv("TYPE_INFERENCE_THRESHOLD", "0.8"))

    # Retry Settings
    MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
    RETRY_DELAY = int(os.getenv("RETRY_DELAY", "2"))
    RETRY_BACKOFF_MULTIPLIER = int(os.getenv("RETRY_BACKOFF_MULTIPLIER", "2"))

    # Logging
    LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
    LOG_DIR = os.getenv("LOG_DIR", "logs")
    LOG_FILE = os.getenv("LOG_FILE", "etl_pipeline.log")
    LOG_MAX_BYTES = int(os.getenv("LOG_MAX_BYTES", "10485760"))
    LOG_BACKUP_COUNT = int(os.getenv("LOG_BACKUP_COUNT", "5"))

    # Pipeline Mode
    DRY_RUN = os.getenv("DRY_RUN", "false").lower() == "true"
    ENVIRONMENT = os.getenv("ENVIRONMENT", "development")

    @classmethod
    def validate(cls):
        required_vars = {
            "DB_NAME": cls.DB_NAME,
            "DB_USER": cls.DB_USER,
            "MASTER_SHEET_ID": cls.MASTER_SHEET_ID,
            "CONFIG_REGISTRY_TAB": cls.CONFIG_REGISTRY_TAB,
        }

        missing = [key for key, value in required_vars.items() if not value]

        if missing:
            raise ValueError(
                f"❌ Environment variable belum terbaca: {missing}\n"
                f"Pastikan file .env ada di: {ENV_PATH}"
            )

    @classmethod
    def get_database_url(cls):
        cls.validate()

        return (
            f"mysql+pymysql://{cls.DB_USER}:{cls.DB_PASSWORD}"
            f"@{cls.DB_HOST}:{cls.DB_PORT}/{cls.DB_NAME}"
            f"?charset={cls.DB_CHARSET}"
        )

    @classmethod
    def get_service_account_full_path(cls):
        return cls.BASE_DIR / cls.GOOGLE_SERVICE_ACCOUNT_PATH


settings = Settings()