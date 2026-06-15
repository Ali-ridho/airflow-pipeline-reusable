import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path

from config.settings import settings


def get_logger(name: str = "etl_pipeline") -> logging.Logger:
    """
    Membuat logger reusable untuk seluruh sistem ETL.

    Output logger:
    1. Console / terminal
    2. File log di folder logs/
    """

    logger = logging.getLogger(name)

    # Mencegah handler double kalau get_logger dipanggil berkali-kali
    if logger.handlers:
        return logger

    logger.setLevel(settings.LOG_LEVEL.upper())

    log_dir = Path(settings.BASE_DIR) / settings.LOG_DIR
    log_dir.mkdir(parents=True, exist_ok=True)

    log_file_path = log_dir / settings.LOG_FILE

    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    console_handler = logging.StreamHandler()
    console_handler.setLevel(settings.LOG_LEVEL.upper())
    console_handler.setFormatter(formatter)

    file_handler = RotatingFileHandler(
        filename=log_file_path,
        maxBytes=settings.LOG_MAX_BYTES,
        backupCount=settings.LOG_BACKUP_COUNT,
        encoding="utf-8",
    )
    file_handler.setLevel(settings.LOG_LEVEL.upper())
    file_handler.setFormatter(formatter)

    logger.addHandler(console_handler)
    logger.addHandler(file_handler)

    logger.propagate = False

    return logger