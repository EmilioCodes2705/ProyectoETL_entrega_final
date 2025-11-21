# -*- coding: utf-8 -*-
"""
config.py – Configuración global del proyecto ETL ICFES + PIB
Usa exclusivamente variables de entorno (.env o definidas en Docker).
Compatible con ejecución local y Airflow.
"""

import os
from pathlib import Path
from dotenv import load_dotenv

# ==========================================================
# Cargar archivo .env si existe
# ==========================================================
BASE_DIR = Path(__file__).resolve().parent.parent
ENV_PATH = BASE_DIR / ".env"

if ENV_PATH.exists():
    load_dotenv(ENV_PATH)

# ==========================================================
# Directorios base y archivos de datos
# ==========================================================
DATA_DIR = Path(os.getenv("DATA_DIR", BASE_DIR / "data"))
LOG_DIR = Path(os.getenv("LOG_DIR", BASE_DIR / "logs"))
LOG_DIR.mkdir(parents=True, exist_ok=True)
DATA_DIR.mkdir(parents=True, exist_ok=True)

# Archivos (pueden ser redefinidos vía entorno si es necesario)
ICFES_MERGED_FILE = Path(os.getenv("ICFES_MERGED_FILE", DATA_DIR / "icfes_merged.csv"))
PIB_FILE = Path(os.getenv("PIB_FILE", DATA_DIR / "pib_by_depto_year.csv"))
DDM_FILE = Path(os.getenv("DDM_FILE", DATA_DIR / "ddm_icfes_pib.csv"))
OUTPUT_FILE = DDM_FILE  # compatibilidad con el load_dw.py existente

# ==========================================================
# Configuración de MySQL (uso local)
# ==========================================================
DB_CONFIG = {
    "host": os.getenv("MYSQL_HOST"),
    "port": int(os.getenv("MYSQL_PORT", "3306")),
    "user": os.getenv("MYSQL_USER"),
    "password": os.getenv("MYSQL_PASSWORD"),
    "database": os.getenv("MYSQL_DB"),
}

# URI completa para SQLAlchemy u otros conectores
MYSQL_URI = f"mysql+mysqlconnector://{DB_CONFIG['user']}:{DB_CONFIG['password']}@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}"

# ==========================================================
# Configuración de Spark
# ==========================================================
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
SPARK_APP_NAME = os.getenv("SPARK_APP_NAME", "ETL_ICFES_PIB")

# ==========================================================
# Variables adicionales para integración
# ==========================================================
AIRFLOW_ENV = os.getenv("AIRFLOW_ENV", "local")  # local | docker | prod
DEBUG_MODE = os.getenv("DEBUG_MODE", "false").lower() == "true"

# ==========================================================
# Resumen para verificación
# ==========================================================
if __name__ == "__main__":
    print("=== CONFIGURACIÓN DEL PIPELINE ETL ===")
    print(f"BASE_DIR: {BASE_DIR}")
    print(f"DATA_DIR: {DATA_DIR}")
    print(f"MySQL host: {DB_CONFIG['host']}")
    print(f"MySQL database: {DB_CONFIG['database']}")
    print(f"SPARK_MASTER: {SPARK_MASTER}")
    print(f"PIB_FILE: {PIB_FILE}")
    print(f"ICFES_MERGED_FILE: {ICFES_MERGED_FILE}")
    print(f"DDM_FILE: {DDM_FILE}")
