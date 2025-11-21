import os
import json
import pandas as pd
from sodapy import Socrata
from scripts.config import DATA_DIR

def run():
    """
    Extrae los datos de PIB departamental desde la API de datos abiertos del DANE.
    Si no hay conexión o la API falla, usa el archivo local 'pib_raw.json' en DATA_DIR.
    Devuelve la ruta del archivo JSON final.
    """
    print("============================================================")
    print("📥 Extrayendo PIB desde API DANE...")
    print("============================================================")

    # Archivo local de respaldo
    local_file = os.path.join(DATA_DIR, "pib_raw.json")

    # Parámetros de la API del DANE
    DOMAIN = "www.datos.gov.co"
    DATASET_ID = "kgyi-qc7j"  # PIB Departamental por año
    APP_TOKEN = None  # si tienes uno, agrégalo aquí para evitar límites

    try:
        # Conexión al portal de datos abiertos
        client = Socrata(DOMAIN, APP_TOKEN, timeout=30)

        print("🌐 Conectando con la API del DANE...")
        results = client.get(DATASET_ID, limit=100000)

        if not results:
            raise ValueError("⚠️ La API respondió sin datos.")

        df = pd.DataFrame.from_records(results)
        print(f"✅ Registros descargados: {len(df)}")

        # Normalización básica de columnas esperadas
        df = df.rename(columns={
            "ano": "anio",
            "departamento": "departamento",
            "depto_divipola": "depto_divipola",
            "valor_en_millones": "valor_pib_mm"
        })

        # Convertir tipos de datos
        if "anio" in df.columns:
            df["anio"] = df["anio"].astype(str).str.extract(r"(\d{4})")
        if "valor_pib_mm" in df.columns:
            df["valor_pib_mm"] = pd.to_numeric(df["valor_pib_mm"], errors="coerce")

        # Guardar localmente
        os.makedirs(DATA_DIR, exist_ok=True)
        df.to_json(local_file, orient="records", lines=True, force_ascii=False)
        print(f"💾 Datos PIB guardados en {local_file}")

        return local_file

    except Exception as e:
        print(f"⚠️ Error de conexión con la API, usando archivo local: {e}")

        # Intentar leer respaldo local
        if os.path.exists(local_file):
            print(f"📂 Cargando datos locales desde {local_file}")
            return local_file
        else:
            raise RuntimeError("❌ No hay conexión ni archivo local disponible.")

