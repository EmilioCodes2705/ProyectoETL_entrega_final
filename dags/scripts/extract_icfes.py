# -*- coding: utf-8 -*-
from pathlib import Path
from .paths import DATA_DIR, ICFES_GLOB

def run() -> dict:
    """
    Localiza todos los archivos ICFES en DATA_DIR
    y devuelve rutas listas para pandas y PySpark.
    """

    DATA_DIR.mkdir(parents=True, exist_ok=True)

    # Detectar archivos válidos
    csvs = [
        p for p in Path(DATA_DIR).glob(ICFES_GLOB.name)
        if p.is_file() and p.suffix.lower() == ".csv" and p.stat().st_size > 0
    ]

    if not csvs:
        raise FileNotFoundError(
            f"[extract_icfes] No se encontraron archivos CSV en {DATA_DIR}. "
            f"Patrón esperado: {ICFES_GLOB.name}"
        )

    csvs = sorted(csvs)

    print(f"[extract_icfes] {len(csvs)} archivo(s) detectado(s):")
    for p in csvs:
        print(f"  - {p.name}")

    first_csv = csvs[0]

    return {
        "raw_csvs": [str(p) for p in csvs],
        "input_path": str(first_csv.parent),
        "pattern": ICFES_GLOB.name,
        "first_file": str(first_csv),
    }
