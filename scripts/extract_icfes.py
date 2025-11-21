# -*- coding: utf-8 -*-
from pathlib import Path
from .paths import DATA_DIR, ICFES_GLOB

def run() -> dict:
    """
    Localiza los archivos CSV del dataset ICFES (SABER 11)
    y devuelve rutas listas para su uso tanto en pipelines
    tradicionales (pandas) como en PySpark.
    """

    # Asegurar directorio de datos
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    # Buscar archivos CSV que cumplan con el patrón
    csvs = sorted(Path(DATA_DIR).glob(ICFES_GLOB.name))
    if not csvs:
        raise FileNotFoundError(
            f"[extract_icfes] No se encontraron archivos ICFES en {DATA_DIR}. "
            f"Se esperaba un patrón como: {ICFES_GLOB.name}"
        )

    # Mostrar resumen informativo
    print(f"[extract_icfes] {len(csvs)} archivo(s) detectado(s):")
    for p in csvs:
        print(f"  - {p.name}")

    # Primer archivo como referencia y ruta base para PySpark
    first_csv = csvs[0]
    input_dir = first_csv.parent

    # Devolver estructura completa para compatibilidad total
    return {
        # Lista completa de CSVs (para procesos iterativos)
        "raw_csvs": [str(p) for p in csvs],

        # Ruta que puede leer directamente PySpark con un patrón *.csv
        "input_path": str(input_dir),

        # Patrón que puede usar PySpark (por ejemplo: "*.csv")
        "pattern": ICFES_GLOB.name,

        # Primer archivo (útil para debug o lectura directa)
        "first_file": str(first_csv),
    }
