# -*- coding: utf-8 -*-
"""
Transforma y consolida archivos CSV de ICFES (Examen Saber 11)
para uso posterior en PySpark + Data Warehouse (DDM).
Optimizado para bajo uso de memoria mediante escritura incremental.
"""

from pathlib import Path
import pandas as pd
import csv
import re
import gc

# ✅ CORRECCIÓN: Usar Path(__file__) para rutas dinámicas
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"  # ✅ /opt/airflow/dags/data
OUT_CSV = DATA_DIR / "icfes_saber11.csv"  # ✅ salida unificada para PySpark y DW


def _read_csv_robusto(path: Path) -> pd.DataFrame:
    """Lee CSV con detección automática de delimitador."""
    with open(path, "r", encoding="utf-8", errors="ignore") as fh:
        muestra = fh.read(65536)
    try:
        dialect = csv.Sniffer().sniff(muestra, delimiters=",;\t|")
        sep = dialect.delimiter
    except Exception:
        sep = ","

    df = pd.read_csv(
        path,
        dtype=str,
        sep=sep,
        engine="python",
        quotechar='"',
        escapechar="\\",
        on_bad_lines="skip",
        low_memory=True
    ).fillna("")

    df.columns = [c.strip().lower() for c in df.columns]

    if df.columns.duplicated().any():
        duplicadas = df.columns[df.columns.duplicated()].unique().tolist()
        print(f"⚠️ Columnas duplicadas: {len(duplicadas)} eliminadas")
        df = df.loc[:, ~df.columns.duplicated()]

    return df


def _extraer_anio_de_nombre(path: Path) -> int:
    """Extrae el año del nombre del archivo."""
    nombre = path.stem
    match = re.search(r'(20\d{2})', nombre)
    if match:
        return int(match.group(1))
    match = re.search(r'(\d{4})', nombre)
    if match:
        anio = int(match.group(1))
        if 2014 <= anio <= 2025:
            return anio
    return 9999


def _normalizar_departamento(depto_str):
    """Normaliza códigos de departamento a formato de 2 dígitos."""
    if pd.isna(depto_str) or str(depto_str).strip() == '':
        return None
    depto = str(depto_str).strip()
    try:
        codigo = int(float(depto))
        return f"{codigo:02d}"
    except (ValueError, TypeError):
        return None


def run(raw_csvs=None, out_csv: str = None, sample_fraction: float = None) -> dict:
    """
    Fusiona y limpia archivos ICFES, normalizando periodo y departamento.
    Compatible con PySpark (salida limpia, delimitador ";").
    
    Args:
        raw_csvs: Lista de rutas de archivos CSV a procesar
        out_csv: Ruta del archivo de salida
        sample_fraction: Fracción de datos a procesar (ej: 0.1 = 10%). None = todos los datos
    """
    out_path = Path(out_csv) if out_csv else OUT_CSV
    out_path.parent.mkdir(parents=True, exist_ok=True)

    # ✅ CORRECCIÓN: Buscar archivos de entrada correctamente
    csvs = [Path(p) for p in (raw_csvs or [])]
    if not csvs:
        # Buscar en el directorio principal
        candidatos = list(DATA_DIR.glob("Examen_Saber_11_*.csv"))
        # Buscar en subdirectorio raw/icfes
        candidatos += list((DATA_DIR / "raw" / "icfes").glob("Examen_Saber_11_*.csv"))  # ✅ CORREGIDO
        csvs = [p for p in candidatos if p.is_file()]
    
    print(f"\n🔍 Buscando archivos en: {DATA_DIR}")
    print(f"   Archivos encontrados: {len(csvs)}")
    
    if not csvs:
        raise FileNotFoundError(f"No se encontraron archivos CSV del ICFES en {DATA_DIR}")

    # Ordenar archivos válidos (2015–2023)
    csvs_con_anio = [(p, _extraer_anio_de_nombre(p)) for p in csvs]
    csvs_con_anio = [(p, a) for p, a in csvs_con_anio if 2015 <= a <= 2023]
    csvs_con_anio.sort(key=lambda x: x[1])

    print(f"\n📚 Procesando {len(csvs_con_anio)} archivos ICFES (2015–2023):")
    if sample_fraction and sample_fraction < 1.0:
        print(f"   🎲 MODO PRUEBA: Usando {sample_fraction*100:.0f}% de cada archivo")
    
    primera_iteracion = True
    total_filas = 0

    for i, (p, anio) in enumerate(csvs_con_anio, 1):
        print(f"  {i}/{len(csvs_con_anio)}. {p.name} (año {anio})")
        df = _read_csv_robusto(p)
        
        # ✅ NUEVO: Aplicar sample si se especifica
        if sample_fraction and sample_fraction < 1.0:
            filas_antes = len(df)
            df = df.sample(frac=sample_fraction, random_state=42)
            print(f"     🎲 Sample aplicado: {len(df):,} filas (de {filas_antes:,})")

        # Renombrar 'periodo' o 'año'
        periodo_col = None
        for candidato in ['periodo', 'año', 'PERIODO', 'estu_anoterminobachiller']:
            if candidato.lower() in df.columns:
                periodo_col = candidato.lower()
                break

        if periodo_col:
            df = df.rename(columns={periodo_col: "periodo"})
        else:
            df["periodo"] = str(anio)
            print(f"     ⚠️ No se encontró columna de periodo, se usa año del archivo")

        # Normalizar formato periodo "YYYY-1"
        df["periodo"] = df["periodo"].astype(str).str.extract(r"(\d{4})")[0]
        df["periodo"] = df["periodo"].fillna(str(anio))
        df["periodo"] = df["periodo"] + "-1"

        # Normalizar código de departamento
        depto_col = None
        for col in ["estu_cod_reside_depto", "cole_cod_depto_ubicacion", "estu_cod_depto_presentacion"]:
            if col in df.columns:
                depto_col = col
                break

        if depto_col:
            df["estu_depto_reside"] = df[depto_col].apply(_normalizar_departamento)
        else:
            print("     ⚠️ No se encontró columna de departamento. Se rellena con None.")
            df["estu_depto_reside"] = None

        # Filtrar filas con valores válidos
        df = df.dropna(subset=["periodo", "estu_depto_reside"])
        df = df[df["periodo"] != ""]
        df = df[df["estu_depto_reside"] != ""]

        # Escribir incrementalmente
        mode = "w" if primera_iteracion else "a"
        header = primera_iteracion
        df.to_csv(out_path, index=False, mode=mode, sep=";", header=header, encoding="utf-8")

        total_filas += len(df)
        primera_iteracion = False
        del df
        gc.collect()

        print(f"     ✓ Guardado incremental ({total_filas:,} filas acumuladas)")

    print(f"\n✅ Consolidación completada: {out_path}")
    print(f"   Total filas: {total_filas:,}")
    print(f"   Años procesados: {[a for _, a in csvs_con_anio]}")

    return {
        "icfes_merged_csv": str(out_path),
        "rows": total_filas,
        "archivos_procesados": len(csvs_con_anio),
        "años": [a for _, a in csvs_con_anio],
    }


if __name__ == "__main__":
    run()