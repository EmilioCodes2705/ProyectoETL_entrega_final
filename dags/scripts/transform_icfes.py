# -*- coding: utf-8 -*-
from pathlib import Path
import pandas as pd
import csv
import re
import gc

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
OUT_CSV = DATA_DIR / "icfes_saber11.csv"


def _read_csv_robusto(path):
    with open(path, "r", encoding="utf-8", errors="ignore") as fh:
        muestra = fh.read(65536)
    try:
        dialect = csv.Sniffer().sniff(muestra, delimiters=",;\t|")
        sep = dialect.delimiter
    except:
        sep = ","
    df = pd.read_csv(path, dtype=str, sep=sep, engine="python", 
                     quotechar='"', escapechar="\\", on_bad_lines="skip").fillna("")
    df.columns = [c.strip().lower() for c in df.columns]
    if df.columns.duplicated().any():
        df = df.loc[:, ~df.columns.duplicated()]
    return df


def _extraer_anio(path):
    match = re.search(r'(20\d{2})', path.stem)
    return int(match.group(1)) if match else 9999


def _normalizar_depto(depto_str):
    if pd.isna(depto_str) or str(depto_str).strip() == '':
        return None
    try:
        return f"{int(float(str(depto_str).strip())):02d}"
    except:
        return None


def procesar(archivos, sample_pct):
    """
    Procesa archivos ICFES.
    
    Args:
        archivos: lista de nombres de archivos, ej: ['Examen_Saber_11_2020.csv']
        sample_pct: porcentaje a procesar (10, 20, 100), ej: 10 = 10%
    """
    print(f"\n{'='*60}")
    print(f"🚀 INICIANDO PROCESAMIENTO")
    print(f"{'='*60}")
    
    out_path = OUT_CSV
    out_path.parent.mkdir(parents=True, exist_ok=True)
    
    # Buscar archivos
    csvs = []
    print(f"\n🔍 Buscando archivos: {archivos}")
    for nombre in archivos:
        archivo = DATA_DIR / nombre
        if archivo.exists():
            csvs.append(archivo)
            print(f"   ✅ Encontrado: {nombre}")
        else:
            archivo = DATA_DIR / "raw" / "icfes" / nombre
            if archivo.exists():
                csvs.append(archivo)
                print(f"   ✅ Encontrado: {nombre} (en raw/icfes)")
            else:
                print(f"   ❌ No encontrado: {nombre}")
    
    if not csvs:
        raise FileNotFoundError(f"No se encontraron archivos en {DATA_DIR}")
    
    # Ordenar por año
    csvs_con_anio = [(p, _extraer_anio(p)) for p in csvs]
    csvs_con_anio = [(p, a) for p, a in csvs_con_anio if 2015 <= a <= 2023]
    csvs_con_anio.sort(key=lambda x: x[1])
    
    sample_fraction = sample_pct / 100.0
    print(f"\n📚 Archivos a procesar: {len(csvs_con_anio)}")
    print(f"🎲 Sample: {sample_pct}% ({sample_fraction})")
    
    primera_vez = True
    total = 0
    
    for i, (p, anio) in enumerate(csvs_con_anio, 1):
        print(f"\n📄 [{i}/{len(csvs_con_anio)}] {p.name} (año {anio})")
        
        df = _read_csv_robusto(p)
        print(f"   📊 Leídas: {len(df):,} filas")
        
        # Sample
        if sample_pct < 100:
            antes = len(df)
            df = df.sample(frac=sample_fraction, random_state=42)
            print(f"   🎲 Sample: {len(df):,} filas ({sample_pct}% de {antes:,})")
        
        # Periodo
        periodo_col = None
        for c in ['periodo', 'año', 'PERIODO', 'estu_anoterminobachiller']:
            if c.lower() in df.columns:
                periodo_col = c.lower()
                break
        
        if periodo_col:
            df = df.rename(columns={periodo_col: "periodo"})
        else:
            df["periodo"] = str(anio)
        
        df["periodo"] = df["periodo"].astype(str).str.extract(r"(\d{4})")[0].fillna(str(anio)) + "-1"
        
        # Departamento
        depto_col = None
        for c in ["estu_cod_reside_depto", "cole_cod_depto_ubicacion", "estu_cod_depto_presentacion"]:
            if c in df.columns:
                depto_col = c
                break
        
        if depto_col:
            df["estu_depto_reside"] = df[depto_col].apply(_normalizar_depto)
        else:
            df["estu_depto_reside"] = None
        
        # Filtrar
        df = df.dropna(subset=["periodo", "estu_depto_reside"])
        df = df[(df["periodo"] != "") & (df["estu_depto_reside"] != "")]
        print(f"   ✅ Válidas: {len(df):,} filas")
        
        # Guardar
        df.to_csv(out_path, index=False, mode="w" if primera_vez else "a", 
                  sep=";", header=primera_vez, encoding="utf-8")
        
        total += len(df)
        primera_vez = False
        del df
        gc.collect()
        
        print(f"   💾 Total acumulado: {total:,}")
    
    print(f"\n{'='*60}")
    print(f"✅ COMPLETADO")
    print(f"   📁 {out_path}")
    print(f"   📊 {total:,} filas")
    print(f"{'='*60}\n")
    
    return {
        "icfes_merged_csv": str(out_path),
        "rows": total,
        "archivos_procesados": len(csvs_con_anio),
        "años": [a for _, a in csvs_con_anio]
    }