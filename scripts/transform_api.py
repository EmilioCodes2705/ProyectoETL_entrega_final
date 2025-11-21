# -*- coding: utf-8 -*-
"""
Normaliza el CSV crudo de la API (PIB) y genera un CSV limpio agregado
por año y departamento, promediando todos los valores de PIB disponibles
para cada (anio, depto).
"""

from pathlib import Path
import pandas as pd

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
DEFAULT_OUT = DATA_DIR / "pib_by_depto_year.csv"

RENAME_MAP = {
    "a_o": "anio",
    "actividad": "actividad",
    "sector": "sector",
    "tipo_de_precios": "tipo_de_precios",
    "c_digo_departamento_divipola": "depto_divipola",
    "departamento": "departamento",
    "valor_miles_de_millones_de": "valor_api_mm",
}


def _safe_numeric(s):
    """Convierte texto a número tolerando comas, puntos, etc."""
    if s is None:
        return pd.NA
    return pd.to_numeric(
        pd.Series(s, dtype="string")
        .str.replace(r"[^\d\-,\.]", "", regex=True)
        .str.replace(",", ".", regex=False),
        errors="coerce"
    )


def _normalizar_departamento(depto_str):
    """Normaliza códigos de departamento a formato 2 dígitos."""
    if pd.isna(depto_str) or str(depto_str).strip() == "":
        return None
    try:
        codigo = int(float(depto_str))
        return f"{codigo:02d}"
    except (ValueError, TypeError):
        return None


def run(raw_csv: str, out_csv: str = None) -> dict:
    if not raw_csv:
        raise RuntimeError("transform_api.run(): falta parámetro raw_csv.")
    in_path = Path(raw_csv)
    if not in_path.exists():
        raise FileNotFoundError(f"No existe el CSV crudo de API: {in_path}")

    out_path = Path(out_csv) if out_csv else DEFAULT_OUT
    out_path.parent.mkdir(parents=True, exist_ok=True)

    # 1️⃣ Carga
    df = pd.read_csv(in_path, dtype=str).fillna("")
    print(f"[transform_api] input={in_path} filas={len(df):,}")

    # 2️⃣ Renombrar columnas
    for src, dst in RENAME_MAP.items():
        if src in df.columns and dst not in df.columns:
            df = df.rename(columns={src: dst})

    # 3️⃣ Tipificación
    df["anio"] = _safe_numeric(df["anio"]).astype("Int64")
    df["depto_divipola"] = _safe_numeric(df["depto_divipola"]).astype("Int64")
    df["valor_api_mm"] = _safe_numeric(df["valor_api_mm"]).astype("Float64")

    # 4️⃣ Normalizar depto
    df["depto_divipola"] = df["depto_divipola"].apply(
        lambda x: _normalizar_departamento(x) if pd.notna(x) else None
    )

    # 5️⃣ Filtrado opcional: mantener solo precios corrientes (si existe columna)
    if "tipo_de_precios" in df.columns:
        before = len(df)
        df = df[df["tipo_de_precios"].str.contains("corriente", case=False, na=False)]
        print(f"[transform_api] Filtrado precios corrientes: {before-len(df):,} filas descartadas")

    # 6️⃣ Limpieza mínima
    df = df.dropna(subset=["anio", "depto_divipola", "valor_api_mm"])

    if "departamento" not in df.columns:
        df["departamento"] = ""

    # 7️⃣ Calcular PROMEDIO del PIB por (anio, depto)
    print("[transform_api] Calculando promedio PIB por año y depto...")
    df_pib = (
        df.groupby(["anio", "depto_divipola"], dropna=False)
        .agg(
            valor_promedio_miles_millones=("valor_api_mm", "mean"),
            departamento=("departamento", lambda s: next((x for x in s if str(x).strip() != ""), "")),
        )
        .reset_index()
    )

    # 8️⃣ Guardar CSV final
    out_df = df_pib[["anio", "depto_divipola", "departamento", "valor_promedio_miles_millones"]]
    out_df.to_csv(out_path, index=False, encoding="utf-8")
    print(f"[transform_api] OK -> {out_path} ({len(out_df):,} filas)")

    return {"pib_csv": str(out_path)}


if __name__ == "__main__":
    run("data/pib_api_raw.csv")
