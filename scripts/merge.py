from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, split, trim, when, lit
from pyspark.sql.types import DoubleType
from pathlib import Path
import extract_api  # tu extractor
import os

# ===========================================
# CONFIGURACIÓN DE RUTAS
# ===========================================
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
ICFES_PATH = DATA_DIR / "icfes_saber11.csv"  # tu dataset original

# ===========================================
# CREAR SESIÓN SPARK
# ===========================================
def get_spark_session():
    spark = (SparkSession.builder
             .appName("Merge_ICFES_PIB_Full")
             .config("spark.sql.execution.arrow.pyspark.enabled", "true")
             .getOrCreate())
    return spark


# ===========================================
# PROCESAMIENTO Y MERGE
# ===========================================
def process_merge_full():
    spark = get_spark_session()

    # --- 1. Ejecutar extractor de API ---
    print("🔹 Ejecutando extractor de API PIB...")
    api_output = extract_api.run(out_csv=str(DATA_DIR / "pib_api_raw.csv"))
    pib_path = Path(api_output["raw_csv"])
    print(f"✅ Archivo PIB disponible en: {pib_path}")

    # --- 2. Cargar dataset ICFES (CSV grande) ---
    print("🔹 Cargando dataset SABER 11 (ICFES)...")
    df_icfes = (spark.read
        .option("header", True)
        .option("inferSchema", True)
        .option("sep", ";")
        .csv(str(ICFES_PATH)))

    df_icfes = df_icfes.select([trim(col(c)).alias(c.strip().lower()) for c in df_icfes.columns])

    # Extraer año y semestre desde 'periodo'
    df_icfes = (df_icfes
        .withColumn("anio", split(col("periodo"), "-").getItem(0).cast("int"))
        .withColumn("semestre", when(col("periodo").contains("-"),
                                     split(col("periodo"), "-").getItem(1).cast("int"))
                                     .otherwise(lit(1))))

    # --- 3. Cargar dataset PIB desde CSV generado por extractor ---
    print("🔹 Cargando dataset PIB desde CSV...")
    df_pib = (spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(pib_path)))

    df_pib = df_pib.select([trim(col(c)).alias(c.strip().lower()) for c in df_pib.columns])

    # Normalizar tipos
    df_pib = df_pib.withColumn("valor_api_mm", col("valor_api_mm").cast(DoubleType()))

    # --- 4. Calcular promedios del PIB por año y departamento ---
    print("🔹 Calculando promedios del PIB por año y departamento...")
    df_pib_avg = (df_pib.groupBy("anio", "departamento")
                   .agg(avg(col("valor_api_mm")).alias("valor_promedio_miles_millones")))

    # --- 5. Merge (JOIN) entre PIB e ICFES ---
    print("🔹 Realizando merge entre ICFES y PIB...")
    df_merged = (df_icfes.join(
                    df_pib_avg,
                    (df_icfes["anio"] == df_pib_avg["anio"]) &
                    (df_icfes["estu_depto_reside"] == df_pib_avg["departamento"]),
                    "left")
                .drop(df_pib_avg["departamento"]))

    print(f"✅ Merge completado. Registros finales: {df_merged.count():,}")

    # --- 6. Seleccionar TODAS las columnas ICFES + la nueva del PIB ---
    all_columns = df_icfes.columns + ["valor_promedio_miles_millones"]
    df_final = df_merged.select(*all_columns)

    print(f"📊 Columnas finales: {len(all_columns)}")
    print("🏁 Dataset final listo para carga al DDM.")
    return df_final


# ===========================================
# EJEMPLO DE EJECUCIÓN
# ===========================================
if __name__ == "__main__":
    merged_df = process_merge_full()

    # Guardar resultado
    output_path = Path("data/merged_icfes_pib_full.csv")
    merged_df.toPandas().to_csv(output_path, index=False, sep=";", encoding="utf-8")
    print(f"✅ Archivo final exportado a: {output_path}")
