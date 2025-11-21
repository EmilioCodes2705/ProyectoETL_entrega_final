import os
import time
import csv
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    upper, trim, col, regexp_replace, substring, when
)

def run(
    icfes_csv=None,
    pib_csv=None,
    out_csv="/opt/airflow/dags/data/icfes_saber11_enriquecido.csv"
):
    print("============================================================")
    print("🔀 FUSIÓN DE ICFES + PIB (LEFT JOIN con normalización simplificada)")
    print("============================================================")

    base_path = "/opt/airflow/dags/data"
    
    # ✅ Prioridad de archivos PIB
    if not icfes_csv or not os.path.exists(str(icfes_csv)):
        icfes_csv = os.path.join(base_path, "icfes_saber11.csv")
    
    # ✅ CORRECCIÓN: Buscar archivo PIB en orden de prioridad
    pib_options = [
        pib_csv,  # El que se pasa como parámetro
        os.path.join(base_path, "pib_clean.csv"),  # Generado por transform_api
        os.path.join(base_path, "pib_by_depto_year.csv"),  # Archivo base
    ]
    
    pib_file_found = None
    for pib_option in pib_options:
        if pib_option and os.path.exists(str(pib_option)):
            # Verificar que no esté vacío
            if os.path.getsize(str(pib_option)) > 100:  # Al menos 100 bytes
                pib_file_found = pib_option
                break
    
    if not pib_file_found:
        raise FileNotFoundError(
            "❌ No se encontró ningún archivo PIB válido.\n"
            "Intentó buscar en:\n" + 
            "\n".join([f"  - {opt}" for opt in pib_options if opt])
        )
    
    pib_csv = pib_file_found

    print(f"📂 Archivo ICFES: {icfes_csv}")
    print(f"📂 Archivo PIB: {pib_csv}")

    # Verificar que ICFES existe
    if not os.path.exists(icfes_csv):
        raise FileNotFoundError(f"❌ No se encontró: {icfes_csv}")

    # --- Crear sesión Spark ---
    spark = (
        SparkSession.builder
        .appName("Merge ICFES + PIB Normalizado")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )

    # --- Lectura ICFES ---
    df_icfes = spark.read.option("header", True).option("sep", ";").csv(icfes_csv)
    print(f"📘 ICFES: {df_icfes.count():,} registros, {len(df_icfes.columns)} columnas")

    # --- Lectura PIB ---
    with open(pib_csv, "r", encoding="utf-8") as f:
        sniffer = csv.Sniffer()
        dialect = sniffer.sniff(f.read(2048))
        sep = dialect.delimiter
    
    df_pib = spark.read.option("header", True).option("sep", sep).csv(pib_csv)
    pib_count = df_pib.count()
    print(f"📗 PIB: {pib_count:,} registros, {len(df_pib.columns)} columnas")
    
    # ✅ VALIDACIÓN: Asegurar que PIB no esté vacío
    if pib_count == 0:
        raise ValueError(
            f"❌ El archivo PIB está vacío: {pib_csv}\n"
            "Verifica que el archivo tenga datos válidos."
        )

    # --- Renombrar columnas PIB ---
    if "anio_pib" in df_pib.columns:
        df_pib = df_pib.withColumnRenamed("anio_pib", "anio")
    if "valor_promedio_miles_millones" in df_pib.columns:
        df_pib = df_pib.withColumnRenamed("valor_promedio_miles_millones", "valor_pib_mm")

    # --- Limpieza inicial ---
    df_pib = (
        df_pib.withColumn("anio", trim(col("anio")))
              .withColumn("departamento", upper(trim(col("departamento"))))
    )
    df_icfes = df_icfes.withColumn(
        "anio",
        when(col("periodo").isNotNull(),
             substring(regexp_replace(col("periodo"), r"[^0-9]", ""), 1, 4)
        ).otherwise(None)
    )
    if "estu_depto_presentacion" in df_icfes.columns:
        df_icfes = df_icfes.withColumn("departamento", upper(trim(col("estu_depto_presentacion"))))
    elif "cole_depto_ubicacion" in df_icfes.columns:
        df_icfes = df_icfes.withColumn("departamento", upper(trim(col("cole_depto_ubicacion"))))
    else:
        df_icfes = df_icfes.withColumn("departamento", None)

    # --- Eliminar tildes y caracteres extra ---
    def remove_accents(df, colname="departamento"):
        df = (
            df.withColumn(colname, regexp_replace(col(colname), "[ÁÀÂÃ]", "A"))
              .withColumn(colname, regexp_replace(col(colname), "[ÉÈÊË]", "E"))
              .withColumn(colname, regexp_replace(col(colname), "[ÍÌÎÏ]", "I"))
              .withColumn(colname, regexp_replace(col(colname), "[ÓÒÔÕÖ]", "O"))
              .withColumn(colname, regexp_replace(col(colname), "[ÚÙÛÜ]", "U"))
              .withColumn(colname, regexp_replace(col(colname), "[^A-Z ]", ""))
              .withColumn(colname, regexp_replace(col(colname), "\\s+", " "))
              .withColumn(colname, trim(col(colname)))
        )
        return df

    df_icfes = remove_accents(df_icfes, "departamento")
    df_pib = remove_accents(df_pib, "departamento")

    # --- Normalización simplificada de nombres ---
    def normalize_departamentos_simplificado(df, colname="departamento"):
        df = (
            df.withColumn(
                colname,
                when(col(colname).like("%BOGOTA%"), "BOGOTA")
                .when(col(colname).like("%SANTAFE DE BOGOTA%"), "BOGOTA")
                .when(col(colname).like("%VALLE%"), "VALLE")
                .when(col(colname).like("%VALLE DEL CAUCA%"), "VALLE")
                .when(col(colname).like("%VALLE DE EL CAUCA%"), "VALLE")
                .when(col(colname).like("%NORTE%SANTANDER%"), "NORTE SANTANDER")
                .when(col(colname).like("%NORTE DE SANTANDER%"), "NORTE SANTANDER")
                .when(col(colname).like("%ARCHIPIELAGO%SAN ANDRES%"), "SAN ANDRES")
                .when(col(colname).like("%SAN ANDRES%"), "SAN ANDRES")
                .otherwise(col(colname))
            )
        )
        return df

    df_icfes = normalize_departamentos_simplificado(df_icfes, "departamento")
    df_pib = normalize_departamentos_simplificado(df_pib, "departamento")

    # --- Validación previa de coincidencias ---
    icfes_deptos = df_icfes.select("departamento").distinct().count()
    pib_deptos = df_pib.select("departamento").distinct().count()
    intersect = df_icfes.select("departamento").distinct().intersect(df_pib.select("departamento").distinct()).count()

    print("------------------------------------------------------------")
    print(f"🏫 Departamentos únicos ICFES: {icfes_deptos}")
    print(f"💰 Departamentos únicos PIB: {pib_deptos}")
    print(f"🔍 Coincidencias exactas: {intersect}")
    
    # ✅ CORRECCIÓN: Evitar división por cero
    if pib_deptos > 0:
        print(f"📈 Porcentaje de coincidencia departamental: {intersect / pib_deptos * 100:.2f}%")
    else:
        print("⚠️  No se puede calcular porcentaje - PIB sin departamentos")
    
    print("------------------------------------------------------------")

    # --- Seleccionar columnas clave PIB ---
    columnas_pib = ["anio", "departamento", "valor_pib_mm"]
    df_pib = df_pib.select(*columnas_pib).dropDuplicates()

    # --- LEFT JOIN ---
    print("🔗 Realizando LEFT JOIN por 'anio' y 'departamento'...")
    df_final = df_icfes.join(df_pib, ["anio", "departamento"], how="left")

    registros = df_final.count()
    sin_pib = df_final.filter(col("valor_pib_mm").isNull()).count()

    print("------------------------------------------------------------")
    print(f"✅ Registros combinados: {registros:,}")
    print(f"📊 Registros sin PIB asociado: {sin_pib:,}")
    
    if registros > 0:
        print(f"📈 Porcentaje con PIB asignado: {100 - (sin_pib / registros * 100):.2f}%")
    
    print("------------------------------------------------------------")

    # --- Guardar resultado ---
    tmp_path = "/opt/airflow/dags/data/tmp_merge_output"
    if os.path.exists(tmp_path):
        os.system(f"rm -rf {tmp_path}")
    os.makedirs(tmp_path, exist_ok=True)

    df_final = df_final.repartition(1)
    df_final.write.mode("overwrite").option("header", True).option("sep", ";").csv(tmp_path)

    part_file = None
    for f in os.listdir(tmp_path):
        if f.startswith("part-") and f.endswith(".csv"):
            part_file = os.path.join(tmp_path, f)
            break

    with open(part_file, "rb") as src, open(out_csv, "wb") as dst:
        dst.write(src.read())

    os.system(f"rm -rf {tmp_path}")

    print(f"✅ Archivo final generado correctamente: {out_csv}")
    print("============================================================")
    print("✅ Merge completado con LEFT JOIN y nombres de departamento simplificados")
    print("============================================================")

    spark.stop()
    return {"csv_output": out_csv}


if __name__ == "__main__":
    run()