# -*- coding: utf-8 -*-
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, split, when, lit, avg
import config

# ========================
# CONFIGURACIÓN DE SPARK
# ========================
def get_spark_session():
    spark = (
        SparkSession.builder
        .appName("LOAD_DW_SABER11_PIB")
        .config("spark.jars.packages", "mysql:mysql-connector-java:8.0.33")
        .getOrCreate()
    )
    return spark


def write_to_mysql(df, table, mode="append"):
    """Guarda un DataFrame Spark en MySQL usando JDBC."""
    url = f"jdbc:mysql://{config.DB_CONFIG['host']}:{config.DB_CONFIG['port']}/{config.DB_CONFIG['database']}"
    (
        df.write
        .format("jdbc")
        .option("url", url)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("user", config.DB_CONFIG["user"])
        .option("password", config.DB_CONFIG["password"])
        .option("dbtable", table)
        .mode(mode)
        .save()
    )


# ========================
# CARGA DE DATOS AL DW
# ========================
def load_dw_pyspark(merged_path: str, pib_path: str):
    """
    Carga al Data Warehouse los datos fusionados (ICFES + PIB)
    procesados previamente en PySpark.
    - merged_path: CSV final con todas las columnas ICFES + valor_promedio_miles_millones
    - pib_path: CSV de PIB departamental extraído desde la API
    """

    spark = get_spark_session()

    print("🔹 Cargando dataset MERGED (ICFES + PIB)...")
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .option("sep", ";")
        .csv(merged_path)
    )

    # Normalizar nombres de columnas
    df = df.select([col(c).alias(c.strip().lower()) for c in df.columns])

    # ============================================
    # 1️⃣ DIM TIEMPO
    # ============================================
    print("🧩 Cargando dim_tiempo...")
    df_tiempo = (
        df.withColumn("anio", split(col("periodo"), "-").getItem(0).cast("int"))
          .withColumn("semestre", when(col("periodo").contains("-"),
                                       split(col("periodo"), "-").getItem(1).cast("int"))
                                       .otherwise(lit(1)))
          .select("periodo", "anio", "semestre").distinct()
    )
    write_to_mysql(df_tiempo, "dim_tiempo", mode="overwrite")

    # ============================================
    # 2️⃣ DIM ESTUDIANTE
    # ============================================
    print("🧩 Cargando dim_estudiante...")
    df_estudiante = df.select(
        "estu_consecutivo","estu_estudiante","estu_tipodocumento","estu_genero",
        "estu_fechanacimiento","estu_etnia","estu_discapacidad","estu_repite",
        "estu_privado_libertad","estu_tieneetnia","estu_tiporemuneracion","estu_grado",
        "estu_horassemanatrabaja","estu_inse_individual","estu_nse_individual",
        "estu_dedicacioninternet","estu_dedicacionlecturadiaria","estu_pais_reside",
        "estu_depto_reside","estu_mcpio_reside"
    ).dropDuplicates()
    write_to_mysql(df_estudiante, "dim_estudiante", mode="overwrite")

    # ============================================
    # 3️⃣ DIM COLEGIO
    # ============================================
    print("🧩 Cargando dim_colegio...")
    df_colegio = df.select(
        "cole_cod_dane_establecimiento","cole_cod_dane_sede","cole_nombre_establecimiento",
        "cole_nombre_sede","cole_sede_principal","cole_area_ubicacion","cole_depto_ubicacion",
        "cole_mcpio_ubicacion","cole_cod_depto_ubicacion","cole_cod_mcpio_ubicacion",
        "cole_naturaleza","cole_bilingue","cole_calendario","cole_caracter",
        "cole_genero","cole_jornada","cole_codigo_icfes","estu_nse_establecimiento"
    ).dropDuplicates()
    write_to_mysql(df_colegio, "dim_colegio", mode="overwrite")

    # ============================================
    # 4️⃣ DIM FAMILIA
    # ============================================
    print("🧩 Cargando dim_familia...")
    df_familia = df.select(
        "fami_comecarnepescadohuevo","fami_comecerealfrutoslegumbre","fami_comelechederivados",
        "fami_cuartoshogar","fami_educacionmadre","fami_educacionpadre","fami_estratovivienda",
        "fami_numlibros","fami_personashogar","fami_situacioneconomica","fami_tieneautomovil",
        "fami_tienecomputador","fami_tieneconsolavideojuegos","fami_tienehornomicroogas",
        "fami_tieneinternet","fami_tienelavadora","fami_tienemotocicleta","fami_tieneserviciotv",
        "fami_trabajolabormadre","fami_trabajolaborpadre"
    ).dropDuplicates()
    write_to_mysql(df_familia, "dim_familia", mode="overwrite")

    # ============================================
    # 5️⃣ DIM PIB DEPARTAMENTAL
    # ============================================
    print("🧩 Cargando dim_pib_departamental...")
    df_pib = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(pib_path)
    )
    df_pib = df_pib.select([col(c).alias(c.strip().lower()) for c in df_pib.columns])

    df_pib_agg = (
        df_pib.groupBy("anio", "departamento")
              .agg(avg(col("valor_api_mm")).alias("valor_promedio_miles_millones"))
    )
    write_to_mysql(df_pib_agg, "dim_pib_departamental", mode="overwrite")

    # ============================================
    # 6️⃣ HECHOS
    # ============================================
    print("🧾 Cargando hechos_resultados...")
    df_hechos = df.select(
        "periodo","anio","estu_consecutivo","estu_depto_reside",
        "punt_global","punt_matematicas","punt_lectura_critica",
        "punt_sociales_ciudadanas","punt_c_naturales","punt_ingles",
        "percentil_global","percentil_matematicas","percentil_lectura_critica",
        "percentil_sociales_ciudadanas","percentil_c_naturales","percentil_ingles",
        "desemp_matematicas","desemp_lectura_critica","desemp_sociales_ciudadanas",
        "desemp_c_naturales","desemp_ingles","nivel_estudiante",
        "valor_promedio_miles_millones"
    )
    write_to_mysql(df_hechos, "hechos_resultados", mode="overwrite")

    print("✅ Carga al DW completada con éxito.")
    spark.stop()


# ========================
# MAIN
# ========================
if __name__ == "__main__":
    merged_csv = "data/merged_icfes_pib_full.csv"
    pib_csv = "data/pib_api_raw.csv"
    load_dw_pyspark(merged_csv, pib_csv)
