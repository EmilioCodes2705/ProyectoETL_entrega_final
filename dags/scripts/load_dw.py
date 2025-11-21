# -*- coding: utf-8 -*-
"""
load_dw.py - Carga de Data Warehouse ICFES
Versión corregida con generación correcta de IDs y joins estables
"""

import os
import pymysql
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, when, row_number, substring, upper
from pyspark.sql import Window
import logging

# ===============================================================
# 1️⃣ CONEXIÓN A MYSQL LOCAL
# ===============================================================

def connect_mysql():
    return pymysql.connect(
        host="host.docker.internal",
        user="root",
        password="270705",
        database="dw_saber",
        autocommit=True
    )


# ===============================================================
# 2️⃣ EJECUTAR EL SCRIPT SQL DE CREACIÓN DE TABLAS
# ===============================================================

def run_sql_script():
    sql_path = "/opt/airflow/dags/scripts/create_dw.sql"

    if not os.path.exists(sql_path):
        print(f"⚠️ No se encontró el archivo SQL: {sql_path}")
        return

    conn = connect_mysql()
    cur = conn.cursor()

    print("📌 Ejecutando script SQL create_dw.sql...")

    with open(sql_path, "r", encoding="utf-8") as f:
        sql_commands = f.read()

    for command in sql_commands.split(";"):
        cmd = command.strip()
        if cmd:
            try:
                cur.execute(cmd)
            except Exception as e:
                print(f"⚠️ Error ejecutando comando SQL: {e}")

    cur.close()
    conn.close()

    print("✅ Script SQL ejecutado correctamente.")


# ===============================================================
# 3️⃣ LIMPIEZA DE TABLAS ANTES DE CARGAR
# ===============================================================

def cleanup_tables():
    conn = connect_mysql()
    cur = conn.cursor()

    print("🧹 Limpiando tablas del DW...")

    cur.execute("SET FOREIGN_KEY_CHECKS = 0")

    tables = [
        "hechos_resultados",
        "dim_estudiante",
        "dim_colegio",
        "dim_familia",
        "dim_tiempo",
        "dim_pib_departamental"
    ]

    for t in tables:
        print(f"   → TRUNCATE {t}")
        cur.execute(f"TRUNCATE TABLE {t}")

    cur.execute("SET FOREIGN_KEY_CHECKS = 1")
    cur.close()
    conn.close()

    print("✅ Tablas limpiadas")


# ===============================================================
# 4️⃣ LIMPIEZA ESPECIAL DE DATOS DE FAMILIA
# ===============================================================

def limpiar_datos_familia(df):

    df = df.withColumn(
        "fami_cuartoshogar",
        when(col("fami_cuartoshogar") == "Uno", 1)
        .when(col("fami_cuartoshogar") == "Dos", 2)
        .when(col("fami_cuartoshogar") == "Tres", 3)
        .when(col("fami_cuartoshogar").like("%Cuatro%"), 4)
        .when(col("fami_cuartoshogar").like("%más%"), 5)
        .otherwise(col("fami_cuartoshogar").cast("int"))
    )

    df = df.withColumn(
        "fami_numlibros",
        when(col("fami_numlibros") == "0 a 10 libros", 1)
        .when(col("fami_numlibros") == "11 a 25 libros", 2)
        .when(col("fami_numlibros") == "26 a 100 libros", 3)
        .when(col("fami_numlibros").like("%100 libros%"), 4)
        .otherwise(col("fami_numlibros").cast("int"))
    )

    df = df.withColumn(
        "fami_personashogar",
        when(col("fami_personashogar") == "1 a 2", 1)
        .when(col("fami_personashogar") == "3 a 4", 2)
        .when(col("fami_personashogar") == "5 a 6", 3)
        .when(col("fami_personashogar").like("%7%"), 4)
        .otherwise(col("fami_personashogar").cast("int"))
    )

    return df


# ===============================================================
# 5️⃣ FUNCIÓN PARA ESCRIBIR A MYSQL VÍA JDBC
# ===============================================================

def write_to_mysql(df, table, partitions=10, batch=20000):

    jdbc_url = "jdbc:mysql://host.docker.internal:3306/dw_saber"
    jdbc_props = {
        "user": "root",
        "password": "270705",
        "driver": "com.mysql.cj.jdbc.Driver"
    }

    df.repartition(partitions).write \
        .format("jdbc") \
        .option("url", jdbc_url) \
        .option("dbtable", table) \
        .option("user", jdbc_props["user"]) \
        .option("password", jdbc_props["password"]) \
        .option("driver", jdbc_props["driver"]) \
        .option("batchsize", batch) \
        .option("rewriteBatchedStatements", "true") \
        .mode("append") \
        .save()

    print(f"   ✔ Cargada {table}")


# ===============================================================
# 6️⃣ CARGA PRINCIPAL SPARK → MYSQL
# ===============================================================

def run_spark_to_mysql():

    print("\n🚀 INICIANDO CARGA DEL DW 🚀\n")

    # 1. Ejecutar creación de tablas
    run_sql_script()

    # 2. Limpiar DW
    cleanup_tables()

    # 3. Cargar CSV enriquecido
    enriched = "/opt/airflow/dags/data/icfes_saber11_enriquecido.csv"

    mysql_jar = "/home/airflow/.local/lib/python3.7/site-packages/pyspark/jars/mysql-connector-j-9.5.0.jar"

    spark = (
        SparkSession.builder
        .appName("DW-ICFES-LOAD")
        .config("spark.jars", mysql_jar)
        .config("spark.sql.shuffle.partitions", "40")
        .getOrCreate()
    )

    df = (
        spark.read.option("header", True).option("sep", ";").csv(enriched)
    )
    df = df.select([trim(col(c)).alias(c) for c in df.columns])
    df = df.withColumnRenamed("anio", "anio_icfes")
    df = df.withColumnRenamed("est_departamento", "icfes_departamento")
    df = limpiar_datos_familia(df)

    # ================================================================
    # DIMENSIONES
    # ================================================================

    dim_estudiante = df.select(
        "estu_consecutivo", "estu_estudiante", "estu_tipodocumento",
        "estu_genero", "estu_fechanacimiento", "estu_etnia",
        "estu_discapacidad", "estu_repite", "estu_privado_libertad",
        "estu_tieneetnia", "estu_tiporemuneracion", "estu_grado",
        "estu_horassemanatrabaja", "estu_inse_individual",
        "estu_nse_individual", "estu_dedicacioninternet",
        "estu_dedicacionlecturadiaria", "estu_pais_reside",
        "estu_depto_reside", "estu_mcpio_reside"
    ).dropDuplicates()

    dim_colegio_raw = df.select(
        "cole_cod_dane_establecimiento", "cole_cod_dane_sede",
        "cole_nombre_establecimiento", "cole_nombre_sede",
        "cole_sede_principal", "cole_area_ubicacion",
        "cole_depto_ubicacion", "cole_mcpio_ubicacion",
        "cole_cod_depto_ubicacion", "cole_cod_mcpio_ubicacion",
        "cole_naturaleza", "cole_bilingue", "cole_calendario",
        "cole_caracter", "cole_genero", "cole_jornada",
        "cole_codigo_icfes", "estu_nse_establecimiento"
    ).filter(col("cole_cod_dane_establecimiento").isNotNull())

    w = Window.partitionBy("cole_cod_dane_establecimiento").orderBy("cole_nombre_establecimiento")
    dim_colegio = dim_colegio_raw.withColumn("rn", row_number().over(w)).filter(col("rn") == 1).drop("rn")

    dim_familia = df.select(
        "fami_comecarnepescadohuevo", "fami_comecerealfrutoslegumbre",
        "fami_comelechederivados", "fami_cuartoshogar",
        "fami_educacionmadre", "fami_educacionpadre",
        "fami_estratovivienda", "fami_numlibros",
        "fami_personashogar", "fami_situacioneconomica",
        "fami_tieneautomovil", "fami_tienecomputador",
        "fami_tieneconsolavideojuegos", "fami_tienehornomicroogas",
        "fami_tieneinternet", "fami_tienelavadora",
        "fami_tienemotocicleta", "fami_tieneserviciotv",
        "fami_trabajolabormadre", "fami_trabajolaborpadre"
    ).dropDuplicates()

    # =====================================================
    # ID_FAMILIA – GENERADO UNA SOLA VEZ EN SPARK
    # =====================================================

    w_fam = Window.orderBy(
        "fami_estratovivienda",
        "fami_numlibros",
        "fami_personashogar"
    )

    dim_familia = dim_familia.withColumn("id_familia", row_number().over(w_fam))

    # =====================================================
    # Otras dimensiones
    # =====================================================

    dim_tiempo = df.select(
        col("periodo"),
        col("anio_icfes").cast("int").alias("anio"),
        substring(col("periodo"), 6, 1).cast("int").alias("semestre")
    ).dropDuplicates()

    dim_pib = df.select(
        col("anio_icfes").cast("int").alias("anio"),
        upper(trim(col("departamento"))).alias("departamento"),
        col("valor_pib_mm").cast("double").alias("valor_pib_mm")
    ).dropDuplicates().filter(
        (col("departamento").isNotNull()) &
        (col("departamento") != "") &
        (col("departamento") != "SIN DATO") &
        (col("valor_pib_mm").isNotNull())
    )

    # ================================================================
    # CARGA DIMENSIONES
    # ================================================================

    print("\n📥 Cargando dimensiones...")

    write_to_mysql(dim_estudiante, "dim_estudiante", 20)
    write_to_mysql(dim_colegio, "dim_colegio", 3)
    write_to_mysql(dim_familia, "dim_familia", 5)
    write_to_mysql(dim_tiempo, "dim_tiempo", 1)
    write_to_mysql(dim_pib, "dim_pib_departamental", 1)

    # ================================================================
    # RECARGAR DIMENSIONES DESDE MYSQL (YA NO REGENERAMOS IDs)
    # ================================================================

    mysql_url = "jdbc:mysql://host.docker.internal:3306/dw_saber"
    props = {"user": "root", "password": "270705", "driver": "com.mysql.cj.jdbc.Driver"}

    dim_est = spark.read.jdbc(mysql_url, "dim_estudiante", properties=props)
    dim_col = spark.read.jdbc(mysql_url, "dim_colegio", properties=props)
    dim_fam = spark.read.jdbc(mysql_url, "dim_familia", properties=props)
    dim_tmp = spark.read.jdbc(mysql_url, "dim_tiempo", properties=props)
    dim_pibj = spark.read.jdbc(mysql_url, "dim_pib_departamental", properties=props)

    # Normalizar columnas de join
    df = df.withColumn("fami_estratovivienda", trim(upper(col("fami_estratovivienda"))))
    df = df.withColumn("fami_numlibros", col("fami_numlibros").cast("int"))
    df = df.withColumn("fami_personashogar", col("fami_personashogar").cast("int"))

    dim_fam = dim_fam.withColumn("fami_estratovivienda", trim(upper(col("fami_estratovivienda"))))
    dim_fam = dim_fam.withColumn("fami_numlibros", col("fami_numlibros").cast("int"))
    dim_fam = dim_fam.withColumn("fami_personashogar", col("fami_personashogar").cast("int"))

    # Renombrar PIB para evitar conflictos
    dim_pibj = dim_pibj.withColumnRenamed("anio", "anio_pib")
    dim_pibj = dim_pibj.withColumnRenamed("departamento", "pib_departamento")

    # ================================================================
    # CONSTRUIR TABLA DE HECHOS
    # ================================================================

    print("\n🧱 Construyendo hechos...")

    # JOIN ESTUDIANTE
    hechos = df.join(
        dim_est.select("id_estudiante", "estu_consecutivo"),
        on="estu_consecutivo",
        how="left"
    )

    # JOIN COLEGIO
    hechos = hechos.join(
        dim_col.select("id_colegio", "cole_cod_dane_establecimiento"),
        on="cole_cod_dane_establecimiento",
        how="left"
    )

    # JOIN FAMILIA
    hechos = hechos.join(
        dim_fam.select(
            "id_familia",
            "fami_estratovivienda",
            "fami_numlibros",
            "fami_personashogar"
        ),
        on=[
            "fami_estratovivienda",
            "fami_numlibros",
            "fami_personashogar"
        ],
        how="left"
    )

    # JOIN TIEMPO
    hechos = hechos.join(
        dim_tmp.select("id_tiempo", "periodo"),
        on="periodo",
        how="left"
    )

    hechos = hechos.alias("h").join(
        dim_pibj.alias("p"),
        on=[
            col("h.anio_icfes").cast("int") == col("p.anio_pib"),
            trim(upper(col("h.estu_depto_presentacion"))) == trim(upper(col("p.pib_departamento")))
        ],
        how="left"
    )

    hechos = hechos.select(
        col("id_estudiante"),
        col("id_colegio"),
        col("id_familia"),
        col("id_tiempo"),
        col("id_pib"),
        col("fami_estratovivienda").alias("estrato_original"),   # 👈 NUEVA COLUMNA
        col("punt_global").cast("int"),
        col("punt_matematicas").cast("int"),
        col("punt_lectura_critica").cast("int"),
        col("punt_sociales_ciudadanas").cast("int"),
        col("punt_c_naturales").cast("int"),
        col("punt_ingles").cast("int"),
        col("percentil_global").cast("int"),
        col("percentil_matematicas").cast("int"),
        col("percentil_lectura_critica").cast("int"),
        col("percentil_sociales_ciudadanas").cast("int"),
        col("percentil_c_naturales").cast("int"),
        col("percentil_ingles").cast("int"),
        "desemp_matematicas",
        "desemp_lectura_critica",
        "desemp_sociales_ciudadanas",
        "desemp_c_naturales",
        "desemp_ingles",
        when(col("punt_global") >= 350, "ALTO")
            .when(col("punt_global") >= 250, "MEDIO")
            .otherwise("BAJO")
            .alias("nivel_estudiante")
    )


    # ================================================================
    # CARGAR HECHOS
    # ================================================================

    print("\n📥 Cargando hechos...")
    write_to_mysql(hechos, "hechos_resultados", 30)

    print("\n🎉 CARGA COMPLETA DEL DATA WAREHOUSE 🎉")
    spark.stop()

    return {"status": "success"}
