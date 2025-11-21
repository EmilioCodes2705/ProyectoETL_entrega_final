# ============================================================
# DAG COMPLETO ETL ICFES + PIB + CARGA DW MYSQL (JDBC)
# ============================================================

from datetime import timedelta
from airflow.decorators import dag, task
from airflow.utils.dates import days_ago
from pathlib import Path
from scripts import extract_icfes, transform_icfes, extract_api, transform_api, merge, load_dw
from scripts.config import MYSQL_URI, DATA_DIR
import os

default_args = {
    "owner": "etl_team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}

@dag(
    dag_id="etl_icfes_pib_mysql_jdbc",
    description="Pipeline ETL completo: ICFES + PIB + MySQL via JDBC (OPTIMIZADO)",
    default_args=default_args,
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=["icfes", "pib", "mysql", "etl", "jdbc", "optimizado"],
)
def etl_icfes_pib_mysql_jdbc():

    # =====================================================
    # 1. EXTRACT ICFES
    # =====================================================
    @task()
    def extract_icfes_data():
        print("============================================================")
        print("📥 Extrayendo datos ICFES...")
        print("============================================================")
        
        result = extract_icfes.run()
        
        print("✅ Archivos detectados:", result)
        return result


    # =====================================================
    # 2. TRANSFORM ICFES (usa TODOS los archivos detectados)
    # =====================================================
    @task()
    def transform_icfes_data(extract_result):
        print("="*60)
        print("🧩 Transformando datos ICFES...")
        print("="*60)

        # extraer SOLO los nombres de archivo para transform
        archivos = [Path(p).name for p in extract_result["raw_csvs"]]

        result = transform_icfes.procesar(
            archivos=archivos,
            sample_pct=100   # 100% real • usar 10% para probar
        )

        print("✅ Resultado transform:", result)
        return result


    # =====================================================
    # 3. EXTRACT PIB API DANE
    # =====================================================
    @task()
    def extract_pib_api_data():
        print("============================================================")
        print("📥 Extrayendo datos PIB desde API DANE...")
        print("============================================================")
        
        result = extract_api.run()
        
        print("✅ Datos PIB extraídos:", result)
        return result


    # =====================================================
    # 4. TRANSFORM PIB
    # =====================================================
    @task()
    def transform_pib_data(extract_result):
        print("============================================================")
        print("🧩 Transformando datos PIB...")
        print("============================================================")
        
        result = transform_api.run(extract_result)
        
        print("✅ Archivo PIB transformado:", result)
        return result


    # =====================================================
    # 5. MERGE ICFES + PIB (PySpark)
    # =====================================================
    @task()
    def merge_icfes_pib(icfes_csv, pib_csv):
        print("🔀 Uniendo ICFES + PIB (PySpark)...")

        base_path = "/opt/airflow/dags/data"
        out_csv = os.path.join(base_path, "icfes_saber11_enriquecido.csv")

        # fallback por si PIB no llega
        if not pib_csv or not os.path.exists(pib_csv):
            pib_csv = os.path.join(base_path, "pib_by_depto_year.csv")
            print(f"⚠️  Usando archivo PIB por defecto: {pib_csv}")

        result = merge.run(icfes_csv, pib_csv, out_csv)
        
        print(f"✅ Merge completado: {out_csv}")
        return result


    # =====================================================
    # 6. LOAD DW MySQL (JDBC) – Spark
    # =====================================================
    @task()
    def load_dw_mysql_jdbc(merge_result):
        print("============================================================")
        print("🚀 CARGA OPTIMIZADA AL DW VIA JDBC")
        print("============================================================")

        result = load_dw.run_spark_to_mysql()

        print("============================================================")
        print("🎉 PIPELINE COMPLETADO")
        print("============================================================")

        return result


    # =====================================================
    # FLUJO DEL DAG
    # =====================================================
    icfes_raw = extract_icfes_data()
    icfes_trans = transform_icfes_data(icfes_raw)

    pib_raw = extract_pib_api_data()
    pib_trans = transform_pib_data(pib_raw)

    merged = merge_icfes_pib(icfes_trans, pib_trans)

    load_dw_mysql_jdbc(merged)


etl_icfes_pib_mysql_jdbc_dag = etl_icfes_pib_mysql_jdbc()
dag = etl_icfes_pib_mysql_jdbc_dag
