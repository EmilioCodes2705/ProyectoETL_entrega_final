
# Proyecto ETL + Data Warehouse + Streaming en Kafka para Análisis de ICFES y PIB

Este proyecto integra técnicas de ingeniería de datos, modelado dimensional, procesamiento distribuido con Apache Spark, orquestación con Airflow y transmisión en tiempo real mediante Apache Kafka.  
El resultado final combina un **Data Warehouse en MySQL**, un **pipeline ETL robusto**, un **modelo multidimensional tipo estrella**, y un **dashboard en tiempo real** alimentado por streaming.

---

## 1. Descripción General del Proyecto

El objetivo es construir un sistema de análisis integral que permita:

* Procesar datos del **ICFES Saber 11**.
* Enriquecerlos con información socioeconómica del hogar del estudiante.
* Integrar datos del PIB departamental.
* Transformar, limpiar y estandarizar todo mediante Spark.
* Consolidar la información en un **Data Warehouse** bajo un esquema en estrella.
* Publicar datos en tiempo real a través de Kafka.
* Consumirlos desde un dashboard conectado mediante WebSockets.

El proyecto está compuesto por:

1. **Pipelines ETL en Airflow**
2. **Transformaciones con Spark (PySpark)**
3. **Modelo de datos multidimensional (DDM)**
4. **Streaming con Kafka**
5. **Dashboard en tiempo real**
6. **Readme técnico del proyecto**

---

## 2. Arquitectura General

+-------------------------+       +-------------------------+
|       CSV RAW           |       |   API PIB Departamental |
| (Datos ICFES Saber 11)  |       |  (Socrata / Datos Abiertos) |
+-------------------------+       +-------------------------+
             |                               |
             v                               v
+-------------------------+       +-------------------------+
| transform_icfes_data    |       |   transform_pib_data    |
| (Spark ETL)             |       |   (Spark ETL)           |
+-------------------------+       +-------------------------+
             \                              /
              \                            /
               \                          /
        +----------------------------------------+
        |            merge_icfes_pib             |
        |         (Unión ICFES + PIB)            |
        +----------------------------------------+
                           |
                           v
              +----------------------------+
              | MySQL Data Warehouse (DW) |
              |   Modelo en Estrella       |
              +----------------------------+
                           |
                           v
         +--------------------------------------+
         |      Kafka Producer (Python)         |
         |  Lee nuevas filas del DW y las envía |
         |      al tópico icfes_stream          |
         +--------------------------------------+
                           |
                           v
         +--------------------------------------+
         |           Kafka Topic                |
         |           icfes_stream               |
         +--------------------------------------+
                           |
                           v
       +--------------------------------------------+
       |        WebSocket Consumer (Python)         |
       | Recibe mensajes del tópico y los envía     |
       | en tiempo real al Dashboard WebSocket      |
       +--------------------------------------------+
                           |
                           v
       +--------------------------------------------+
       |        Dashboard en Tiempo Real            |
       |     (HTML + JS + WebSocket + Dark UI)     |
       +--------------------------------------------+


## 3. Modelo de Datos Multidimensional (Esquema en Estrella)

Este modelo soporta análisis de desempeño académico por:

* Características del estudiante  
* Condición familiar  
* Colegio  
* Periodo académico  
* PIB departamental  

---

## 3.1. Diagrama Estrella (ASCII)

```
                                  +-----------------------+
                                  |   DIM_COLEGIO         |
                                  |-----------------------|
                                  | id_colegio            |
                                  | cod_dane_establec     |
                                  | nombre_establec       |
                                  | area_ubicacion        |
                                  | depto_ubicacion       |
                                  | mcpio_ubicacion       |
                                  | naturaleza            |
                                  | ...                   |
                                  +-----------^-----------+
                                              |
                                              |
+------------------------+         +----------+-----------+        +---------------------------+
|    DIM_ESTUDIANTE      |         |   HECHOS_RESULTADOS  |        |     DIM_FAMILIA           |
|------------------------|         |-----------------------|        |---------------------------|
| id_estudiante          | <------ | id_estudiante         | -----> | id_familia                |
| consecutivo            |         | id_familia            |        | estrato_vivienda          |
| genero                 |         | id_colegio            |        | num_libros                |
| etnia                  |         | id_tiempo             |        | personas_hogar            |
| repite                 |         | id_pib                |        | situacion_economica       |
| ...                    |         | punt_global           |        | tiene_internet            |
+-----------^------------+         | punt_matematicas      |        | ...                       |
            |                      | punt_lectura          |        +---------------------------+
            |                      | punt_soc_ciudadanas   |
            |                      | punt_c_naturales      |<--------------+
            |                      | ...                   |               | 
            |                      +----------+------------+               | 
            |                                 |                            |
            |                                 v                            |
            |                      +-------------------------+             |
            |                      |     DIM_TIEMPO         |              |
            |                      |-------------------------|             |
            +---------------------> | id_tiempo              |             | 
                                   | periodo                |              |
                                   | año                    |              |
                                   | semestre               |              |  
                                   +-------------------------+             |
                                                                           |
                                                                           | 
                                    +-----------------------------+        |
                                    |  DIM_PIB_DEPARTAMENTAL      |        | 
                                    |-----------------------------|        |
                                    | id_pib                      |<-------+ 
                                    | año                         |
                                    | departamento                |
                                    | valor_pib_mm                |
                                    +-----------------------------+
```

---

## 4. Explicación de Cada Parte

### 4.1. Tabla de Hechos: `hechos_resultados`

Cada registro representa **un estudiante en un periodo**, con sus puntajes y llaves foráneas.  
Incluye:

* puntajes globales y por área
* percentiles
* nivel de desempeño
* relación con estudiante, familia, colegio, tiempo y PIB

### 4.2. Dimensiones

#### DIM_ESTUDIANTE
Aporta información sociodemográfica del estudiante, su NSE individual, hábitos académicos, ubicación y contexto personal.

#### DIM_COLEGIO
Caracteriza el establecimiento educativo (rural/urbano, naturaleza, calendario, jornada, bilingüismo, etc.).

#### DIM_FAMILIA
Ubica el nivel socioeconómico a nivel hogar: estrato, número de libros, tenencia de bienes, situación económica.

#### DIM_TIEMPO
Permite análisis longitudinales por periodo, año y semestre.

#### DIM_PIB_DEPARTAMENTAL
Enriquece el análisis agregando contexto económico.

---

## 5. Pipeline ETL

El DAG de Airflow ejecuta:

1. **Extracción**: carga los CSV de ICFES y PIB.
2. **Transformación en Spark**: limpieza, casting, trim, normalización, joins.
3. **Creación de dimensiones** con claves surrogate autogeneradas.
4. **Construcción de la tabla de hechos**.
5. **Carga incremental en MySQL vía JDBC**.

---

## 6. Streaming con Kafka

### 6.1. Flujo

1. Spark escribe registros nuevos hacia el **Producer**.
2. El producer envía el mensaje al **Topic** Kafka.
3. Un **Consumer** en Python escucha en tiempo real.
4. Ese consumer expone los datos vía **WebSocket** al dashboard.
5. El dashboard actualiza visualizaciones automáticamente.

### 6.2. Componentes

* `producer.py` — publica datos del DWH o del ETL.
* `consumer.py` — lee y envía a WebSocket.
* `app.py` — servidor WebSocket.
* `dashboard.html` — grilla que recibe datos live.

---

## 7. Dashboard en Tiempo Real

El dashboard recibe:

* puntajes de estudiantes
* promedio por área
* distribución por departamento
* tendencia del PIB
* estrato del hogar (campo añadido sin FK)

Todo se actualiza al llegar cada mensaje Kafka.

---

## 8. Cómo Ejecutar el Proyecto

### 1. Levantar Kafka local  
### 2. Ejecutar Airflow  
### 3. Correr los scripts Spark  
### 4. Iniciar Producer y Consumer  
### 5. Abrir el Dashboard Web  

---

## 9. Autores

Proyecto desarrollado por **Emilio Marquez Gallego**.
                          **Samuel Uribe Zamora**.
                          **Juan Pablo Lopez Paruma**.

---

