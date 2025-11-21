CREATE DATABASE IF NOT EXISTS dw_saber;
USE dw_saber;

CREATE TABLE IF NOT EXISTS dim_estudiante (
    id_estudiante BIGINT AUTO_INCREMENT PRIMARY KEY,
    estu_consecutivo VARCHAR(50) UNIQUE,
    estu_estudiante VARCHAR(200),
    estu_tipodocumento VARCHAR(20),
    estu_genero VARCHAR(10),
    estu_fechanacimiento VARCHAR(20),
    estu_etnia VARCHAR(50),
    estu_discapacidad VARCHAR(50),
    estu_repite VARCHAR(10),
    estu_privado_libertad VARCHAR(10),
    estu_tieneetnia VARCHAR(10),
    estu_tiporemuneracion VARCHAR(20),
    estu_grado VARCHAR(10),
    estu_horassemanatrabaja VARCHAR(10),
    estu_inse_individual VARCHAR(50),
    estu_nse_individual VARCHAR(50),
    estu_dedicacioninternet VARCHAR(50),
    estu_dedicacionlecturadiaria VARCHAR(50),
    estu_pais_reside VARCHAR(50),
    estu_depto_reside VARCHAR(20),
    estu_mcpio_reside VARCHAR(20)
);

CREATE TABLE IF NOT EXISTS dim_colegio (
    id_colegio BIGINT AUTO_INCREMENT PRIMARY KEY,
    cole_cod_dane_establecimiento VARCHAR(20) UNIQUE,
    cole_cod_dane_sede VARCHAR(20),
    cole_nombre_establecimiento VARCHAR(300),
    cole_nombre_sede VARCHAR(300),
    cole_sede_principal VARCHAR(10),
    cole_area_ubicacion VARCHAR(50),
    cole_depto_ubicacion VARCHAR(50),
    cole_mcpio_ubicacion VARCHAR(50),
    cole_cod_depto_ubicacion VARCHAR(10),
    cole_cod_mcpio_ubicacion VARCHAR(10),
    cole_naturaleza VARCHAR(20),
    cole_bilingue VARCHAR(10),
    cole_calendario VARCHAR(10),
    cole_caracter VARCHAR(50),
    cole_genero VARCHAR(10),
    cole_jornada VARCHAR(20),
    cole_codigo_icfes VARCHAR(50),
    estu_nse_establecimiento VARCHAR(20)
);

CREATE TABLE IF NOT EXISTS dim_familia (
    id_familia BIGINT AUTO_INCREMENT PRIMARY KEY,
    fami_comecarnepescadohuevo VARCHAR(50),
    fami_comecerealfrutoslegumbre VARCHAR(50),
    fami_comelechederivados VARCHAR(50),
    fami_cuartoshogar INT,
    fami_educacionmadre VARCHAR(50),
    fami_educacionpadre VARCHAR(50),
    fami_estratovivienda INT,
    fami_numlibros INT,
    fami_personashogar INT,
    fami_situacioneconomica VARCHAR(50),
    fami_tieneautomovil VARCHAR(10),
    fami_tienecomputador VARCHAR(10),
    fami_tieneconsolavideojuegos VARCHAR(10),
    fami_tienehornomicroogas VARCHAR(10),
    fami_tieneinternet VARCHAR(10),
    fami_tienelavadora VARCHAR(10),
    fami_tienemotocicleta VARCHAR(10),
    fami_tieneserviciotv VARCHAR(10),
    fami_trabajolabormadre VARCHAR(20),
    fami_trabajolaborpadre VARCHAR(20)
);

CREATE TABLE IF NOT EXISTS dim_tiempo (
    id_tiempo BIGINT AUTO_INCREMENT PRIMARY KEY,
    periodo VARCHAR(10) UNIQUE,
    anio INT,
    semestre INT
);

CREATE TABLE IF NOT EXISTS dim_pib_departamental (
    id_pib BIGINT AUTO_INCREMENT PRIMARY KEY,
    anio INT,
    departamento VARCHAR(50),
    valor_pib_mm DECIMAL(20,2),
    UNIQUE(anio, departamento)
);

CREATE TABLE IF NOT EXISTS hechos_resultados (
    id_resultado BIGINT AUTO_INCREMENT PRIMARY KEY,
    id_estudiante BIGINT,
    id_colegio BIGINT,
    id_familia BIGINT,
    id_tiempo BIGINT,
    id_pib BIGINT,
    punt_global INT,
    punt_matematicas INT,
    punt_lectura_critica INT,
    punt_sociales_ciudadanas INT,
    punt_c_naturales INT,
    punt_ingles INT,
    percentil_global INT,
    percentil_matematicas INT,
    percentil_lectura_critica INT,
    percentil_sociales_ciudadanas INT,
    percentil_c_naturales INT,
    percentil_ingles INT,
    desemp_matematicas VARCHAR(20),
    desemp_lectura_critica VARCHAR(20),
    desemp_sociales_ciudadanas VARCHAR(20),
    desemp_c_naturales VARCHAR(20),
    desemp_ingles VARCHAR(20),
    nivel_estudiante VARCHAR(10),

    FOREIGN KEY(id_estudiante) REFERENCES dim_estudiante(id_estudiante),
    FOREIGN KEY(id_colegio) REFERENCES dim_colegio(id_colegio),
    FOREIGN KEY(id_familia) REFERENCES dim_familia(id_familia),
    FOREIGN KEY(id_tiempo) REFERENCES dim_tiempo(id_tiempo),
    FOREIGN KEY(id_pib) REFERENCES dim_pib_departamental(id_pib)
);
