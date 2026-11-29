# Arquitectura del Pipeline Big Data – Ransa Comercial S.A.

## 1. Propósito

Este documento describe la arquitectura técnica y el flujo de procesamiento del proyecto **Big Data y Analítica de Datos para la optimización de rutas logísticas en Ransa Comercial S.A.**

La solución integra información vial, geoespacial, vehicular y logística proveniente de fuentes oficiales, la procesa mediante una arquitectura **Medallion (Bronze, Silver y Gold)** sobre Google Cloud Platform y utiliza modelos de Machine Learning para estimar el nivel de afectación de los tramos de la Red Vial Nacional.

El resultado del modelo seleccionado será utilizado posteriormente por un componente de optimización de rutas, una capa analítica en BigQuery y una interfaz final orientada al apoyo de decisiones logísticas.

---

# 2. Flujo general de la arquitectura

```text
Fuentes oficiales
      ↓
Ingesta
      ↓
GCS - Bronze
      ↓
Dataproc + PySpark
      ↓
GCS - Silver
      ↓
Calidad de datos
      ↓
Integración y enriquecimiento
      ↓
GCS - Gold
      ↓
Preparación para Machine Learning
      ↓
4 modelos predictivos
      ↓
Comparación y selección del modelo
      ↓
Score de riesgo por tramo
      ↓
Optimización de rutas
      ↓
Gold analítico final
      ↓
BigQuery
      ↓
Dashboard / Interfaz
```

---

# 3. Tecnologías principales

| Componente | Tecnología |
|---|---|
| Nube | Google Cloud Platform |
| Data Lake | Google Cloud Storage |
| Procesamiento distribuido | Google Cloud Dataproc |
| Motor de procesamiento | Apache Spark / PySpark |
| Formato analítico | Parquet + Snappy |
| Machine Learning | Spark MLlib |
| Consulta analítica | BigQuery |
| Visualización | Looker Studio / interfaz del sistema |
| Repositorio | GitHub |
| Lenguaje principal | Python |
| Control de versiones | Git |

Infraestructura principal:

```text
Proyecto GCP:
ransa-big-data-2026

Región:
southamerica-west1

Data Lake:
gs://ransa-big-data-2026-lake/
```

---

# 4. Fuentes oficiales

La arquitectura integra seis fuentes principales provenientes de organismos públicos.

| Fuente | Organismo | Propósito |
|---|---|---|
| Emergencias viales | MTC | Construcción de la variable objetivo |
| Red Vial Nacional | MTC | Información estructural de carreteras |
| Flujo vehicular en peajes | MTC | Intensidad y composición del tránsito |
| Accidentes en carreteras | OSITRAN | Historial de siniestralidad |
| Transporte de carga | MTC | Características de la flota de carga |
| Red Vial Geoespacial | MTC / IDEP | Información espacial de los tramos |

Estas fuentes constituyen la entrada del pipeline.

---

# 5. Ingesta

La etapa de ingesta obtiene o recibe los archivos originales de las fuentes y realiza validaciones básicas antes de almacenarlos en el Data Lake.

Flujo:

```text
Fuentes oficiales
      ↓
Python / carga controlada
      ↓
Validaciones básicas
      ↓
Google Cloud Storage
```

Las validaciones iniciales pueden incluir:

- existencia del archivo;
- formato esperado;
- nombre y origen;
- tamaño;
- checksum cuando corresponda;
- control básico de integridad.

Los archivos originales se almacenan en la capa Bronze.

---

# 6. Capa Bronze

## 6.1 Objetivo

Bronze conserva los datos originales con mínima transformación para mantener trazabilidad respecto a la fuente.

Ruta principal:

```text
gs://ransa-big-data-2026-lake/bronze/
```

Estructura lógica:

```text
bronze/
├── emergencias/
├── red_vial/
├── flujo_peajes/
├── accidentes/
├── transporte_carga/
└── red_vial_geo/
```

El volumen total de la capa Bronze se encuentra aproximadamente en:

```text
330 MiB
```

Los datos de esta capa no se consideran todavía aptos para análisis o modelado.

---

# 7. Procesamiento Bronze → Silver

El procesamiento se ejecuta con **PySpark sobre Google Cloud Dataproc**.

Los scripts se encuentran en:

```text
src/silver/
```

Scripts implementados:

```text
01_emergencias_bronze_to_silver.py
02_red_vial_bronze_to_silver.py
03_accidentes_bronze_to_silver.py
04_flujo_peajes_bronze_to_silver.py
05_red_vial_geo_bronze_to_silver.py
06_transporte_carga_bronze_to_silver.py
```

Entre las transformaciones realizadas se encuentran:

- normalización de nombres de columnas;
- estandarización de tipos de datos;
- limpieza de valores;
- tratamiento de fechas;
- manejo de valores nulos;
- corrección de información geográfica;
- validaciones específicas por fuente;
- anonimización de información sensible;
- conversión a Parquet;
- compresión Snappy.

---

# 8. Capa Silver

## 8.1 Objetivo

Silver almacena información limpia y normalizada que puede ser utilizada para análisis, control de calidad e integración.

Ruta:

```text
gs://ransa-big-data-2026-lake/silver/
```

Estructura:

```text
silver/
├── emergencias/
├── red_vial/
├── accidentes/
├── flujo_peajes/
├── red_vial_geo/
└── transporte_carga/
```

Los datasets Silver se encuentran almacenados en:

```text
Parquet + Snappy
```

---

# 9. Calidad de datos

## 9.1 Implementación

Los perfiles y controles de calidad se encuentran en:

```text
src/quality/
```

Scripts:

```text
01_profile_emergencias.py
02_profile_red_vial.py
03_profile_accidentes.py
04_profile_flujo_peajes.py
05_profile_red_vial_geo.py
06_profile_transporte_carga.py
07_quality_summary.py
```

Los primeros seis scripts analizan individualmente cada fuente Silver.

El script:

```text
07_quality_summary.py
```

consolida las métricas de las seis fuentes y genera resultados reproducibles.

---

## 9.2 Métricas consolidadas

El resumen generado se conserva en:

```text
evidence/quality/quality_summary.csv
```

Resultado actual:

| Dataset | Registros Silver | Columnas | Duplicados exactos | Valores nulos | Columnas con nulos | Cantidad de flags |
|---|---:|---:|---:|---:|---:|---:|
| Emergencias | 1,362 | 28 | 0 | 122 | 1 | 2 |
| Red Vial | 34,761 | 30 | 0 | 19,350 | 2 | 3 |
| Accidentes | 41,833 | 32 | 3,488 | 41,171 | 4 | 4 |
| Flujo Peajes | 11,532 | 38 | 0 | 34,592 | 3 | 5 |
| Red Vial Geo | 7,058 | 26 | 0 | 7,058 | 1 | 4 |
| Transporte Carga | 1,394,094 | 33 | 0 | 821,701 | 8 | 6 |

Los valores nulos no se interpretan automáticamente como errores. Su significado depende de la naturaleza y cobertura de cada fuente.

Por ejemplo, la ausencia de información en determinadas fuentes puede indicar que un tramo o ruta no dispone de cobertura en ese dataset.

En Accidentes se conservaron registros repetidos cuando estos podían representar eventos válidos y no simples errores de duplicación.

---

## 9.3 Salidas de Quality

El script consolidado genera resultados en CSV y Parquet para permitir tanto revisión humana como procesamiento posterior.

Conceptualmente:

```text
Silver
   ↓
Perfiles individuales
   ↓
Reglas y flags de calidad
   ↓
07_quality_summary.py
   ↓
Resumen consolidado
```

La evidencia ligera se conserva en GitHub:

```text
evidence/quality/
```

Los resultados de mayor tamaño permanecen en Google Cloud Storage.

---

# 10. Zona de registros rechazados

La arquitectura contempla una zona para registros que no cumplan reglas críticas de calidad.

Conceptualmente:

```text
Silver válido
      ↓
Continúa al procesamiento

Registro inválido
      ↓
Zona de cuarentena / rejected
```

Esta zona permite conservar trazabilidad y evitar que datos descartados se mezclen con información validada.

> Nota: antes del cierre final del proyecto debe verificarse que esta parte de la arquitectura refleje exactamente la implementación realizada en GCS. Si no se utilizó una cuarentena física, este apartado deberá actualizarse para representar el mecanismo real aplicado.

---

# 11. Integración y construcción Gold

Una vez validados los Silver, Dataproc realiza la integración de las fuentes.

Entre las principales operaciones se encuentran:

- joins entre fuentes;
- normalización de identificadores de ruta;
- asociación espacial y lógica de eventos;
- agregaciones históricas;
- ingeniería de variables;
- construcción de la variable objetivo;
- creación del maestro de tramos.

Los scripts se encuentran en:

```text
src/gold/
```

---

# 12. Maestro de tramos

El componente principal de integración es:

```text
master_tramos_2024
```

Resultado:

```text
7,058 tramos únicos
```

Este maestro permite relacionar las diferentes fuentes mediante una unidad común de análisis.

La unidad principal del proyecto es:

```text
ID_TRAMO
```

---

# 13. Variable objetivo

La variable utilizada para el entrenamiento es:

```text
AFECTACION_TRAMO
```

Interpretación:

```text
0 = no se registró afectación en el tramo
1 = se registró afectación en el tramo
```

La variable objetivo se construye utilizando las emergencias observadas durante 2026.

Distribución actual:

```text
Clase 0 = 6,332 tramos
Clase 1 =   726 tramos
----------------------
Total   = 7,058 tramos
```

Proporción positiva aproximada:

```text
10.28 %
```

Esto evidencia un problema de clasificación desbalanceada.

---

# 14. Features históricas

Los datasets Gold incluyen características históricas construidas a partir de las fuentes Silver.

Entre ellas:

```text
accidentes_features_ruta_hist_2025/
flujo_features_ruta_hist_2025/
carga_features_departamento_2025/
```

La construcción de predictores utiliza información anterior o igual a 2025 para evitar fuga temporal respecto a la variable objetivo observada en 2026.

---

# 15. Gold integrado

El dataset analítico principal es:

```text
gs://ransa-big-data-2026-lake/gold/dataset_integrado_tramos_2026/
```

Estado actual:

```text
7,058 registros
88 columnas
7,058 ID_TRAMO únicos
0 ID_TRAMO duplicados
```

Este dataset integra información vial, accidentes, flujo, carga, atributos geográficos y la variable objetivo.

---

# 16. Preparación de Machine Learning

La preparación para los modelos se realiza después de Gold.

Flujo:

```text
Gold integrado
      ↓
Dataset base
      ↓
Split por rutas
      ↓
EDA
      ↓
Auditoría de variables
      ↓
Selección de features
      ↓
Preprocesamiento
      ↓
FIT / VALIDATION / TEST
```

Los scripts se encuentran en:

```text
src/modeling/
```

---

# 17. Prevención de fuga de información

Para evitar que tramos pertenecientes a una misma ruta aparezcan simultáneamente en entrenamiento y evaluación, el split se realiza por:

```text
RUTA_JOIN
```

La partición definitiva es:

| Partición | Tramos | Rutas | Positivos |
|---|---:|---:|---:|
| FIT | 4,501 | 102 | 465 |
| VALIDATION | 1,126 | 26 | 116 |
| TEST | 1,431 | 32 | 145 |

Total:

```text
7,058 tramos
160 rutas
```

No existen rutas compartidas entre FIT, VALIDATION y TEST.

---

# 18. Features utilizadas

Después de la preparación se obtuvo un vector final de:

```text
38 features
```

Los predictores incluyen información relacionada con:

- longitud del tramo;
- número de carriles;
- concesión;
- superficie;
- estado de la vía;
- clasificación del eje;
- accidentes históricos;
- afectados por accidente;
- vehículos involucrados;
- flujo vehicular;
- tránsito pesado;
- peajes;
- transporte de carga.

Identificadores como:

```text
ID_TRAMO
RUTA_JOIN
```

se utilizan para trazabilidad o agrupación, pero no como predictores directos.

---

# 19. Modelos predictivos

Todos los integrantes trabajan con:

- el mismo Gold;
- las mismas features;
- las mismas particiones;
- la misma variable objetivo;
- la misma metodología de evaluación.

Modelos:

| Modelo | Responsable |
|---|---|
| Logistic Regression | Maryory |
| Random Forest | Lorena |
| Gradient-Boosted Trees | Kiara |
| Decision Tree | Álvaro |

Flujo metodológico:

```text
FIT
 ↓
Tuning
 ↓
VALIDATION
 ↓
Selección de hiperparámetros
 ↓
TRAIN completo
 ↓
TEST una sola vez
```

TEST no debe utilizarse durante tuning.

---

# 20. Métricas de evaluación

Debido al desbalance de clases, la métrica principal es:

```text
PR-AUC
```

También se utilizan:

- ROC-AUC;
- Precision;
- Recall;
- F1-score;
- Accuracy;
- matriz de confusión.

La Accuracy no se utiliza de forma aislada debido a que un clasificador que predijera únicamente la clase mayoritaria podría obtener una Accuracy elevada sin detectar tramos afectados.

---

# 21. Comparación de modelos

> Estado: pendiente de cierre.

Una vez terminados los cuatro modelos se consolidarán sus resultados en una tabla común.

Salida prevista:

```text
evidence/modeling/model_comparison.csv
```

Ejemplo:

```text
Modelo
PR-AUC
ROC-AUC
Precision
Recall
F1
Accuracy
```

La comparación servirá para seleccionar el modelo con mejor capacidad de generalización.

---

# 22. Modelo ganador

> Estado: pendiente.

Después de comparar los cuatro modelos se seleccionará uno como modelo final del sistema.

Este modelo será utilizado para generar un:

```text
SCORE_RIESGO
```

por tramo.

Debido al uso de pesos de clase en algunos modelos, el score no debe interpretarse automáticamente como una probabilidad calibrada salvo que se realice posteriormente un proceso explícito de calibración.

---

# 23. Score de riesgo por tramo

> Estado: pendiente.

El modelo ganador será aplicado sobre los tramos para producir una salida similar a:

```text
ID_TRAMO
RUTA
LONGITUD_KM
SCORE_RIESGO
NIVEL_RIESGO
PREDICCION
```

Este resultado constituirá una de las entradas del optimizador.

---

# 24. Optimización logística

> Estado: pendiente.

El objetivo de esta etapa será combinar:

```text
distancia
+
riesgo estimado
```

para evaluar alternativas de ruta.

Una formulación inicial es:

```text
CostoTramo =
α × distancia_normalizada
+
β × riesgo_normalizado
```

donde:

```text
α = importancia de la distancia
β = importancia del riesgo
```

El sistema buscará recomendar rutas con menor exposición histórica y estimada a factores de afectación vial sin ignorar completamente la eficiencia en distancia.

---

# 25. Gold analítico final

> Estado: pendiente.

Después de generar riesgo y recomendaciones se construirán productos Gold orientados al consumo.

Ejemplo:

```text
gold/
├── tramos_riesgo/
├── rutas_recomendadas/
└── resumen_rutas/
```

Una tabla de rutas recomendadas podría contener:

```text
ORIGEN
DESTINO
RUTA
DISTANCIA_KM
RIESGO_PROMEDIO
RIESGO_MAXIMO
COSTO_RUTA
RANKING
RECOMENDADA
```

---

# 26. BigQuery

> Estado: pendiente.

Según la arquitectura definida, BigQuery funcionará como capa analítica serverless para consumo de los resultados Gold.

Flujo:

```text
Gold
 ↓
BigQuery
 ↓
Modelo analítico
 ↓
Consultas
 ↓
Dashboard / interfaz
```

Se plantea un modelo analítico alrededor de una tabla de hechos similar a:

```text
hecho_riesgo_tramo
```

acompañada de dimensiones asociadas a:

- tramo/ruta;
- ubicación;
- características viales;
- contexto analítico o temporal.

El diseño definitivo de las cuatro dimensiones deberá documentarse cuando se implemente BigQuery.

---

# 27. Looker Studio / Dashboard

> Estado: pendiente.

La arquitectura inicial contempla Looker Studio como una capa de visualización analítica.

El dashboard podrá mostrar entre tres y cinco indicadores principales relacionados con:

- riesgo estimado;
- tramos críticos;
- rutas evaluadas;
- distancia;
- afectación;
- recomendación logística.

Esta capa puede mantenerse como dashboard analítico incluso si posteriormente se desarrolla una interfaz propia para el sistema.

---

# 28. Interfaz final

> Estado: pendiente.

La interfaz será la capa visible del sistema.

El usuario podrá consultar:

- origen;
- destino;
- ruta recomendada;
- alternativas;
- distancia;
- nivel de riesgo;
- tramos críticos;
- métricas relevantes;
- visualización geográfica.

El flujo final esperado será:

```text
Usuario
   ↓
Interfaz
   ↓
BigQuery
   ↓
Resultados Gold
```

---

# 29. Rendimiento

El proyecto incluye pruebas destinadas a justificar decisiones de almacenamiento y procesamiento.

Entre ellas se encuentra el benchmark:

```text
CSV vs Parquet
```

El objetivo es demostrar las ventajas de utilizar formatos columnares para cargas analíticas con Spark.

El código debe mantenerse en:

```text
src/performance/
```

y los resultados en:

```text
evidence/performance/
```

---

# 30. Escalabilidad

Se ejecutan pruebas controladas con diferentes volúmenes de datos:

```text
1X
10X
100X
```

Los scripts se encuentran en:

```text
src/scalability/
```

y las evidencias en:

```text
evidence/scalability/
```

Estas pruebas sirven para analizar cómo varía el tiempo de ejecución y el consumo de recursos al aumentar el volumen procesado.

Las réplicas utilizadas para las pruebas de escalabilidad no representan nuevos datos de negocio y no deben utilizarse para entrenamiento del modelo.

---

# 31. Seguridad y gobierno

La arquitectura contempla:

- IAM con principio de mínimo privilegio;
- cuentas de servicio;
- separación de permisos;
- control de acceso a buckets;
- repositorio GitHub;
- datos pesados almacenados fuera del repositorio;
- anonimización de identificadores sensibles;
- cifrado proporcionado por Google Cloud Storage;
- control y trazabilidad mediante Git.

Los integrantes reciben únicamente los permisos necesarios para:

- ejecutar jobs de Dataproc;
- consultar logs;
- leer y escribir objetos autorizados;
- utilizar la cuenta de servicio correspondiente.

Los datasets completos y modelos binarios permanecen en GCS.

GitHub almacena principalmente:

```text
código
documentación
consultas
configuración no sensible
evidencias ligeras
```

---

# 32. Organización entre GitHub y GCS

## GitHub

```text
src/
docs/
evidence/
sql/
tests/
README.md
requirements.txt
```

## Google Cloud Storage

```text
bronze/
silver/
gold/
models/
predictions/
quality/
```

Esta separación evita almacenar datasets pesados dentro del repositorio.

---

# 33. Estado actual del pipeline

| Etapa | Estado |
|---|---|
| Fuentes identificadas | ✅ Completado |
| Ingesta | ✅ Completado |
| Bronze | ✅ Completado |
| Bronze → Silver | ✅ Completado |
| Silver | ✅ Completado |
| Calidad individual | ✅ Completado |
| Quality Summary consolidado | ✅ Completado |
| Gold | ✅ Completado |
| Dataset integrado | ✅ Completado |
| Preparación ML | ✅ Completado |
| FIT / VALIDATION / TEST | ✅ Completado |
| Logistic Regression | ✅ Completado |
| Random Forest | ✅ Integrado |
| GBT | ✅ Integrado |
| Decision Tree | ✅ Integrado |
| Performance | ✅ Trabajo integrado |
| Scalability | ✅ Trabajo integrado |
| Comparación final de modelos | ⏳ Pendiente |
| Selección del modelo ganador | ⏳ Pendiente |
| Scoring de todos los tramos | ⏳ Pendiente |
| Optimizador de rutas | ⏳ Pendiente |
| Gold analítico final | ⏳ Pendiente |
| BigQuery | ⏳ Pendiente |
| Vistas SQL | ⏳ Pendiente |
| Looker Studio | ⏳ Pendiente |
| Interfaz final | ⏳ Pendiente |
| Validación extremo a extremo | ⏳ Pendiente |

---

# 34. Arquitectura objetivo final

```text
┌─────────────────────────────┐
│     Fuentes oficiales       │
│   MTC / OSITRAN / IDEP      │
└──────────────┬──────────────┘
               ↓
┌─────────────────────────────┐
│          Ingesta            │
└──────────────┬──────────────┘
               ↓
┌─────────────────────────────┐
│        GCS - Bronze         │
└──────────────┬──────────────┘
               ↓
┌─────────────────────────────┐
│     Dataproc + PySpark      │
│     Limpieza / Quality      │
└──────────────┬──────────────┘
               ↓
┌─────────────────────────────┐
│        GCS - Silver         │
└──────────────┬──────────────┘
               ↓
┌─────────────────────────────┐
│ Integración / Enriquecimiento│
└──────────────┬──────────────┘
               ↓
┌─────────────────────────────┐
│         GCS - Gold          │
│ 7,058 tramos / 88 columnas │
└──────────────┬──────────────┘
               ↓
┌─────────────────────────────┐
│       Spark MLlib           │
│ Logistic / RF / GBT / DT    │
└──────────────┬──────────────┘
               ↓
┌─────────────────────────────┐
│ Comparación de los modelos  │
└──────────────┬──────────────┘
               ↓
┌─────────────────────────────┐
│       Modelo ganador        │
└──────────────┬──────────────┘
               ↓
┌─────────────────────────────┐
│    Score riesgo/tramo       │
└──────────────┬──────────────┘
               ↓
┌─────────────────────────────┐
│   Optimización de rutas     │
│    Riesgo + Distancia       │
└──────────────┬──────────────┘
               ↓
┌─────────────────────────────┐
│      Gold analítico         │
└──────────────┬──────────────┘
               ↓
┌─────────────────────────────┐
│          BigQuery           │
└──────────────┬──────────────┘
               ↓
┌─────────────────────────────┐
│ Dashboard / Sistema final   │
└─────────────────────────────┘
```

---

# 35. Objetivo final del sistema

La solución busca:

> Recomendar rutas de la Red Vial Nacional con menor exposición histórica y estimada a factores de afectación vial, utilizando procesamiento distribuido, Machine Learning y criterios de optimización logística.

El sistema no pretende reemplazar herramientas de navegación en tiempo real.

Su función es proporcionar una capa analítica de apoyo a decisiones logísticas basada en información histórica y estimaciones generadas por el modelo.

