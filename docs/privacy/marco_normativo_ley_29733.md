# 5.4. Marco Normativo Aplicable — Protección de Datos y Gobierno en GCP

**Proyecto:** Optimización de Rutas Logísticas mediante Big Data y Analítica de Datos — Ransa Comercial S.A.  
**Repositorio:** `maryo2005/ransa-bigdata` (Rama base: `migracion-gcp`)  
**Responsable:** Álvaro Arroyo Terán (`alvaroarroyot`)  
**Plataforma:** Google Cloud Platform (`ransa-big-data-2026`, bucket `gs://ransa-big-data-2026-lake/`, clúster `ransa-spark`)

---

## Marco Jurídico Aplicable

1. **Normativa principal (Perú):**
   * **Ley N.° 29733**, *Ley de Protección de Datos Personales* (principios de proporcionalidad, seguridad, confidencialidad y procedimiento de disociación/anonimización del Art. 2, num. 14).
   * **Decreto Supremo N.° 016-2024-JUS**, *Reglamento de la Ley N.° 29733* (publicado el 30 de noviembre de 2024 y vigente desde el 30 de marzo de 2025, en reemplazo del D.S. N.° 003-2013-JUS).
   * **Decreto Legislativo N.° 1412**, *Ley de Gobierno Digital*, y términos de la licencia abierta **Open Data Commons Attribution License (ODC-By)** de los portales estatales (`datosabiertos.gob.pe` y `geoidep.gob.pe`).
2. **Referencia internacional complementaria (no vinculante en Perú):**
   * **Reglamento General de Protección de Datos (RGPD / GDPR)** de la Unión Europea, tomado únicamente como estándar técnico de referencia para el enfoque de *privacidad desde el diseño* (*Privacy by Design*, Art. 25) y *seguridad del tratamiento* (Art. 32).

---

## Desarrollo Estructurado

### 1. Qué problema o requisito existe
Aunque el proyecto modela el riesgo operativo por tramo vial (`AFECTACION_TRAMO`) a partir de fuentes públicas abiertas del MTC, OSITRAN e IDEP, los padrones administrativos de transporte de carga contienen atributos que permiten identificar directa o indirectamente a titulares y operadores (razón social, RUC, placa de rodaje, serie de chasis y número de motor). La **Ley N.° 29733** y el **D.S. N.° 016-2024-JUS** exigen garantizar cuatro obligaciones concretas:
* **Minimización de datos:** Conservar únicamente los campos estrictamente necesarios para la finalidad analítica.
* **Tratamiento responsable (disociación/seudonimización):** Impedir la identificación de personas naturales o titulares en las capas analíticas.
* **Confidencialidad:** Restringir el acceso a almacenamiento, cómputo y código fuente únicamente a cuentas autorizadas.
* **Seguridad de la información:** Implementar controles técnicos de autenticación, cifrado en reposo/tránsito y bloqueo de exposición pública en la nube.

### 2. Qué datos y etapas del proyecto están involucrados
* **Capa Bronze (`gs://ransa-big-data-2026-lake/bronze/`):** Archivos originales inmutables del MTC y OSITRAN (`transporte_carga/` con `1,394,094` registros, `accidentes/` con `41,833` registros, `emergencias/`, `red_vial/`, `flujo_peajes/` y `red_vial_geo/`).
* **Procesamiento 1 (Bronze → Silver, `src/silver/06_transporte_carga_bronze_to_silver.py`):** Limpieza, eliminación de campos sensibles en texto plano y aplicación de hash criptográfico antes de persistir en Parquet.
* **Capas Silver, Gold y Modelado (`silver/`, `gold/dataset_integrado_tramos_2026/`, `models/alvaro/`):** Tablas limpias, dataset integrado por tramo vial (`7,058` tramos) y scripts de entrenamiento/evaluación (`34_tune_decision_tree.py` y `35_fit_final_decision_tree_and_test.py`).
* **Infraestructura GCP y Repositorio GitHub:** Bucket de Cloud Storage, clúster efímero `ransa-spark` en Cloud Dataproc y repositorio `maryo2005/ransa-bigdata`.

### 3. Qué medida aplicamos

| Obligación normativa | Base legal / referencia | Medida técnica implementada en el proyecto |
| :--- | :--- | :--- |
| **Minimización de datos** | Principio de Proporcionalidad (Ley N.° 29733) | En el paso Bronze → Silver se suprimieron en texto plano campos innecesarios (razón social, chasis y motor). A la capa Gold solo pasan variables agregadas por `ID_TRAMO` y `RUTA_NORMALIZADA`. |
| **Tratamiento responsable** | Art. 2 num. 14 Ley N.° 29733 (Disociación / Anonimización) | Aplicación de hash criptográfico irreversible **SHA-256** sobre RUC y placa en Transporte de Carga (`06_transporte_carga_bronze_to_silver.py`) y generación de `FILA_HASH` en Accidentes OSITRAN. |
| **Confidencialidad** | Principio de Seguridad y Confidencialidad (Ley N.° 29733 / D.S. N.° 016-2024-JUS) | Control de acceso vía **Cloud IAM** mediante la cuenta de servicio dedicada `ransa-dataproc@ransa-big-data-2026.iam.gserviceaccount.com` con rol acotado `roles/storage.objectAdmin` solo al bucket del proyecto. Exclusión de llaves y datasets en `.gitignore`. |
| **Seguridad de la información** | D.S. N.° 016-2024-JUS; referencia complementaria RGPD Art. 25 y 32 | Bloqueo de acceso público (`public_access_prevention: inherited`), acceso uniforme (`uniform_bucket_level_access: true`), `soft_delete_policy` de 7 días (`604,800` s), cifrado **AES-256** en reposo y **HTTPS/TLS 1.3** en tránsito. |

### 4. Qué evidencia tenemos
* **Configuración de seguridad en GCP:** Salidas de `gcloud storage buckets list` y `gcloud storage buckets get-iam-policy` verificando `public_access_prevention: inherited`, `uniform_bucket_level_access: true` y permisos acotados para `ransa-dataproc`.
* **Trazabilidad en código y Bitácora (`0.4`):** Registro de la decisión técnica del `04/11/2026` (seudonimización `SHA-256` y supresión de razón social, chasis y motor en Silver), script `src/silver/06_transporte_carga_bronze_to_silver.py` y esquemas de Gold (`7,058` tramos sin datos personales).
* **Evidencias de privacidad en el repositorio:** Documentación normativa en `docs/privacy/marco_normativo_ley_29733.md` y capturas/verificaciones de control de acceso y esquemas en `evidence/privacy/`.

### 5. Qué limitación o riesgo permanece
* **Persistencia de datos crudos en Bronze:** La capa Bronze mantiene los CSV públicos originales sin alterar por requisito de inmutabilidad; requiere mantener estrictos los permisos de Cloud IAM para evitar accesos no autorizados.
* **Riesgo residual de reidentificación indirecta:** En departamentos o clases vehiculares con muy baja frecuencia, la combinación de atributos operativos en Silver podría reducir el anonimato estadístico si se consultara sin agregación a nivel de tramo en Gold.
* **Escalamiento futuro con datos privados de Ransa Comercial S.A.:** Al usar actualmente solo datos abiertos institucionales, no se tratan datos internos de clientes ni conductores. Si la solución pasa a producción conectándose al TMS/GPS de Ransa, será obligatorio suscribir contratos de encargo de tratamiento, gestionar consentimientos y evaluar la designación de un Oficial de Datos Personales según el **D.S. N.° 016-2024-JUS**.
