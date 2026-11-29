# Seguridad y control de acceso

## 1. Objetivo

Este documento describe los mecanismos de seguridad implementados en la plataforma Big Data del proyecto Ransa, incluyendo control de acceso, protección de los buckets, uso de cuentas de servicio, cifrado, manejo de credenciales y trazabilidad de operaciones.

La implementación de seguridad busca aplicar el principio de mínimo privilegio y evitar la exposición no autorizada de datos y recursos de Google Cloud Platform.

---

## 2. Recursos protegidos

La plataforma utiliza los siguientes recursos principales:

```text
Proyecto GCP:
ransa-big-data-2026

Región:
southamerica-west1

Data Lake:
gs://ransa-big-data-2026-lake/

Cuenta de servicio Dataproc:
ransa-dataproc@ransa-big-data-2026.iam.gserviceaccount.com
```

Además, Dataproc utiliza dos buckets auxiliares:

```text
dataproc-staging-southamerica-west1-162487790996-yo1gmaef

dataproc-temp-southamerica-west1-162487790996-jlf7fxv3
```

El primero se utiliza para artefactos de staging y ejecución de jobs, mientras que el segundo almacena información temporal asociada a Dataproc y Spark.

---

# 3. Control de acceso mediante IAM

El acceso a los recursos se administra mediante Google Cloud IAM.

No se utilizan permisos públicos sobre los datasets del proyecto.

Los integrantes reciben únicamente los roles necesarios para ejecutar sus actividades.

## Roles de trabajo

| Rol | Propósito |
|---|---|
| `roles/dataproc.editor` | Ejecutar, consultar y administrar trabajos de Dataproc dentro del alcance asignado |
| `roles/logging.viewer` | Consultar logs generados por los servicios |
| `roles/monitoring.viewer` | Consultar métricas operativas |
| `roles/iam.serviceAccountUser` | Utilizar la cuenta de servicio autorizada |
| `roles/storage.objectUser` | Leer y escribir objetos en el Data Lake |
| `roles/storage.objectViewer` | Consultar objetos en buckets auxiliares |

Los permisos fueron asignados a usuarios específicos y no mediante miembros públicos.

---

# 4. Acceso al Data Lake

El Data Lake principal es:

```text
gs://ransa-big-data-2026-lake/
```

Los integrantes autorizados cuentan con:

```text
roles/storage.objectUser
```

Este rol permite trabajar con los objetos necesarios para las etapas:

```text
Bronze
Silver
Gold
Modelos
Predicciones
Evidencias
```

La cuenta de servicio de Dataproc dispone de permisos suficientes para leer y escribir los objetos requeridos durante el procesamiento distribuido.

---

# 5. Uniform Bucket-Level Access

El bucket principal tiene habilitado:

```text
uniform_bucket_level_access: true
```

Esto permite centralizar el control de acceso mediante IAM y evita depender de ACL individuales sobre archivos u objetos.

Estado verificado:

```text
ransa-big-data-2026-lake
→ Uniform Bucket-Level Access: TRUE
```

Los buckets auxiliares de Dataproc conservan actualmente su configuración operativa original y no se modificó su modelo de ACL para evitar afectar el funcionamiento de los jobs existentes.

---

# 6. Prevención de acceso público

Se verificó que ninguno de los buckets utilizados en el proyecto tenga miembros:

```text
allUsers
allAuthenticatedUsers
```

Además, se habilitó explícitamente:

```text
Public Access Prevention
```

en los tres buckets:

```text
ransa-big-data-2026-lake
dataproc-staging-southamerica-west1-162487790996-yo1gmaef
dataproc-temp-southamerica-west1-162487790996-jlf7fxv3
```

El estado final verificado fue:

```text
public_access_prevention: enforced
```

Esto reduce el riesgo de exposición accidental de información mediante permisos públicos.

---

# 7. Cuenta de servicio de Dataproc

Los trabajos de procesamiento utilizan la cuenta de servicio:

```text
ransa-dataproc@ransa-big-data-2026.iam.gserviceaccount.com
```

A nivel del proyecto, esta cuenta dispone del rol:

```text
roles/dataproc.worker
```

Los integrantes autorizados pueden actuar con esta cuenta mediante:

```text
roles/iam.serviceAccountUser
```

La asignación se realizó sobre usuarios específicos.

La cuenta de servicio permite separar la identidad utilizada por los procesos automáticos de las cuentas personales de los integrantes.

---

# 8. Manejo de claves y credenciales

Se verificaron las claves asociadas a la cuenta de servicio.

El resultado mostró únicamente claves:

```text
KEY_TYPE: SYSTEM_MANAGED
KEY_ORIGIN: GOOGLE_PROVIDED
```

No se encontraron claves:

```text
USER_MANAGED
```

Por lo tanto, el proyecto no depende de archivos JSON con claves privadas descargables para ejecutar Dataproc.

Tampoco se almacenan claves privadas, archivos `.pem`, `.key`, credenciales o secretos dentro del repositorio GitHub.

---

# 9. Protección del repositorio

El archivo `.gitignore` excluye archivos sensibles y artefactos que no deben formar parte del control de versiones.

Entre ellos:

```text
.env
.env.*
*.pem
*.key
*.parquet
*.zip
*.tar
*.tar.gz
```

También se realizó una búsqueda sobre el repositorio para detectar patrones asociados a:

```text
BEGIN PRIVATE KEY
private_key
client_secret
service_account
client_email
```

La revisión no encontró credenciales almacenadas en los archivos versionados.

---

# 10. Cifrado en reposo

Se verificó la configuración de claves KMS de los tres buckets.

El resultado fue:

```text
default_kms_key: null
```

Esto indica que no se configuró una clave CMEK propia.

Los buckets utilizan el esquema estándar de cifrado administrado por Google Cloud.

Por lo tanto:

```text
Cifrado en reposo:
Google-managed encryption keys

CMEK propia:
No configurada
```

No se implementó administración personalizada de claves mediante Cloud KMS debido a que no constituye un requisito específico del proyecto.

---

# 11. Cifrado en tránsito

Las comunicaciones con los servicios de Google Cloud se realizan utilizando los mecanismos seguros proporcionados por la plataforma.

Esto incluye las conexiones realizadas mediante:

```text
gcloud
Google Cloud APIs
Cloud Storage
Dataproc
Logging
Monitoring
```

La arquitectura no expone servicios propios sin cifrado para transferir los datasets utilizados en el pipeline.

---

# 12. Protección de datos sensibles

Durante la transformación del dataset de transporte de carga se aplicaron medidas para evitar utilizar identificadores sensibles que no eran necesarios para el análisis.

Se eliminaron o anonimizaron campos relacionados con:

```text
RUC
placa
razón social
chasis
motor
```

Cuando fue necesario conservar identificadores para trazabilidad, se utilizaron representaciones hash mediante SHA-256.

Los datasets Silver y Gold utilizados para analítica no conservan directamente estos identificadores sensibles.

---

# 13. Cloud Logging y trazabilidad

La plataforma utiliza Cloud Logging y Cloud Audit Logs para registrar operaciones administrativas y de infraestructura.

Durante la verificación se observaron eventos como:

```text
storage.buckets.update
google.cloud.dataproc.v1.ClusterController.CreateCluster
iam.serviceAccounts.actAs
v1.compute.instanceGroups.addInstances
```

Los registros permiten identificar información como:

```text
fecha y hora
usuario o cuenta de servicio
operación ejecutada
recurso afectado
```

Esto proporciona trazabilidad sobre cambios realizados en la infraestructura.

---

# 14. Cloud Monitoring

Los integrantes disponen de:

```text
roles/monitoring.viewer
```

para consultar información de rendimiento y estado de los recursos sin necesidad de proporcionar permisos administrativos adicionales.

Monitoring también sirve como apoyo para las pruebas de rendimiento y escalabilidad realizadas en el proyecto.

---

# 15. Separación entre GitHub y Google Cloud Storage

El proyecto separa el código y documentación de los datos operativos.

## GitHub

Almacena principalmente:

```text
código fuente
documentación
scripts SQL
evidencias ligeras
configuración no sensible
```

## Google Cloud Storage

Almacena:

```text
Bronze
Silver
Gold
Parquet
modelos Spark
predicciones
resultados de procesamiento
```

Esta separación evita subir datasets completos o modelos pesados al repositorio.

---

# 16. Evidencias

Las verificaciones técnicas se conservan en:

```text
evidence/security/
```

Archivos principales:

```text
audit_logs_sample.txt
bucket_security.txt
iam_bucket.txt
iam_project_team.txt
public_access_check.txt
service_account_iam.txt
service_account_keys.txt
```

Estas evidencias permiten reproducir y demostrar la configuración de seguridad aplicada durante el proyecto.

---

# 17. Resumen de controles implementados

| Control | Estado |
|---|---|
| IAM por usuario | Implementado |
| Principio de mínimo privilegio | Implementado |
| Cuenta de servicio dedicada | Implementado |
| Public Access Prevention | Implementado |
| Ausencia de `allUsers` | Verificado |
| Ausencia de `allAuthenticatedUsers` | Verificado |
| Uniform Bucket-Level Access en Data Lake | Implementado |
| Cifrado en reposo | Implementado mediante claves administradas por Google |
| CMEK propia | No utilizada |
| Claves manuales de Service Account | No existen |
| Protección de secretos en GitHub | Verificada |
| Anonimización de datos sensibles | Implementada |
| Cloud Audit Logs | Verificado |
| Logging | Implementado |
| Monitoring | Implementado |

---

# 18. Conclusión

La plataforma aplica controles de seguridad orientados a restringir el acceso a los datos y servicios únicamente a identidades autorizadas.

La combinación de IAM, cuentas de servicio, bloqueo de acceso público, cifrado administrado por Google, protección de credenciales, anonimización de información sensible y trazabilidad mediante logs proporciona una base de seguridad adecuada para el alcance académico y técnico del proyecto.

No se implementaron mecanismos avanzados como CMEK propia debido a que no son un requisito funcional del sistema actual.