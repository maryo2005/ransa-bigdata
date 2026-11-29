# Diseño Funcional de la Interfaz Logística (`app/`)

> **Estado:** Especificación funcional para la etapa de visualización interactiva.

## 1. Objetivo
Brindar a los planificadores de transporte de **Ransa Comercial S.A.** una interfaz intuitiva para consultar corredores de la Red Vial Nacional, identificar tramos de alta exposición al riesgo y comparar rutas alternativas equilibrando distancia y seguridad operativa.

## 2. Arquitectura de Componentes (`app/`)

```text
Usuario Planificador
        ↓
   app/app.py (Streamlit UI)
   ├── components/ (Filtros O-D, KPIs, Tabla comparativa, Mapa vial)
   └── services/
       ├── bigquery_service.py  → Consulta ransa_gold_analytics en BigQuery
       └── route_service.py     → Pondera α*distancia + β*riesgo y ordena rutas
```

## 3. Funcionalidades previstas
1. **Selector de corredor (`Origen` / `Destino` / `Departamento`)** y control deslizante de prioridad logística ($\alpha$ distancia vs. $\beta$ riesgo).
2. **Tarjetas KPI:** distancia total (km), score promedio de riesgo, número de tramos críticos y ahorro de exposición frente a la ruta más corta.
3. **Tabla comparativa de alternativas:** ranking de rutas candidatas con etiqueta de ruta recomendada.
4. **Detalle de tramos críticos:** listado de segmentos `ID_TRAMO` con mayor `SCORE_RIESGO` dentro del corredor seleccionado para alertas preventivas.
