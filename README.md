# Examen Final – Big Data (UDLA)
## Monitoreo y Análisis de Calidad del Aire en Ciudades de Chile con Kafka, Spark, Docker y Looker Studio

**Integrantes:**
- Maria Amaya
- Sebastián Briones

**Repositorio Fork:** `https://github.com/SeBrNo/Hadoop`  
**Dashboard Público (Google Looker Studio):** [Ver Dashboard de Calidad del Aire](https://datastudio.google.com/s/lFJS2qJdFqM)  
**Informe Técnico (PDF):** [`docs/Informe_Tecnico.pdf`](docs/Informe_Tecnico.pdf)

---

## 1. Descripción del Proyecto y API Seleccionada

Este prototipo funcional de Big Data implementa un flujo completo e integrado desde la ingesta de datos ambientales en tiempo real/lote hasta su visualización ejecutiva:

```text
Open-Meteo Air Quality API ──▶ Productor Kafka (Python) ──▶ Tópico Kafka (air-quality-events)
                                                                       │
Google Looker Studio ◀── Google Sheets (API) ◀── JSON Persistente ◀── Apache Spark (PySpark)
```

- **API Externa:** [Open-Meteo Air Quality API](https://air-quality-api.open-meteo.com/v1/air-quality) (sin requerimiento de API Key).
- **Cobertura Geográfica:** 5 ciudades chilenas estratégicas (`Santiago`, `Valparaíso`, `Concepción`, `Temuco`, `Antofagasta`), consultando variables horarias de material particulado ($PM_{2.5}$, $PM_{10}$), índice europeo de calidad del aire (`european_aqi`), $NO_2$, $O_3$ y $CO$.
- **Pertinencia:** Permite evaluar la exposición urbana a material particulado fino y grueso en zonas con distinta matriz climática y de emisiones, contrastando con los límites guía de la Organización Mundial de la Salud (OMS: $PM_{2.5} > 15\ \mu g/m^3$, $PM_{10} > 45\ \mu g/m^3$).

---

## 2. Estructura del Proyecto en el Repositorio

```text
Hadoop/
├── docker-compose.yml                         # Infraestructura base (fork juliopez/Hadoop)
├── docker-compose.override.yml                # Extensión: ADV_HOST Kafka + volumen persistente Spark
├── docs/
│   └── Informe_Tecnico.pdf                    # Memoria técnica de ingeniería (máx. 8 páginas)
└── proyecto_examen/
    ├── requirements.txt                       # Dependencias Python (requests, kafka-python, gspread)
    ├── run_pipeline.sh                        # Script orquestador de ejecución completa
    ├── producer/
    │   └── air_quality_producer.py            # Productor Kafka que consulta Open-Meteo API
    ├── spark/
    │   └── process_air_quality.py             # Consumidor Spark + cálculo de 3 indicadores + JSON
    ├── automation/
    │   └── json_to_sheets.py                  # Transferencia automatizada JSON -> Google Sheets
    └── sample_output/                         # Archivos JSON de ejemplo generados por Spark
        ├── indicador_1_resumen_ciudades.json
        ├── indicador_2_excedencia_oms.json
        └── indicador_3_ratio_horario.json
```

---

## 3. Despliegue de Infraestructura en AWS EC2 (Docker)

La infraestructura se despliega en una instancia **AWS EC2 Ubuntu** (`7.7 GiB RAM`, `58 GB` almacenamiento) utilizando Docker y Docker Compose v5:

1. **Clonar el repositorio y levantar los servicios requeridos (`zookeeper`, `kafka`, `spark-master`, `spark-worker`):**
   ```bash
   git clone https://github.com/SeBrNo/Hadoop.git
   cd Hadoop
   mkdir -p proyecto_examen/output
   docker compose up -d zookeeper kafka spark-master spark-worker
   ```

2. **Verificar estado de los contenedores:**
   ```bash
   docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
   ```

3. **Instalar dependencias Python en entorno virtual:**
   ```bash
   python3 -m venv ~/venv
   ~/venv/bin/pip install -r proyecto_examen/requirements.txt
   ```

---

## 4. Ejecución del Flujo de Datos

### Paso 1: Ingesta desde API hacia Kafka
```bash
~/venv/bin/python proyecto_examen/producer/air_quality_producer.py \
  --bootstrap-servers 172.27.1.16:9092 \
  --topic air-quality-events
```
Publica 360 mensajes JSON (72 mediciones horarias por cada una de las 5 ciudades) en el tópico `air-quality-events`.

### Paso 2: Procesamiento y Cálculo de Indicadores en Apache Spark
```bash
docker exec spark-master /spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
  /opt/proyecto_examen/spark/process_air_quality.py
```

**Indicadores calculados en Spark:**
1. **Perfil de Calidad del Aire por Ciudad (`indicador_1_resumen_ciudades`):** Promedio, máximo y mínimo de $PM_{2.5}$ y $PM_{10}$, promedio de `european_aqi` y $NO_2$, y clasificación OMS (`Bueno`, `Moderado`, `Dañino / Alerta`).
2. **Tasa de Excedencia de Norma OMS (`indicador_2_excedencia_oms`):** Porcentaje de horas sobre umbral OMS ($PM_{2.5} > 15\ \mu g/m^3$ o $PM_{10} > 45\ \mu g/m^3$) y nivel de riesgo territorial (`Bajo`, `Medio`, `Alto`).
3. **Ratio $PM_{2.5}/PM_{10}$ por Ciudad y Bloque Horario (`indicador_3_ratio_horario`):** Proporción de material particulado fino respecto al grueso en bloques `Mañana (06-11)`, `Tarde (12-18)` y `Noche (19-05)`.

---

## 5. Persistencia JSON en Docker y Recuperación

Mediante `docker-compose.override.yml`, el directorio local `./proyecto_examen` se monta en `/opt/proyecto_examen` dentro de `spark-master` y `spark-worker`.  
Spark persiste los resultados en formato JSON Lines en:
- `proyecto_examen/output/indicador_1_resumen_ciudades/part-*.json`
- `proyecto_examen/output/indicador_2_excedencia_oms/part-*.json`
- `proyecto_examen/output/indicador_3_ratio_horario/part-*.json`

Al detener los contenedores (`docker compose stop`), los archivos JSON permanecen intactos en el host EC2 y pueden inspeccionarse o extraerse directamente con `cat` o `scp`.

---

## 6. Automatización hacia Google Sheets y Looker Studio

El script `proyecto_examen/automation/json_to_sheets.py` lee automáticamente los archivos `part-*.json` desde el volumen persistente y actualiza las 3 pestañas (`Resumen_Ciudades`, `Excedencia_OMS`, `Perfil_Horario`) en Google Sheets mediante una **Service Account** (`credentials.json` excluido de Git vía `.gitignore`):

```bash
export SPREADSHEET_ID="1bG5nndEgsgjCElvX9iGs5HDkl1Eqta9enNpZVP-LldY"
~/venv/bin/python proyecto_examen/automation/json_to_sheets.py \
  --credentials proyecto_examen/automation/credentials.json \
  --spreadsheet-id "$SPREADSHEET_ID"
```

También es posible ejecutar todo el flujo en un solo paso con `./proyecto_examen/run_pipeline.sh`.

---

## 7. Validación de Resultados (Trazabilidad)

| Ciudad | Lecturas | Prom. $PM_{2.5}$ ($\mu g/m^3$) | Prom. $PM_{10}$ ($\mu g/m^3$) | Excedencia OMS (%) | Nivel de Riesgo |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Santiago** | 72 | 22.88 | 25.52 | 95.83% | Alto |
| **Valparaíso** | 72 | 14.15 | 17.28 | 40.28% | Medio |
| **Antofagasta** | 72 | 9.72 | 15.58 | 0.00% | Bajo |
| **Concepción** | 72 | 5.02 | 6.74 | 0.00% | Bajo |
| **Temuco** | 72 | 4.73 | 5.96 | 0.00% | Bajo |

*(Valores verificados de manera consistente entre salida de consola Spark, archivos JSON en Docker, Google Sheets y el dashboard en Looker Studio).*

---

## 8. Gráficos del Dashboard (Looker Studio) e Interpretación

### Gráfico 1 (Barras Horizontales): Promedio de $PM_{2.5}$ y $PM_{10}$ por Ciudad (Indicador 1)

- **Qué muestra:** Compara la concentración promedio (en $\mu g/m^3$) de material particulado fino ($PM_{2.5}$, barra azul) y grueso ($PM_{10}$, barra naranja) en las 5 ciudades.
- **Interpretación:**
  - **Santiago** lidera con `22,88 µg/m³` de $PM_{2.5}$ y `25,52 µg/m³` de $PM_{10}$, siendo la única ciudad en estado **Moderado** (supera la guía promedio OMS de $15\ \mu g/m^3$ para $PM_{2.5}$).
  - **Valparaíso** está en el límite (`14,15` / `17,28`), clasificándose como **Bueno** en promedio, aunque con episodios máximos de hasta `25,4 µg/m³`.
  - **Antofagasta** (`9,72` / `15,58`), **Concepción** (`5,02` / `6,74`) y **Temuco** (`4,73` / `5,96`) presentan niveles bajos en esta ventana de primavera/diciembre (en invierno Temuco suele subir por calefacción a leña, lo que valida la sensibilidad temporal del monitoreo).

### Gráfico 2 (Torta / Circular): Distribución de Horas sobre Norma OMS (Indicador 2)

- **Qué muestra:** Participación porcentual de cada ciudad sobre el total de horas que excedieron el umbral sanitario OMS ($PM_{2.5} > 15\ \mu g/m^3$ o $PM_{10} > 45\ \mu g/m^3$).
- **Interpretación:**
  - Solo aparecen **Santiago** (`70,4%`) y **Valparaíso** (`29,6%`) porque Antofagasta, Concepción y Temuco registraron `0` horas sobre la norma OMS (`0%` de excedencia, riesgo **Bajo**).
  - En detalle: Santiago acumuló 69 de 72 horas sobre norma (`95,83%` de su tiempo, riesgo **Alto**) y Valparaíso 29 de 72 horas (`40,28%`, riesgo **Medio**).
  - **Conclusión clave:** El riesgo de exposición crónica en la ventana analizada se concentra exclusivamente en la zona centro.

### Gráfico 3 (Líneas): Evolución del Ratio $PM_{2.5}/PM_{10}$ por Bloque Horario (Indicador 3)

- **Qué muestra:** La relación promedio $PM_{2.5}/PM_{10}$ (entre `0` y `1`) en tres franjas horarias: `Mañana (06-11)`, `Tarde (12-18)` y `Noche (19-05)`.
- **Qué significa el ratio:** Indica qué porcentaje del material particulado total corresponde a partículas finas (asociadas a combustión vehicular/industrial y aerosoles secundarios) frente a polvo grueso en suspensión. Valores $\ge 0,60$ señalan predominancia de combustión fina.
- **Interpretación:**
  - **Santiago** presenta los ratios más altos (`0,89` mañana → pico `0,95` en la tarde → `0,87` noche), confirmando fuerte predominancia de emisiones finas urbanas y formación secundaria vespertina.
  - **Valparaíso** (`0,87` / `0,83` / `0,81`), **Temuco** (`0,81` / `0,80` / `0,79`) y **Concepción** (`0,80` / `0,72` / `0,75`) mantienen ratios altos con leve descenso en la tarde por mayor ventilación/dispersión.
  - **Antofagasta** muestra el ratio más bajo de las cinco ciudades (`0,64` / `0,61` / `0,63`): al ser una ciudad costera y desértica del norte, tiene mayor proporción relativa de polvo grueso mineral ($PM_{10}$) respecto a $PM_{2.5}$.
