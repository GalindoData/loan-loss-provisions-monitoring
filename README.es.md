# Loan Loss Provisions Monitoring (Monitoreo del proceso de reservas)

> 🚧 **En desarrollo.** Se construye paso a paso; ver el roadmap abajo.

[Read in English](README.md)

Proceso batch que calcula **provisiones (reservas) de crédito** con **PySpark**, orquestado como una malla de **Control-M**, con validaciones de cuadre, log por corrida, reruns e **inyección de fallas** para practicar soporte y monitoreo de sistemas de datos.

## Por qué este proyecto

Los bancos deben apartar reservas por los créditos que podrían no pagarse. En producción, este cálculo corre como una cadena batch nocturna de las áreas de Riesgos y Finanzas, y un equipo de soporte la mantiene en marcha: monitorea cada job, detecta fallas, las corrige y relanza solo el paso que falló. Este proyecto reproduce esa cadena en una sola máquina para operarla, romperla a propósito y repararla.

## Flujo

1. **Generar** datos simulados de cartera (saldos, días de atraso, fecha de corte).
2. **Ingestar** el archivo con PySpark y guardarlo en Parquet particionado por fecha de corte.
3. **Calcular provisiones** por rango de días de atraso (0, 1-30, 31-60, 61-90, +90).
4. **Cuadrar**: conteos y montos deben coincidir entre etapas; los resultados van a una tabla de auditoría.
5. **Orquestar**: malla definida en YAML con dependencias, estados OK/NOTOK, log por corrida y rerun desde el job que falló.

## Stack

Python 3.12 · PySpark 4 · SQL · YAML · Bash · Git · uv · Docker · HDFS (Hadoop 3.4)

## Roadmap

- [x] Configuración del proyecto (uv, PySpark, Java 17)
- [x] Generador de datos de cartera
- [x] Job de ingesta y provisiones con PySpark
- [x] Validaciones de cuadre y tabla de auditoría
- [x] Orquestador tipo Control-M con logs y rerun
- [x] Inyección de fallas (modo aleatorio con semilla)
- [x] HDFS en Docker
- [x] Runbook de soporte y reportes de incidentes

## Inyección de fallas

El generador puede simular una entrega con falla para practicar el diagnóstico. La falla inyectada se guarda en `data/raw/.answers/` para revisarla después de diagnosticar.

```bash
# Una falla específica
uv run python -m loan_loss_provisions_monitoring.generate_data --date 2026-12-31 --inject missing_file

# Guardia a ciegas: una falla aleatoria (o ninguna), reproducible con --seed
uv run python -m loan_loss_provisions_monitoring.generate_data --date 2027-01-31 --inject random
```

Dónde se detecta cada falla:

- `missing_file`, `schema_change`, `wrong_cut_off_date` → falla **ingest_loans**, antes de escribir nada.
- `duplicates`, `out_of_range`, `decimal_separator`, `volume_anomaly` → falla **reconcile** y la validación queda registrada en la tabla de auditoría.
- La doble ejecución se practica a mano con `--rerun-job`: gracias al dynamic partition overwrite, la segunda corrida reemplaza la partición en vez de duplicarla.

Lección aprendida: Spark lee `48.133,64` como `48.13` sin marcar error. El conteo sigue cuadrando, pero el cuadre de saldo contra el archivo de control falla; por eso existen ambas validaciones.

Backlog: nulos en campos obligatorios, errores de encoding, archivo vacío o truncado, archivo tardío (SLA), integridad referencial, falta de memoria, disco lleno, permisos, falta de tabla de parámetros.

## Cómo correrlo

Requisitos: Java 17 y [uv](https://docs.astral.sh/uv/).

```bash
uv sync

# 1. Simular que el sistema origen entrega el archivo de una fecha de corte
uv run python -m loan_loss_provisions_monitoring.generate_data --date 2026-11-30 --seed 42

# 2. Correr la malla (ingest_loans -> calc_provisions -> reconcile)
uv run python -m loan_loss_provisions_monitoring.orchestrator --date 2026-11-30

# Ver el estado de cada job
uv run python -m loan_loss_provisions_monitoring.orchestrator --date 2026-11-30 --status

# Forzar el rerun de un job y sus sucesores
uv run python -m loan_loss_provisions_monitoring.orchestrator --date 2026-11-30 --rerun-job calc_provisions
```

Ejemplo de una corrida fallida (archivo faltante) y del rerun cuando llega el archivo: ver la sección *Getting started* del [README en inglés](README.md).

## Landing zone en HDFS

Un clúster HDFS de un solo nodo (un NameNode y un DataNode) corre en Docker. `scripts/hdfs_landing.sh` hace el papel de la transferencia de archivos: sube la entrega de una fecha de corte (CSV + archivo de control) a `/landing/loans/AAAAMMDD`, compara el tamaño local contra el de HDFS y termina con `0` (OK) o `1` (NOTOK), para que un orquestador pueda usarlo.

```bash
# Levantar el clúster (interfaz web del NameNode: http://localhost:9870)
sudo docker compose -f hdfs/docker-compose.yaml up -d

# Dejar una entrega en HDFS
scripts/hdfs_landing.sh 2026-11-30

# Revisiones de salud
sudo docker compose -f hdfs/docker-compose.yaml exec namenode hdfs dfsadmin -report
sudo docker compose -f hdfs/docker-compose.yaml exec namenode hdfs fsck /landing -files -blocks
```

Nota: los jobs de Spark todavía leen de la carpeta local `data/raw/`; leer directo de HDFS es una mejora planeada. Los datos de HDFS viven dentro de los contenedores, así que `docker compose down` los borra (`stop` los conserva).

## Documentación de soporte

- [Runbook de soporte](docs/runbook.md) (en inglés): síntomas, diagnóstico y pasos de relanzamiento para cada falla, con líneas reales de log.
- Reportes de incidente (en inglés): [archivo faltante (2026-12-31)](docs/incidents/2026-12-31-missing-file.md) · [cambio de esquema (2027-01-31)](docs/incidents/2027-01-31-schema-change.md)

## Estructura

```text
config/workflow.yaml                 definición de la malla (jobs y dependencias)
src/loan_loss_provisions_monitoring/
  generate_data.py                   archivo de créditos simulado + archivo de control
  spark_session.py                   configuración común de Spark
  orchestrator.py                    orquestador tipo Control-M: estados, logs, rerun
  jobs/ingest_loans.py               CSV crudo -> Parquet (schema explícito, idempotente)
  jobs/calc_provisions.py            provisiones por rango de días de atraso
  jobs/reconcile.py                  cuadre y calidad de datos -> tabla de auditoría
hdfs/docker-compose.yaml             clúster HDFS de un nodo (NameNode + DataNode)
hdfs/hadoop.env                      configuración de HDFS (factor de replicación 1)
scripts/hdfs_landing.sh              sube una entrega a la landing zone de HDFS y la verifica
```

## Aviso

Todos los datos son sintéticos. Los porcentajes de provisión son ilustrativos y **no** siguen la metodología de la CNBV, que se basa en pérdida esperada (PI × SP × EI).
