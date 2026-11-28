# Loan Loss Provisions Monitoring (Monitoreo del proceso de reservas)

> 🚧 **En desarrollo.** Se construye paso a paso; ver el roadmap abajo.

[Read in English](README.md)

Proceso batch que calcula **provisiones (reservas) de crédito** con **PySpark**, orquestado como una malla de **Control-M**, con validaciones de cuadre, log por corrida, reruns e **inyección de fallas** para practicar soporte y monitoreo de sistemas de datos.

## Por qué este proyecto

Los bancos deben apartar reservas por los créditos que podrían no pagarse. En producción, este cálculo corre como una cadena batch nocturna de las áreas de Riesgos y Finanzas, y un equipo de soporte la mantiene en marcha: monitorea cada job, detecta fallas, las corrige y relanza solo el paso que falló. Este proyecto reproduce esa cadena en una sola máquina para operarla, romperla a propósito y repararla.

## Flujo planeado

1. **Generar** datos simulados de cartera (saldos, días de atraso, fecha de corte).
2. **Ingestar** el archivo con PySpark y guardarlo en Parquet particionado por fecha de corte.
3. **Calcular provisiones** por rango de días de atraso (0, 1-30, 31-60, 61-90, +90).
4. **Cuadrar**: conteos y montos deben coincidir entre etapas; los resultados van a una tabla de auditoría.
5. **Orquestar**: malla definida en YAML con dependencias, estados OK/NOTOK, log por corrida y rerun desde el job que falló.

## Stack

Python 3.12 · PySpark 4 · SQL · YAML · Git · uv · HDFS (Docker, planeado)

## Roadmap

- [x] Configuración del proyecto (uv, PySpark, Java 17)
- [ ] Generador de datos de cartera
- [ ] Job de ingesta y provisiones con PySpark
- [ ] Validaciones de cuadre y tabla de auditoría
- [ ] Orquestador tipo Control-M con logs y rerun
- [ ] Inyección de fallas (modo aleatorio con semilla)
- [ ] HDFS en Docker
- [ ] Runbook de soporte y reportes de incidentes

## Escenarios de falla (planeados)

Archivo faltante · créditos duplicados · anomalía de volumen · valores fuera de rango · fecha de corte equivocada · separador decimal · cambio de esquema · doble ejecución.

Backlog: nulos en campos obligatorios, errores de encoding, archivo vacío o truncado, archivo tardío (SLA), integridad referencial, falta de memoria, disco lleno, permisos, falta de tabla de parámetros.

## Cómo correrlo

Requisitos: Java 17 y [uv](https://docs.astral.sh/uv/).

```bash
uv sync
uv run python -c "from pyspark.sql import SparkSession; print(SparkSession.builder.master('local[*]').getOrCreate().version)"
```

## Aviso

Todos los datos son sintéticos. Los porcentajes de provisión son ilustrativos y **no** siguen la metodología de la CNBV, que se basa en pérdida esperada (PI × SP × EI).
