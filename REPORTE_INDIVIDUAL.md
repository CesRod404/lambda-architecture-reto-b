# Reporte individual de mejora de arquitectura Lambda

**Estudiante:** César Neftalí Rodríguez Sifuentes  
**Proyecto:** Medical IoT: Arquitectura Lambda para análisis de señales ECG  
**Mejora:** Reto B — resolución de rutas independiente del directorio de ejecución  
**Fecha del reporte:** 5 de diciembre de 2026

## Resumen

La mejora corrige un problema de portabilidad en las rutas del proyecto: algunos procesos buscaban los datos con rutas relativas al directorio actual. Por ello, el procesamiento podía terminar sin datos si el scheduler iniciaba el batch desde `batch/`, aunque el Data Lake sí tuviera registros. Los scripts ahora resuelven las rutas desde la raíz del repositorio y permiten configurar una ubicación común para el Data Lake mediante `DATALAKE_PATH`.

## Problema y objetivo

El mismo proceso batch daba resultados distintos según la carpeta desde la que se ejecutara. Lanzado desde la raíz encontraba el archivo diario, pero desde `batch/` informaba que no había datos. El simulador y el entrenamiento también dependían de la ubicación de `data/raw/100` relativa al directorio de trabajo.

El objetivo fue que el simulador, el entrenamiento, la ingesta y el batch encontraran sus datos desde distintos directorios, manteniendo los contratos existentes de Kafka, JSONL, agregación y API.

## Decisiones de implementación

- Se calcula la raíz del proyecto con `Path(__file__).resolve()` en vez de depender del directorio desde el que se invoca Python.
- `sensor_simulador.py` y `train_model.py` construyen desde esa raíz la ruta al registro MIT-BIH `data/raw/100`.
- La ingesta y el batch usan `DATALAKE_PATH` cuando está definido. Las rutas relativas se interpretan desde la raíz del proyecto; si no se define, se conserva `data/datalake/`.
- La lógica pequeña de resolución se mantiene local en ambos scripts porque se ejecutan como archivos independientes. Una prueba automatizada verifica que ambos resuelvan la misma ubicación.
- Se agregaron pruebas con archivos temporales y datos sintéticos; no requieren escribir en PostgreSQL ni en el Data Lake real.

## Archivos modificados

- `data_sources/sensor_simulador.py`: localización del registro de entrada desde la raíz.
- `batch/train_model.py`: localización del registro de entrenamiento desde la raíz.
- `streaming/raw_to_datalake.py`: ubicación configurable del Data Lake.
- `batch/batch_daily_processor.py`: lectura del mismo Data Lake configurable.
- `.env.example` y `README.md`: documentación de `DATALAKE_PATH` y de la ejecución desde otra carpeta.
- `tests/test_rutas_datalake.py`: pruebas de rutas relativas, absolutas y directorios de ejecución distintos.

En `batch/train_model.py` también se conserva un ajuste previo a esta mejora para registrar el modelo con un formato compatible con MLflow 3.x. Ese ajuste no corresponde al Reto B y queda identificado por separado en la evidencia técnica.

## Validación reportada

La evidencia de implementación registra 11 pruebas automatizadas aprobadas en Windows 11 con Python 3.12.10. Las pruebas cubren la lectura del Data Lake desde la raíz, `batch/` y una carpeta ajena; rutas `DATALAKE_PATH` absolutas y relativas; consistencia entre ingesta y batch; y localización del registro MIT-BIH.

La bitácora de implementación registra además una corrida de extremo a extremo: antes del cambio, el batch invocado desde `batch/` no encontraba datos; después, el scheduler procesó el JSONL y la vista unificada reflejó 13,620 muestras. Estas cifras se consignan desde la bitácora de trabajo; este empaquetado no vuelve a ejecutar esas pruebas.

## Resultado y alcance

La mejora hace más confiable la ejecución local del flujo batch y evita que la ingesta y el batch diverjan de carpeta cuando se configura `DATALAKE_PATH`. Los nombres de tópicos, estructura JSONL, columnas de agregación, tabla de destino y endpoints no cambian.

La evidencia no demuestra el rendimiento de la Speed Layer ni la detección de anomalías: en las corridas documentadas se detectaron cero anomalías. Tampoco registra una prueba completa en Linux/macOS, una ejecución de la interfaz gráfica ni un reentrenamiento iniciado desde una carpeta ajena. La persistencia se validó en la corrida integrada, no mediante las pruebas unitarias.

## Reflexión individual

El defecto era fácil de pasar por alto porque el pipeline funcionaba cuando se iniciaba desde la raíz. La comparación desde `batch/` mostró que una ruta relativa puede convertirse en una falla silenciosa del sistema. La mejora hace explícita la raíz del proyecto y prueba el comportamiento desde varios directorios, de modo que cambios futuros de orquestación no dependan accidentalmente de la carpeta de trabajo.

## Nota de elaboración

El registro de implementación indica que se utilizó asistencia de una herramienta de IA durante la exploración y ejecución de comandos. Este reporte se preparó con esa evidencia y asistencia de IA; el estudiante debe revisar que la descripción corresponda con su contribución y explicar las decisiones durante la presentación o revisión.
