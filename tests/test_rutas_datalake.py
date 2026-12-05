"""
Pruebas del Reto B: ejecutar sin depender de la carpeta actual.

Comprueban, sin Kafka ni PostgreSQL, que:
1. batch/batch_daily_processor.py encuentra el Data Lake al lanzarse desde la raíz,
   desde batch/ y desde una carpeta ajena al proyecto.
2. La ingesta (streaming/raw_to_datalake.py) y el batch resuelven la MISMA carpeta,
   con y sin DATALAKE_PATH (absoluta o relativa).
3. El simulador y el entrenamiento localizan data/raw/100 desde otra carpeta.

Los registros sintéticos son los del manual (PRUEBA-A: 1, 2, 3; PRUEBA-B: 4, 6),
por eso se esperan 5 registros. La escritura en PostgreSQL se hace fallar a
propósito (puerto 1) para no tocar las tablas del ejercicio: estas pruebas
validan la resolución de rutas, no la persistencia.
"""
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import uuid
from datetime import datetime
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
BATCH_SCRIPT = PROJECT_ROOT / "batch" / "batch_daily_processor.py"

MUESTRAS = [("PRUEBA-A", 1.0), ("PRUEBA-A", 2.0), ("PRUEBA-A", 3.0),
            ("PRUEBA-B", 4.0), ("PRUEBA-B", 6.0)]


def _crear_datalake(base: Path) -> str:
    fecha = datetime.now().strftime("%Y-%m-%d")
    dia = base / fecha
    dia.mkdir(parents=True, exist_ok=True)
    with open(dia / "raw_ecg.jsonl", "w", encoding="utf-8") as f:
        for pid, val in MUESTRAS:
            f.write(json.dumps({"patient_id": pid, "ecg_value": val,
                                "timestamp": f"{fecha}T10:00:00"}) + "\n")
    return fecha


def _entorno(datalake: str) -> dict:
    env = os.environ.copy()
    env["DATALAKE_PATH"] = datalake
    env["DB_HOST"] = "127.0.0.1"
    env["DB_PORT"] = "1"          # BD inexistente: no se escribe en la del ejercicio
    env["PYTHONIOENCODING"] = "utf-8"
    return env


@pytest.mark.parametrize("modo", ["absoluta", "relativa"])
@pytest.mark.parametrize("cwd_rel", ["raiz", "batch", "ajena"])
def test_batch_encuentra_datalake_desde_cualquier_carpeta(tmp_path, cwd_rel, modo):
    if modo == "absoluta":
        datalake = tmp_path / "datalake"
        valor = str(datalake)
    else:
        # Ruta relativa: debe interpretarse desde la raíz del proyecto, no desde cwd.
        # Se usa una subcarpeta única dentro de data/datalake/ (ignorada por git)
        # y se elimina al terminar.
        nombre = f"_pytest_{uuid.uuid4().hex[:8]}"
        datalake = PROJECT_ROOT / "data" / "datalake" / nombre
        valor = f"data/datalake/{nombre}"
    _crear_datalake(datalake)
    cwd = {"raiz": PROJECT_ROOT, "batch": PROJECT_ROOT / "batch",
           "ajena": tmp_path}[cwd_rel]
    try:
        res = subprocess.run([sys.executable, str(BATCH_SCRIPT)], cwd=cwd,
                             env=_entorno(valor), capture_output=True,
                             text=True, encoding="utf-8", timeout=120)
    finally:
        if modo == "relativa":
            shutil.rmtree(datalake, ignore_errors=True)
    salida = res.stdout + res.stderr

    assert "No hay datos en el Data Lake" not in salida, salida
    assert "Procesando 5 registros" in salida, salida


def _cargar(nombre, ruta_rel):
    spec = importlib.util.spec_from_file_location(nombre, PROJECT_ROOT / ruta_rel)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.mark.parametrize("valor", [None, "relativa", "absoluta"])
def test_ingesta_y_batch_usan_la_misma_carpeta(tmp_path, monkeypatch, valor):
    monkeypatch.chdir(tmp_path)  # carpeta ajena al proyecto
    if valor is None:
        monkeypatch.delenv("DATALAKE_PATH", raising=False)
        esperado = PROJECT_ROOT / "data" / "datalake"
    elif valor == "relativa":
        monkeypatch.setenv("DATALAKE_PATH", "otra/carpeta")
        esperado = PROJECT_ROOT / "otra" / "carpeta"
    else:
        monkeypatch.setenv("DATALAKE_PATH", str(tmp_path / "lago"))
        esperado = tmp_path / "lago"

    ingesta = _cargar("raw_to_datalake_t", "streaming/raw_to_datalake.py")
    batch = _cargar("batch_daily_processor_t", "batch/batch_daily_processor.py")

    assert Path(ingesta.DATALAKE_BASE) == esperado
    assert Path(batch.DATALAKE_BASE) == esperado


@pytest.mark.parametrize("ruta_rel,atributo", [
    ("data_sources/sensor_simulador.py", "RECORD_PATH"),
    ("batch/train_model.py", "DATA_PATH"),
])
def test_registro_mitbih_se_localiza_desde_otra_carpeta(tmp_path, monkeypatch, ruta_rel, atributo):
    monkeypatch.chdir(tmp_path)
    mod = _cargar(Path(ruta_rel).stem + "_t", ruta_rel)
    ruta = getattr(mod, atributo)
    assert Path(ruta + ".hea").is_file(), ruta
    assert Path(ruta + ".dat").is_file(), ruta
