"""
CAMADA 3 - Execucao do ILS COP.

Baseada no executar_parelelo.sh: cada instancia .json e resolvida por ./main,
que grava resultados/<base>_resultado.json. Em vez dos lotes de N no bash, o
Spark distribui as instancias entre os workers (cada worker chama ./main via WSL).

Para 1 instancia e uma tarefa; o mesmo codigo escala para um lote.
"""

from __future__ import annotations

import json
import os
import shlex
import subprocess
import time

from spark_ptop import config as cfg
from spark_ptop.common import setup_env


def win_to_wsl(path: str) -> str:
    path = os.path.abspath(path).replace("\\", "/")
    if len(path) >= 2 and path[1] == ":":
        path = f"/mnt/{path[0].lower()}/{path[3:]}"
    return path


def compilar() -> bool:
    """Compila o ./main via WSL (make), como o executar_parelelo.sh faz."""
    dir_wsl = win_to_wsl(cfg.ILS_DIR)
    cmd = ["wsl", "bash", "-lc", f"cd {shlex.quote(dir_wsl)} && make"]
    p = subprocess.run(cmd, capture_output=True, text=True)
    ok = p.returncode == 0
    print("[ILS] compilacao:", "OK" if ok else f"FALHA\n{p.stderr[-500:]}")
    return ok


def executar_uma(inst_path: str) -> dict:
    """Roda ./main <instancia> via WSL e le o resultado."""
    dir_wsl = win_to_wsl(cfg.ILS_DIR)
    inst_wsl = win_to_wsl(inst_path)

    pasta = os.path.dirname(inst_path)
    base = os.path.splitext(os.path.basename(inst_path))[0]
    result_path = os.path.join(pasta, "resultados", f"{base}_resultado.json")
    os.makedirs(os.path.join(pasta, "resultados"), exist_ok=True)

    seed = f" {shlex.quote(str(cfg.ILS_SEED))}" if cfg.ILS_SEED is not None else ""
    cmd = ["wsl", "bash", "-lc",
           f"cd {shlex.quote(dir_wsl)} && {cfg.ILS_BIN} {shlex.quote(inst_wsl)}{seed}"]

    t0 = time.time()
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=1800)
        dur = time.time() - t0
        if os.path.exists(result_path):
            with open(result_path, encoding="utf-8") as f:
                res = json.load(f)
            return {"instancia": inst_path, "status": "ok",
                    "score_medio": float(res.get("meanScore", 0.0)),
                    "tempo_s": round(dur, 2), "resultado": result_path}
        return {"instancia": inst_path, "status": f"sem_saida|rc={p.returncode}",
                "score_medio": 0.0, "tempo_s": round(dur, 2),
                "stderr": (p.stderr or "")[-300:]}
    except subprocess.TimeoutExpired:
        return {"instancia": inst_path, "status": "timeout",
                "score_medio": 0.0, "tempo_s": round(time.time() - t0, 2)}


def executar(spark, instancias: list[str], parallel=True, compilar_antes=True) -> list[dict]:
    setup_env()
    if compilar_antes:
        compilar()

    if not parallel or spark is None or len(instancias) <= 1:
        return [executar_uma(p) for p in instancias]

    # distribui as instancias entre os workers (modelo do executar_parelelo.sh em Spark)
    sc = spark.sparkContext
    n = len(instancias)
    return (sc.parallelize(instancias, n)
            .map(lambda p: __import__("spark_ptop.etapa3_execucao", fromlist=["executar_uma"]).executar_uma(p))
            .collect())
