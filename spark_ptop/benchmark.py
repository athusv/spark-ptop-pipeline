"""
Benchmark de escalabilidade (para o artigo).

Roda a pipeline (sem o ILS) em subprocessos isolados, variando o numero de
nucleos do Spark, e compara com o baseline serial (pandas puro). Cada subprocesso
e um JVM/SparkContext novo (evita reuso de SparkSession com masters diferentes).

Extrai do relatorio de cada execucao os tempos por etapa, com foco na
VISIBILIDADE (o trecho O(n^2) que de fato escala) e calcula o speedup.

Uso:
    python -m spark_ptop.benchmark
    python -m spark_ptop.benchmark --cores 1 2 4 8 16
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import subprocess
import sys

from spark_ptop import config as cfg
from spark_ptop.common import setup_env

REL = os.path.join(cfg.OUT_DIR, "relatorio_run.json")


def _rodar(flags: list[str]) -> dict:
    env = dict(os.environ)
    env["PYTHONIOENCODING"] = "utf-8"
    cmd = [sys.executable, "-m", "spark_ptop.run", "--no-ils", *flags]
    print(f"\n>>> {' '.join(cmd)}")
    subprocess.run(cmd, cwd=cfg.BASE_DIR, env=env, check=True)
    with open(REL, encoding="utf-8") as f:
        return json.load(f)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cores", type=int, nargs="+", default=[1, 2, 4, 8, 16])
    args = ap.parse_args()
    setup_env()
    os.makedirs(cfg.OUT_DIR, exist_ok=True)

    linhas = []

    # baseline serial
    r = _rodar(["--serial"])
    base_vis = r["camada2"]["visibilidade_s"]
    linhas.append({
        "config": "serial", "cores": 0,
        "snap_s": r["camada1"]["snap"],
        "visibilidade_s": r["camada2"]["visibilidade_s"],
        "matriz_s": r["camada2"]["matriz_s"],
        "mds_montagem_s": r["camada2"]["mds_redist_montagem_s"],
        "total_s": r["tempo_total_s"],
        "speedup_visibilidade": 1.0,
        "numVertex": r["camada2"]["numVertex"],
        "candidatas": r["camada2"]["candidatas"],
    })

    # Spark variando nucleos
    for k in args.cores:
        r = _rodar(["--master", f"local[{k}]"])
        vis = r["camada2"]["visibilidade_s"]
        linhas.append({
            "config": f"local[{k}]", "cores": k,
            "snap_s": r["camada1"]["snap"],
            "visibilidade_s": vis,
            "matriz_s": r["camada2"]["matriz_s"],
            "mds_montagem_s": r["camada2"]["mds_redist_montagem_s"],
            "total_s": r["tempo_total_s"],
            "speedup_visibilidade": round(base_vis / vis, 2) if vis else 0.0,
            "numVertex": r["camada2"]["numVertex"],
            "candidatas": r["camada2"]["candidatas"],
        })

    out_csv = os.path.join(cfg.OUT_DIR, "benchmark.csv")
    with open(out_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(linhas[0].keys()))
        w.writeheader()
        w.writerows(linhas)

    print("\n=== BENCHMARK (visibilidade = trecho O(n^2) paralelizado) ===")
    print(f"{'config':<10}{'vis(s)':>9}{'speedup':>9}{'matriz(s)':>11}{'snap(s)':>9}{'total(s)':>10}")
    for l in linhas:
        print(f"{l['config']:<10}{l['visibilidade_s']:>9}{l['speedup_visibilidade']:>9}"
              f"{l['matriz_s']:>11}{l['snap_s']:>9}{l['total_s']:>10}")
    print(f"\nCSV: {out_csv}")


if __name__ == "__main__":
    main()
