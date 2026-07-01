"""
Orquestrador da pipeline PTOP + Spark (area ampliada de Maceio).

    Camada 1  Ingestao + enriquecimento CityHub (Spark)
    Camada 2  Visibilidade (Spark) + MDS/redistribuicao (serial) + matriz (Spark)
    Camada 3  Execucao do ILS COP (WSL, orquestrado por Spark)

Uso:
    python -m spark_ptop.run                 # paralelo (local[*])
    python -m spark_ptop.run --serial        # baseline serial (sem Spark)
    python -m spark_ptop.run --master local[4]
    python -m spark_ptop.run --no-ils        # nao roda o solver
"""

from __future__ import annotations

import argparse
import json
import os
import time

from spark_ptop import config as cfg
from spark_ptop import etapa1_ingestao as e1
from spark_ptop import etapa2_geracao as e2
from spark_ptop import etapa3_execucao as e3
from spark_ptop.common import make_spark, setup_env


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--serial", action="store_true", help="baseline sem Spark")
    ap.add_argument("--master", default=cfg.SPARK_MASTER)
    ap.add_argument("--no-ils", action="store_true", help="nao executa o solver ILS")
    args = ap.parse_args()

    setup_env()
    os.makedirs(cfg.OUT_DIR, exist_ok=True)
    parallel = not args.serial
    spark = make_spark(args.master, "_run") if parallel else None

    t0 = time.time()
    rel = {"modo": "spark" if parallel else "serial", "master": args.master}

    # --- Camada 1 ---
    df, t1 = e1.executar(spark=spark, parallel=parallel)
    df.to_csv(cfg.DF_AGRUPADO_CSV, sep=";", index=False)
    rel["camada1"] = t1

    # --- Camada 2 ---
    inst_path, denorm_path, inst, t2 = e2.executar(spark=spark, df_ID_agrupado=df, parallel=parallel)
    rel["camada2"] = t2
    print(f"\n[OK] Instancia gerada: {inst_path} (numVertex={inst['numVertex']})")

    # --- Camada 3 ---
    if not args.no_ils:
        res = e3.executar(spark, [inst_path], parallel=parallel)
        rel["camada3"] = res
        for r in res:
            print(f"[ILS] {r['status']} | score_medio={r.get('score_medio')} | {r['tempo_s']}s")

    rel["tempo_total_s"] = round(time.time() - t0, 2)
    if spark is not None:
        spark.stop()

    with open(os.path.join(cfg.OUT_DIR, "relatorio_run.json"), "w", encoding="utf-8") as f:
        json.dump(rel, f, indent=2, ensure_ascii=False)

    print("\n=== RELATORIO ===")
    print(json.dumps(rel, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
