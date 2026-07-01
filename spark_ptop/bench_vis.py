"""
Medicao ENXUTA do kernel de visibilidade (para o artigo).

Reaproveita o df_ID_agrupado ja salvo em disco (saida/df_ID_agrupado.csv) para NAO
refazer snap nem MDS a cada configuracao. Mede apenas o trecho O(n^2) de
visibilidade, que e o foco da paralelizacao.

Cada invocacao mede UMA configuracao e ANEXA uma linha ao CSV de saida (sobrevive a
interrupcoes; cada config roda em subprocesso isolado -> SparkContext novo).

Uso:
    python -m spark_ptop.bench_vis --mode vis  --config serial      --raio 250 --out saida/bench_cores.csv
    python -m spark_ptop.bench_vis --mode vis  --config local[16]   --raio 250 --out saida/bench_cores.csv
    python -m spark_ptop.bench_vis --mode snap --config local[16]               --out saida/bench_snap.csv
"""

from __future__ import annotations

import argparse
import csv
import os
import time

import pandas as pd

from spark_ptop import config as cfg
from spark_ptop import etapa1_ingestao as e1
from spark_ptop import etapa2_geracao as e2
from spark_ptop.common import get_grafo_direcionado, helpers, make_spark, setup_env


def _carregar_df():
    """Carrega o df_ID_agrupado do cache (gerado por run.py/serial)."""
    df = pd.read_csv(cfg.DF_AGRUPADO_CSV, sep=";")
    return df


def _ctx_visibilidade(df):
    h = helpers()
    media = float(df["Numero_Crimes"].mean())
    candidatas = [int(x) for x in h["filtragem_crimes"](media, df)]
    coords = {int(r.ESQUINA_ID): (float(r.ESQ_LAT), float(r.ESQ_LON))
              for r in df.itertuples(index=False)}
    G = get_grafo_direcionado()
    return h, candidatas, coords, G


def _parse_cores(config: str) -> int:
    if config == "serial":
        return 0
    # local[k]
    return int(config.split("[")[1].split("]")[0])


def _append(out, campos, row):
    novo = not os.path.exists(out)
    with open(out, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=campos)
        if novo:
            w.writeheader()
        w.writerow(row)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["vis", "snap"], default="vis")
    ap.add_argument("--config", default="serial")          # serial | local[k]
    ap.add_argument("--raio", type=int, default=int(e2.RAIO_M))
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    setup_env()
    os.makedirs(cfg.OUT_DIR, exist_ok=True)
    cores = _parse_cores(args.config)

    if args.mode == "snap":
        # mede o snap (Camada 1) serial ou Spark
        if args.config == "serial":
            _, t = e1.executar(spark=None, parallel=False)
        else:
            spark = make_spark(args.config, "_snap")
            _, t = e1.executar(spark=spark, parallel=True)
            spark.stop()
        row = {"config": args.config, "cores": cores,
               "snap_s": t["snap"], "esquinas": t["esquinas"], "crimes": t["crimes"]}
        _append(args.out, list(row.keys()), row)
        print(f"[snap] {args.config}: snap={t['snap']}s", flush=True)
        return

    # mode == vis
    df = _carregar_df()
    h, candidatas, coords, G = _ctx_visibilidade(df)

    if args.config == "serial":
        t = time.time()
        e2.visibilidade_serial(coords, candidatas, G, cfg.POLIGONO, h, args.raio)
        dt = round(time.time() - t, 2)
    else:
        spark = make_spark(args.config, "_vis")
        t = time.time()
        e2.visibilidade_spark(spark, coords, candidatas, G, cfg.POLIGONO, cores, args.raio)
        dt = round(time.time() - t, 2)
        spark.stop()

    row = {"config": args.config, "cores": cores, "raio_m": args.raio,
           "n_candidatas": len(candidatas), "visibilidade_s": dt}
    _append(args.out, list(row.keys()), row)
    print(f"[vis] {args.config} raio={args.raio}: visibilidade={dt}s (n={len(candidatas)})", flush=True)


if __name__ == "__main__":
    main()
