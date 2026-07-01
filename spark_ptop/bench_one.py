"""
Mede a visibilidade de UMA unica configuracao (serial OU local[k]) e grava o
resultado, de forma independente, em saida/bench_verif.csv (append incremental).

Serve para rodar medicoes de verificacao em processos SEPARADOS, de modo que
cada uma produza seu resultado sozinha (ex.: serial e local[1] em paralelo, para
nao depender de esperar as duas). Reaproveita exatamente o mesmo kernel de
visibilidade (cfg.POLIGONO, mesmas candidatas) usado no restante do trabalho.

Uso:
    python -m spark_ptop.bench_one --mode serial
    python -m spark_ptop.bench_one --mode spark --cores 1
    python -m spark_ptop.bench_one --mode spark --cores 16
"""

from __future__ import annotations

import argparse
import csv
import os
import time
from datetime import datetime

from spark_ptop import config as cfg
from spark_ptop import etapa1_ingestao as e1
from spark_ptop import etapa2_geracao as e2
from spark_ptop.common import get_grafo_direcionado, helpers, make_spark, setup_env


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["serial", "spark"], required=True)
    ap.add_argument("--cores", type=int, default=1, help="nucleos (so no modo spark)")
    args = ap.parse_args()
    setup_env()
    os.makedirs(cfg.OUT_DIR, exist_ok=True)
    h = helpers()

    config = "serial" if args.mode == "serial" else f"local[{args.cores}]"
    print(f"[bench_one] preparando dados para {config}...", flush=True)

    # dados (mesmo caminho serial de sempre): df -> coords -> candidatas
    df, t1 = e1.executar(spark=None, parallel=False)
    coords = {int(r.ESQUINA_ID): (float(r.ESQ_LAT), float(r.ESQ_LON))
              for r in df.itertuples(index=False)}
    G = get_grafo_direcionado()
    media = float(df["Numero_Crimes"].mean())
    cand = [int(x) for x in h["filtragem_crimes"](media, df)]
    print(f"[bench_one] candidatas={len(cand)}  snap_serial={t1['snap']}s", flush=True)

    # ---- mede a visibilidade da configuracao pedida ----
    print(f"[bench_one] medindo visibilidade {config}...", flush=True)
    if args.mode == "serial":
        t = time.time()
        e2.visibilidade_serial(coords, cand, G, cfg.POLIGONO, h)
        vis = round(time.time() - t, 2)
    else:
        spark = make_spark(config, f"_benchone{args.cores}")
        t = time.time()
        e2.visibilidade_spark(spark, coords, cand, G, cfg.POLIGONO, args.cores)
        vis = round(time.time() - t, 2)
        spark.stop()

    print(f"[bench_one] {config}: visibilidade = {vis}s", flush=True)

    # ---- grava (append) em bench_verif.csv ----
    out_csv = os.path.join(cfg.OUT_DIR, "bench_verif.csv")
    campos = ["config", "cores", "visibilidade_s", "candidatas", "timestamp"]
    novo = not os.path.exists(out_csv)
    with open(out_csv, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=campos)
        if novo:
            w.writeheader()
        w.writerow({"config": config, "cores": 0 if args.mode == "serial" else args.cores,
                    "visibilidade_s": vis, "candidatas": len(cand),
                    "timestamp": datetime.now().isoformat(timespec="seconds")})
    print(f"[bench_one] gravado em {out_csv}", flush=True)


if __name__ == "__main__":
    main()
