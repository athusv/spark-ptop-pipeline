"""
Experimento de CROSSOVER (escalabilidade x tamanho do problema).

A visibilidade e O(n^2) no numero de esquinas candidatas. Aqui variamos n
(top-K esquinas por crime) e medimos o MESMO kernel de visibilidade em:
  - serial (pandas/Python)
  - Spark local[16]
mostrando a partir de que n o Spark supera o serial (ponto de crossover).

Para que TODAS as K candidatas gerem trabalho real (e nao sejam descartadas pelo
filtro de poligono), usamos um poligono = bounding box de Maceio (cobre tudo).
O df_ID_agrupado e o grafo sao calculados UMA vez e reaproveitados.

Uso:
    python -m spark_ptop.benchmark_crossover
    python -m spark_ptop.benchmark_crossover --ks 500 1000 2000 3000 4000
"""

from __future__ import annotations

import argparse
import csv
import os
import time

from spark_ptop import config as cfg
from spark_ptop import etapa1_ingestao as e1
from spark_ptop import etapa2_geracao as e2
from spark_ptop.common import get_grafo_direcionado, helpers, make_spark, setup_env


def _bbox_poligono(coords):
    lats = [c[0] for c in coords.values()]
    lons = [c[1] for c in coords.values()]
    la0, la1 = min(lats) - 0.01, max(lats) + 0.01
    lo0, lo1 = min(lons) - 0.01, max(lons) + 0.01
    # poligono no formato [[lat, lon], ...]
    return [[la0, lo0], [la0, lo1], [la1, lo1], [la1, lo0]]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ks", type=int, nargs="+", default=[500, 1000, 2000, 3000, 4000])
    args = ap.parse_args()
    setup_env()
    os.makedirs(cfg.OUT_DIR, exist_ok=True)
    h = helpers()

    # df e grafo uma vez (df independe de K)
    print("[crossover] gerando df_ID_agrupado (serial)...")
    df, _ = e1.executar(spark=None, parallel=False)
    coords = {int(r.ESQUINA_ID): (float(r.ESQ_LAT), float(r.ESQ_LON))
              for r in df.itertuples(index=False)}
    G = get_grafo_direcionado()
    poligono = _bbox_poligono(coords)

    ranked = (df.sort_values("Numero_Crimes", ascending=False)["ESQUINA_ID"]
              .astype(int).tolist())

    spark = make_spark("local[16]", "_crossover")

    out_csv = os.path.join(cfg.OUT_DIR, "crossover.csv")
    campos = ["n_candidatas", "serial_s", "spark16_s", "speedup"]
    with open(out_csv, "w", newline="", encoding="utf-8") as f:
        csv.DictWriter(f, fieldnames=campos).writeheader()

    linhas = []
    for K in args.ks:
        cand = ranked[:K]
        n = len(cand)

        t = time.time()
        e2.visibilidade_serial(coords, cand, G, poligono, h)
        ts = time.time() - t

        t = time.time()
        e2.visibilidade_spark(spark, coords, cand, G, poligono, 16)
        tp = time.time() - t

        sp = round(ts / tp, 2) if tp else 0.0
        row = {"n_candidatas": n, "serial_s": round(ts, 2),
               "spark16_s": round(tp, 2), "speedup": sp}
        linhas.append(row)
        # grava incrementalmente (sobrevive a interrupcoes)
        with open(out_csv, "a", newline="", encoding="utf-8") as f:
            csv.DictWriter(f, fieldnames=campos).writerow(row)
        print(f"[crossover] n={n:>5}  serial={ts:7.2f}s  spark16={tp:7.2f}s  speedup={sp}x", flush=True)

    spark.stop()

    print("\n=== CROSSOVER (visibilidade O(n^2): serial x Spark[16]) ===")
    print(f"{'n':>6}{'serial(s)':>12}{'spark16(s)':>12}{'speedup':>10}")
    for l in linhas:
        print(f"{l['n_candidatas']:>6}{l['serial_s']:>12}{l['spark16_s']:>12}{l['speedup']:>10}")
    print(f"\nCSV: {out_csv}")


if __name__ == "__main__":
    main()
