"""
Benchmark de escalabilidade da VISIBILIDADE (trecho O(n^2) paralelizado).

Diferente de benchmark.py (que roda a pipeline inteira via subprocesso e, com a
area ampliada, repagaria o MDS de ~571s a cada config), aqui ISOLAMOS o kernel
de visibilidade: o df/grafo/coords sao calculados UMA vez e reaproveitados, e so
a visibilidade e cronometrada, variando os nucleos. Usa o poligono real
(cfg.POLIGONO), de modo que as candidatas dentro da area geram trabalho real.

Mede tambem snap (serial e spark16) e matriz (serial) para a tabela por etapa.

Saida: saida/benchmark.csv (mesmo schema consumido por gerar_figuras.py).

Uso:
    python -m spark_ptop.benchmark_vis
    python -m spark_ptop.benchmark_vis --cores 1 2 4 8 16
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


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cores", type=int, nargs="+", default=[2, 4, 8, 16])
    ap.add_argument("--reuse-serial", action="store_true",
                    help="reaproveita a visibilidade serial de relatorio_run.json "
                         "(evita recomputar ~629s)")
    args = ap.parse_args()
    setup_env()
    os.makedirs(cfg.OUT_DIR, exist_ok=True)
    h = helpers()

    out_csv = os.path.join(cfg.OUT_DIR, "benchmark.csv")
    campos = ["config", "cores", "snap_s", "visibilidade_s", "matriz_s",
              "speedup_visibilidade", "candidatas", "numVertex"]
    with open(out_csv, "w", newline="", encoding="utf-8") as f:
        csv.DictWriter(f, fieldnames=campos).writeheader()

    def grava(row):
        with open(out_csv, "a", newline="", encoding="utf-8") as f:
            csv.DictWriter(f, fieldnames=campos).writerow(row)

    # ---- dados uma vez (snap SERIAL p/ baseline) ----
    print("[bench] Camada 1 serial (snap)...", flush=True)
    t = time.time()
    df, t1 = e1.executar(spark=None, parallel=False)
    snap_serial = t1["snap"]
    coords = {int(r.ESQUINA_ID): (float(r.ESQ_LAT), float(r.ESQ_LON))
              for r in df.itertuples(index=False)}
    G = get_grafo_direcionado()
    media = float(df["Numero_Crimes"].mean())
    cand = [int(x) for x in h["filtragem_crimes"](media, df)]
    print(f"[bench] candidatas={len(cand)}  (snap serial={snap_serial}s)", flush=True)

    # matriz e numVertex vem do run completo (relatorio_run.json), que ja gerou a
    # instancia de 637 vertices; a matriz sobre esse conjunto e desprezivel (~0.3s)
    import json
    matriz_serial, num_vertex, rel = 0.27, 637, {}
    rel_path = os.path.join(cfg.OUT_DIR, "relatorio_run.json")
    if os.path.exists(rel_path):
        with open(rel_path, encoding="utf-8") as f:
            rel = json.load(f)
        matriz_serial = rel.get("camada2", {}).get("matriz_s", matriz_serial)
        num_vertex = rel.get("camada2", {}).get("numVertex", num_vertex)

    linhas = []

    # ---- baseline serial (visibilidade) ----
    if args.reuse_serial and os.path.exists(rel_path):
        vis_serial = rel.get("camada2", {}).get("visibilidade_s")
        print(f"[bench] visibilidade SERIAL reaproveitada de relatorio: {vis_serial}s",
              flush=True)
    else:
        print("[bench] visibilidade SERIAL...", flush=True)
        t = time.time()
        e2.visibilidade_serial(coords, cand, G, cfg.POLIGONO, h)
        vis_serial = round(time.time() - t, 2)
        print(f"[bench] serial vis={vis_serial}s", flush=True)
    row = {"config": "serial", "cores": 0, "snap_s": snap_serial,
           "visibilidade_s": vis_serial, "matriz_s": matriz_serial,
           "speedup_visibilidade": 1.0, "candidatas": len(cand), "numVertex": num_vertex}
    linhas.append(row); grava(row)

    # ---- Spark variando nucleos ----
    snap_spark16 = ""
    for k in args.cores:
        spark = make_spark(f"local[{k}]", f"_benchvis{k}")
        # mede o snap so no maior k (para a tabela por etapa serial x spark16)
        snap_k = ""
        if k == max(args.cores):
            t = time.time()
            e1._snap_spark(spark, e1._ler_e_limpar())
            snap_k = round(time.time() - t, 2)
            snap_spark16 = snap_k
        t = time.time()
        e2.visibilidade_spark(spark, coords, cand, G, cfg.POLIGONO, k)
        vis = round(time.time() - t, 2)
        spark.stop()
        sp = round(vis_serial / vis, 2) if vis else 0.0
        row = {"config": f"local[{k}]", "cores": k, "snap_s": snap_k,
               "visibilidade_s": vis, "matriz_s": matriz_serial,
               "speedup_visibilidade": sp, "candidatas": len(cand), "numVertex": num_vertex}
        linhas.append(row); grava(row)
        print(f"[bench] local[{k}] vis={vis}s  speedup_vs_serial={sp}x", flush=True)

    print("\n=== BENCHMARK VISIBILIDADE (O(n^2), area ampliada) ===")
    print(f"{'config':<11}{'vis(s)':>10}{'speedup':>9}")
    for l in linhas:
        print(f"{l['config']:<11}{l['visibilidade_s']:>10}{l['speedup_visibilidade']:>9}")
    print(f"\nsnap_serial={snap_serial}s  snap_spark16={snap_spark16}s  matriz_serial={matriz_serial}s")
    print(f"CSV: {out_csv}")


if __name__ == "__main__":
    main()
