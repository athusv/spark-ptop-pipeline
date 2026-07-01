"""
Gera as figuras do artigo a partir dos CSVs em saida/.
Saida: artigo/figuras/*.pdf (vetorial, para o LaTeX) e *.png.

Fontes:
  saida/benchmark.csv   visibilidade + snap por config (serial, local[k]) na area ampliada
  saida/crossover.csv   visibilidade serial x Spark[16] variando n
"""

import csv
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SAIDA = os.path.join(BASE, "saida")
FIG = os.path.join(os.path.dirname(os.path.abspath(__file__)), "figuras")
os.makedirs(FIG, exist_ok=True)


def ler_csv(caminho):
    with open(caminho, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def salvar(fig, nome):
    for ext in ("pdf", "png"):
        fig.savefig(os.path.join(FIG, f"{nome}.{ext}"), bbox_inches="tight", dpi=160)
    plt.close(fig)
    print("ok:", nome)


# ---------------------------------------------------------------- dados de cores (benchmark.csv)
bench = ler_csv(os.path.join(SAIDA, "benchmark.csv"))
serial = next(r for r in bench if r["config"] == "serial")
spark_rows = sorted((r for r in bench if r["config"] != "serial"),
                    key=lambda r: int(r["cores"]))
vis_serial = float(serial["visibilidade_s"])
cores = [int(r["cores"]) for r in spark_rows]
vis = [float(r["visibilidade_s"]) for r in spark_rows]
vis_local16 = vis[-1]
snap_serial = float(serial["snap_s"])
snap_spark16 = float(next(r["snap_s"] for r in spark_rows if int(r["cores"]) == max(cores)))
matriz_s = float(serial["matriz_s"])


# ---------------------------------------------------------------- 1a. tempo da visibilidade vs nucleos
fig, ax = plt.subplots(figsize=(5.2, 3.2))
ax.plot(cores, vis, "o-", color="#1f4e8c", label="Spark (visibilidade)")
ax.axhline(vis_serial, ls="--", color="#c0392b", label=f"Serial ({vis_serial:.0f} s)")
for x, y in zip(cores, vis):
    ax.annotate(f"{y:.0f} s", (x, y), textcoords="offset points",
                xytext=(0, 7), fontsize=8, color="#444")
ax.set_xlabel("Núcleos (local[k])")
ax.set_ylabel("Tempo da visibilidade (s)")
ax.set_xticks(cores)
ax.set_ylim(bottom=0)
ax.grid(True, alpha=0.3)
ax.legend()
salvar(fig, "fig_tempo_cores")

# ---------------------------------------------------------------- 1b. speedup interno (vs local[1]) + ideal
vis_local1 = next(float(r["visibilidade_s"]) for r in spark_rows if int(r["cores"]) == 1)
sp_int = [vis_local1 / v for v in vis]
fig, ax = plt.subplots(figsize=(5.2, 3.2))
ax.plot(cores, sp_int, "o-", color="#1f4e8c", label="Speedup medido (vs local[1])")
ax.plot(cores, cores, ls=":", color="gray", label="Speedup ideal (linear)")
for x, y in zip(cores, sp_int):
    ax.annotate(f"{y:.1f}×", (x, y), textcoords="offset points",
                xytext=(4, -9), fontsize=8, color="#444")
ax.set_xlabel("Núcleos (local[k])")
ax.set_ylabel("Speedup (vs local[1])")
ax.set_xticks(cores)
ax.grid(True, alpha=0.3)
ax.legend()
salvar(fig, "fig_speedup_cores")


# ---------------------------------------------------------------- 2. tempo por etapa serial x Spark[16]
rotulos = ["Snap\n(Camada 1)", "Visibilidade\n(Camada 2)", "Matriz\n(Camada 2)"]
ser = [snap_serial, vis_serial, matriz_s]
spk = [snap_spark16, vis_local16, matriz_s]

x = np.arange(len(rotulos)); w = 0.38
fig, ax = plt.subplots(figsize=(5.6, 3.2))
b1 = ax.bar(x - w / 2, ser, w, label="Serial", color="#c0392b")
b2 = ax.bar(x + w / 2, spk, w, label="Spark local[16]", color="#1f4e8c")
ax.set_yscale("log")
ax.set_xticks(x); ax.set_xticklabels(rotulos)
ax.set_ylabel("Tempo (s) — escala log")
ax.bar_label(b1, fmt="%.1f", fontsize=8, padding=2)
ax.bar_label(b2, fmt="%.1f", fontsize=8, padding=2)
ax.grid(True, axis="y", alpha=0.3, which="both")
ax.legend()
salvar(fig, "fig_tempo_etapas")


# ---------------------------------------------------------------- 3. crossover (serial x Spark vs n)
cross = ler_csv(os.path.join(SAIDA, "crossover.csv"))
n = [int(r["n_candidatas"]) for r in cross]
cs = [float(r["serial_s"]) for r in cross]
cp = [float(r["spark16_s"]) for r in cross]
spd = [float(r["speedup"]) for r in cross]

fig, ax = plt.subplots(figsize=(5.6, 3.4))
ax.plot(n, cs, "o-", color="#c0392b", label="Serial")
ax.plot(n, cp, "s-", color="#1f4e8c", label="Spark local[16]")
for xi, yi, s in zip(n, cs, spd):
    ax.annotate(f"{s:.1f}×", (xi, yi), textcoords="offset points",
                xytext=(0, 8), fontsize=9, color="#444")
ax.set_ylim(top=max(cs) * 1.15)
ax.set_xlabel("Número de candidatas n")
ax.set_ylabel("Tempo da visibilidade (s)")
ax.set_title("Crossover: speedup cresce com o tamanho do problema")
ax.grid(True, alpha=0.3)
ax.legend()
salvar(fig, "fig_crossover")

print("\nFiguras em:", FIG)
