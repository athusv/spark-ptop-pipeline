"""
CAMADA 2 - Geracao da instancia (logica real do cop-middleware/instance_novo).

Reproduz fielmente encontrar_esquinas_visiveis_poligono + graph_txt_alt, mas:
  - usa o grafo do gpickle (offline) em vez de ox.graph_from_place;
  - paraleliza no Spark os dois trechos O(n^2):
        (1) grafo de visibilidade  (gargalo: nearest_nodes + pares + angulo)
        (2) matriz de distancias   (haversine * 1.25)
  - MDS (Conjunto_Dominante/ILP) e redistribuicao seguem SERIAIS (reuso direto).

As versoes serial e Spark produzem resultado identico (mesmos helpers).
"""

from __future__ import annotations

import json
import time

from geopy.distance import geodesic

from spark_ptop import config as cfg
from spark_ptop.common import get_grafo_direcionado, helpers, setup_env

RAIO_M = 250
BASE_ID = -1


# --------------------------------------------------------------------------- visibilidade (1 esquina)
def _visiveis_de(esquina_id, coords, candidatas, G, poligono, calculate_angle, ponto_dentro_poligono, raio=RAIO_M):
    """Replica o corpo do loop de visibilidade do instance_novo para 1 esquina.
    Retorna a lista de visiveis (ou [-1]) OU None se a esquina nao esta no poligono."""
    import osmnx as ox

    lat1, lon1 = coords[esquina_id]
    if not ponto_dentro_poligono(poligono, (lat1, lon1)):
        return None

    try:
        node = ox.distance.nearest_nodes(G, lon1, lat1)
        lat1, lon1 = G.nodes[node]["y"], G.nodes[node]["x"]
        viz = list(G.successors(node)) + list(G.predecessors(node))
        apoios = [(G.nodes[v]["y"], G.nodes[v]["x"]) for v in viz]
    except Exception:
        apoios = []

    dentro_raio = []
    for o in candidatas:
        if o == esquina_id:
            continue
        lat3, lon3 = coords[o]
        if ponto_dentro_poligono(poligono, (lat3, lon3)):
            if geodesic((lat1, lon1), (lat3, lon3)).meters <= raio:
                dentro_raio.append(o)

    visiveis = []
    for o in dentro_raio:
        lat3, lon3 = coords[o]
        for ap in apoios:
            if calculate_angle((lat1, lon1), ap, (lat3, lon3), esquina_id, o):
                if o not in visiveis and o != esquina_id and ponto_dentro_poligono(poligono, (lat3, lon3)):
                    visiveis.append(o)
    return visiveis if visiveis else [-1]


def _simetria(lista):
    """Garante simetria de visibilidade (igual instance_novo)."""
    vis_map = {eid: (v if v != [-1] else []) for eid, v in lista}
    for obs, vistos in list(vis_map.items()):
        for vid in vistos:
            if vid != -1 and vid in vis_map and obs not in vis_map[vid]:
                vis_map[vid].append(obs)
    return [[eid, (vis_map[eid] if vis_map[eid] else [-1])] for eid, _ in lista]


def visibilidade_serial(coords, candidatas, G, poligono, h, raio=RAIO_M):
    lista = []
    for eid in candidatas:
        v = _visiveis_de(eid, coords, candidatas, G, poligono,
                         h["calculate_angle"], h["ponto_dentro_poligono"], raio)
        if v is not None:
            lista.append([eid, v])
    return _simetria(lista)


def visibilidade_spark(spark, coords, candidatas, G, poligono, n_part, raio=RAIO_M):
    sc = spark.sparkContext
    bc_coords = sc.broadcast(coords)
    bc_cand = sc.broadcast(candidatas)
    bc_G = sc.broadcast(G)
    bc_pol = sc.broadcast(poligono)
    bc_raio = sc.broadcast(raio)

    def _worker(eid):
        from spark_ptop.common import vis_helpers as _h
        from spark_ptop.etapa2_geracao import _visiveis_de as _vd
        hh = _h()
        v = _vd(eid, bc_coords.value, bc_cand.value, bc_G.value, bc_pol.value,
                hh["calculate_angle"], hh["ponto_dentro_poligono"], bc_raio.value)
        return (eid, v)

    pares = (sc.parallelize(candidatas, n_part).map(_worker)
             .filter(lambda x: x[1] is not None).collect())
    lista = [[eid, v] for eid, v in pares]
    return _simetria(lista)


# --------------------------------------------------------------------------- matriz de distancias
def _coord_vert(vid, coords, base):
    return tuple(base) if vid == BASE_ID else coords[vid]


def matriz_serial(ordem, coords, base, haversine):
    n = len(ordem)
    M = [[0.0] * n for _ in range(n)]
    for i in range(n):
        ci = _coord_vert(ordem[i], coords, base)
        for j in range(n):
            if i == j:
                continue
            cj = _coord_vert(ordem[j], coords, base)
            try:
                M[i][j] = haversine(ci[0], ci[1], cj[0], cj[1]) * 1.25
            except Exception:
                M[i][j] = geodesic(ci, cj).meters
    return M


def matriz_spark(spark, ordem, coords, base, n_part):
    sc = spark.sparkContext
    pts = [_coord_vert(v, coords, base) for v in ordem]
    bc_pts = sc.broadcast(pts)
    n = len(ordem)

    def _row(i):
        # haversine inline (identico ao filter_novo) -> sem imports pesados por task
        from math import radians, sin, cos, sqrt, atan2

        def hav(la1, lo1, la2, lo2):
            R = 6371.0
            la1, lo1, la2, lo2 = map(radians, (la1, lo1, la2, lo2))
            a = sin((la2 - la1) / 2) ** 2 + cos(la1) * cos(la2) * sin((lo2 - lo1) / 2) ** 2
            return R * (2 * atan2(sqrt(a), sqrt(1 - a))) * 1000

        pts = bc_pts.value
        ci = pts[i]
        linha = []
        for j in range(len(pts)):
            linha.append(0.0 if i == j else hav(ci[0], ci[1], pts[j][0], pts[j][1]) * 1.25)
        return (i, linha)

    rows = sc.parallelize(range(n), n_part).map(_row).collect()
    rows.sort(key=lambda x: x[0])
    return [r for _, r in rows]


# --------------------------------------------------------------------------- orquestracao
def executar(spark, df_ID_agrupado, parallel=True, n_part=16):
    setup_env()
    h = helpers()
    tempos = {}

    media = float(df_ID_agrupado["Numero_Crimes"].mean())
    candidatas = [int(x) for x in h["filtragem_crimes"](media, df_ID_agrupado)]
    tempos["candidatas"] = len(candidatas)

    coords = {int(r.ESQUINA_ID): (float(r.ESQ_LAT), float(r.ESQ_LON))
              for r in df_ID_agrupado.itertuples(index=False)}
    G = get_grafo_direcionado()

    # ---- (1) VISIBILIDADE ----
    t = time.time()
    if parallel:
        lista_sim = visibilidade_spark(spark, coords, candidatas, G, cfg.POLIGONO, n_part)
    else:
        lista_sim = visibilidade_serial(coords, candidatas, G, cfg.POLIGONO, h)
    tempos["visibilidade_s"] = round(time.time() - t, 2)

    # ---- (2) MDS + redistribuicao + montagem (serial, reuso direto) ----
    vel = cfg.VELOCIDADE / 2.0   # instance_novo faz vel/2
    t = time.time()
    import os
    os.makedirs(cfg.OUT_DIR, exist_ok=True)
    output_path, denorm_path = h["graph_txt_alt"](
        [list(x) for x in lista_sim], df_ID_agrupado,
        os.path.join(cfg.OUT_DIR, "output.txt"),
        os.path.join(cfg.OUT_DIR, "denormalize.txt"),
        cfg.BASE, cfg.TMAX, cfg.TPROT, cfg.QTD_VEICULOS, vel,
        os.path.join(cfg.OUT_DIR, "instancia_tmp.txt"),
        None, [], False,
    )
    tempos["mds_redist_montagem_s"] = round(time.time() - t, 2)

    with open(output_path, encoding="utf-8") as f:
        out = json.load(f)
    with open(denorm_path, encoding="utf-8") as f:
        denorm = json.load(f)
    ordem = [int(orig) for orig, _ in denorm["id_normalizado_para_original"]]

    # ---- (3) MATRIZ DE DISTANCIAS ----
    # numVertex e pequeno apos o MDS (dezenas), entao o calculo serial e
    # instantaneo; paraleliza-lo no Spark so adiciona overhead de job. Mantemos
    # matriz_spark() disponivel apenas para o benchmark demonstrar esse ponto.
    t = time.time()
    M = matriz_serial(ordem, coords, cfg.BASE, h["haversine"])
    tempos["matriz_s"] = round(time.time() - t, 2)

    # instancia final (scores do graph_txt_alt + matriz da Camada 2)
    instancia = {
        "numVertex": out["numVertex"],
        "maxTime": out["maxTime"],
        "protectionTime": out["protectionTime"],
        "vehicleTypes": out["vehicleTypes"],
        "speed": out["speed"],
        "scoresVertex": out["scoresVertex"],
        "costsDistance": M,
    }
    with open(cfg.INSTANCIA_JSON, "w", encoding="utf-8") as f:
        json.dump(instancia, f, indent=4)
    with open(cfg.DENORM_JSON, "w", encoding="utf-8") as f:
        json.dump(denorm, f, indent=4)

    tempos["numVertex"] = instancia["numVertex"]
    return cfg.INSTANCIA_JSON, cfg.DENORM_JSON, instancia, tempos
