"""
CAMADA 1 - Ingestao + enriquecimento (Spark).

Replica fielmente o /api/process_database do cop-middleware (app.py):
  CSV -> limpeza -> snap crime->esquina (CityHub) -> pontuacao -> agrupa por esquina
                    ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                    parte mais cara (dezenas de milhares de crimes) -> Spark

Saida: df_ID_agrupado (pandas) com as mesmas colunas que o instance_novo espera
(ESQUINA_ID, ESQUINA, ESQ_LAT, ESQ_LON, Numero_Crimes, CIDADE_FATO, ...).

A versao serial (parallel=False) faz o mesmo snap num loop pandas, para o benchmark.
"""

from __future__ import annotations

import time

import pandas as pd

from spark_ptop import config as cfg
from spark_ptop.common import get_cityhub, helpers, setup_env

_COLS = ["ID_CVP", "DATA_HORA_FATO", "ENDERECO_FATO", "BAIRRO_FATO",
         "CIDADE_FATO", "NATUREZA_FATO", "LATITUDE", "LONGITUDE"]


def _ler_e_limpar() -> pd.DataFrame:
    """CSV -> dedup -> coords validas -> recorte da cidade (igual ao app.py)."""
    df = pd.read_csv(cfg.CSV_CRIMES, delimiter=";", quotechar='"', low_memory=False)
    df.columns = [c.strip() for c in df.columns]

    # CIDADE_FATO aparece duplicada -> mantem a 1a ocorrencia de cada coluna
    def primeira(col):
        for c in df.columns:
            if c == col or c.startswith(col):
                return c
        raise KeyError(col)

    sel = {c: primeira(c) for c in _COLS if c != "ENDERECO_FATO"}
    out = df[list(sel.values())].copy()
    out.columns = list(sel.keys())
    out["ENDERECO_FATO"] = df[primeira("ENDERECO_FATO")] if any(
        c.startswith("ENDERECO_FATO") for c in df.columns) else out["BAIRRO_FATO"]

    out = out.drop_duplicates(subset=["LATITUDE", "LONGITUDE", "DATA_HORA_FATO"])
    out["LATITUDE"] = pd.to_numeric(out["LATITUDE"], errors="coerce")
    out["LONGITUDE"] = pd.to_numeric(out["LONGITUDE"], errors="coerce")
    out = out[out["LATITUDE"].notna() & out["LONGITUDE"].notna()]
    out = out[out["CIDADE_FATO"] == cfg.CIDADE]
    return out.reset_index(drop=True)


def _pontuar_e_agrupar(df: pd.DataFrame) -> pd.DataFrame:
    """Pontuacao por decaimento temporal + agrupamento por esquina (igual app.py)."""
    h = helpers()
    df = df.copy()
    df["DATA_HORA_FATO"] = pd.to_datetime(df["DATA_HORA_FATO"], errors="coerce")
    hoje = pd.Timestamp.today()
    data_max = df.loc[df["DATA_HORA_FATO"] <= hoje, "DATA_HORA_FATO"].max()
    data_ref = pd.to_datetime(data_max.strftime("%Y-%m-%d"))

    mult = cfg.MULTIPLICADORES
    df["PONTUAÇÃO"] = df.apply(  # noqa: RUF001
        lambda r: h["calcular_pontuacao"](r["DATA_HORA_FATO"], data_ref,
                                          mult.get(r["NATUREZA_FATO"], 1.0)),
        axis=1,
    )
    soma = df.groupby("ESQUINA_ID")["PONTUAÇÃO"].sum()  # noqa: RUF001
    df["Numero_Crimes"] = df["ESQUINA_ID"].map(soma).fillna(0)
    df_ID_agrupado = df.groupby("ESQUINA_ID").first().reset_index()
    return df_ID_agrupado


# --------------------------------------------------------------------------- snap
def _snap_serial(df: pd.DataFrame) -> pd.DataFrame:
    cg = get_cityhub()
    ids, esq, lat, lon = [], [], [], []
    for la, lo in zip(df["LATITUDE"].tolist(), df["LONGITUDE"].tolist()):
        v = cg.query_point_in_city_mesh(la, lo, return_nearest_index=True)
        coord = cg.city_vert_list[v]
        ids.append(int(v)); esq.append(coord); lat.append(coord[0]); lon.append(coord[1])
    df = df.copy()
    df["ESQUINA_ID"] = ids
    df["ESQUINA"] = esq
    df["ESQ_LAT"] = lat
    df["ESQ_LON"] = lon
    return df


def _snap_spark(spark, df: pd.DataFrame) -> pd.DataFrame:
    from pyspark.sql.types import (StructType, StructField, LongType, DoubleType)

    df = df.reset_index(drop=True)
    df["ROWID"] = range(len(df))
    # limita o numero de CityHubs construidos em paralelo (memoria)
    sdf = spark.createDataFrame(df[["ROWID", "LATITUDE", "LONGITUDE"]]).repartition(cfg.SNAP_PARTITIONS)

    schema = StructType([
        StructField("ROWID", LongType()),
        StructField("ESQUINA_ID", LongType()),
        StructField("ESQ_LAT", DoubleType()),
        StructField("ESQ_LON", DoubleType()),
    ])

    def _snap_iter(it):
        from spark_ptop.common import get_cityhub as _gc
        cg = _gc()
        for pdf in it:
            ids, la, lo = [], [], []
            for a, b in zip(pdf["LATITUDE"].tolist(), pdf["LONGITUDE"].tolist()):
                v = cg.query_point_in_city_mesh(a, b, return_nearest_index=True)
                c = cg.city_vert_list[v]
                ids.append(int(v)); la.append(c[0]); lo.append(c[1])
            yield pd.DataFrame({"ROWID": pdf["ROWID"].tolist(),
                                "ESQUINA_ID": ids, "ESQ_LAT": la, "ESQ_LON": lo})

    enr = sdf.mapInPandas(_snap_iter, schema=schema).toPandas()
    out = df.merge(enr, on="ROWID").drop(columns=["ROWID"])
    out["ESQUINA"] = list(zip(out["ESQ_LAT"], out["ESQ_LON"]))
    return out


def executar(spark=None, parallel=True):
    """Roda a Camada 1. Se parallel, usa Spark no snap (spark obrigatorio)."""
    setup_env()
    t0 = time.time()
    base = _ler_e_limpar()
    t_read = time.time() - t0

    t1 = time.time()
    enr = _snap_spark(spark, base) if parallel else _snap_serial(base)
    t_snap = time.time() - t1

    t2 = time.time()
    df_ID_agrupado = _pontuar_e_agrupar(enr)
    t_grp = time.time() - t2

    tempos = {"leitura_limpeza": round(t_read, 2), "snap": round(t_snap, 2),
              "pontuacao_agrupamento": round(t_grp, 2),
              "crimes": len(base), "esquinas": len(df_ID_agrupado)}
    return df_ID_agrupado, tempos
