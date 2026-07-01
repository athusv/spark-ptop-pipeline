"""
Utilidades compartilhadas: setup de ambiente, carregamento do CityHub/grafo e
reexport das funcoes REAIS do cop-middleware (misc/*), sem alterar aquele codigo.

A construcao do CityHub e cara (~12s no threshold=5), entao usamos um singleton
por processo (driver e cada worker Spark constroem 1x e reaproveitam).
"""

from __future__ import annotations

import os
import pickle
import sys

from spark_ptop import config as cfg


def setup_env():
    """Variaveis de ambiente para PySpark e import dos pacotes (driver e workers)."""
    os.environ.setdefault("JAVA_HOME", cfg.JAVA_HOME)
    os.environ.setdefault("HADOOP_HOME", cfg.HADOOP_HOME)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    os.environ.setdefault("PYTHONIOENCODING", "utf-8")
    # garante import de spark_ptop e misc no driver e nos workers (via PYTHONPATH)
    for p in (cfg.BASE_DIR, cfg.COP_DIR):
        if p not in sys.path:
            sys.path.insert(0, p)
    # idempotente: so adiciona BASE_DIR/COP_DIR se ainda nao estiverem no
    # PYTHONPATH (evita crescimento sem limite quando setup_env e chamado varias
    # vezes -> no Windows o env var estoura 32767 chars e o worker Spark falha).
    sep = os.pathsep
    atual = os.environ.get("PYTHONPATH", "")
    partes = atual.split(sep) if atual else []
    for p in (cfg.COP_DIR, cfg.BASE_DIR):
        if p not in partes:
            partes.insert(0, p)
    os.environ["PYTHONPATH"] = sep.join(partes)
    # networkx >= 3 removeu read_gpickle; o .gpickle e um pickle puro do grafo.
    import networkx as nx
    if not hasattr(nx, "read_gpickle"):
        nx.read_gpickle = lambda p: pickle.load(open(p, "rb"))


def make_spark(master=None, app_suffix=""):
    """Cria SparkSession com o ambiente ja configurado."""
    setup_env()
    from pyspark.sql import SparkSession
    spark = (
        SparkSession.builder
        .appName(cfg.SPARK_APP_NAME + app_suffix)
        .master(master or cfg.SPARK_MASTER)
        .config("spark.driver.memory", cfg.SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", cfg.SPARK_SHUFFLE_PARTITIONS)
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# --------------------------------------------------------------------------- singletons
_CITYHUB = None
_GRAFO_DIR = None


def get_cityhub():
    """CityHub (malha refinada + BallTree) — 1 por processo."""
    global _CITYHUB
    if _CITYHUB is None:
        setup_env()
        import warnings
        warnings.filterwarnings("ignore")
        from misc.CityHubLib import CityHub
        _CITYHUB = CityHub(cfg.GPICKLE, cfg.EDGE_LENGTH_THRESHOLD)
    return _CITYHUB


def get_grafo_direcionado():
    """Grafo viario DIRECIONADO (MultiDiGraph) do gpickle — necessario para a
    visibilidade (usa successors/predecessors). O CityHub converte para
    nao-direcionado, por isso carregamos o gpickle cru aqui."""
    global _GRAFO_DIR
    if _GRAFO_DIR is None:
        _GRAFO_DIR = pickle.load(open(cfg.GPICKLE, "rb"))
    return _GRAFO_DIR


# --------------------------------------------------------------------------- reexports
def helpers():
    """Importa e devolve as funcoes reais do cop-middleware (apos setup_env)."""
    setup_env()
    from misc.filter_novo import (
        calcular_pontuacao, calculate_angle, ponto_dentro_poligono,
        haversine, filtragem_crimes,
    )
    from misc.instance_novo import (
        Conjunto_Dominante, redistribuir_pontuacao_nao_selecionadas, graph_txt_alt,
    )
    return {
        "calcular_pontuacao": calcular_pontuacao,
        "calculate_angle": calculate_angle,
        "ponto_dentro_poligono": ponto_dentro_poligono,
        "haversine": haversine,
        "filtragem_crimes": filtragem_crimes,
        "Conjunto_Dominante": Conjunto_Dominante,
        "redistribuir_pontuacao_nao_selecionadas": redistribuir_pontuacao_nao_selecionadas,
        "graph_txt_alt": graph_txt_alt,
    }


def vis_helpers():
    """Helpers LEVES para os workers da visibilidade: so filter_novo (sem pulp)."""
    setup_env()
    from misc.filter_novo import calculate_angle, ponto_dentro_poligono
    return {"calculate_angle": calculate_angle, "ponto_dentro_poligono": ponto_dentro_poligono}
