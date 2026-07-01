"""
Configuracao da pipeline PTOP + Spark.

A instancia usa uma area ampliada de Maceio (poligono maior -> mais candidatas
dentro da regiao -> mais trabalho real na visibilidade O(n^2)). A logica de geracao
e a do cop-middleware (CityHub + instance_novo). Ver plano.
"""

import os

# ---------------------------------------------------------------- caminhos
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
COP_DIR = os.path.join(BASE_DIR, "cop-middleware")
MISC_DIR = os.path.join(COP_DIR, "misc")
GPICKLE = os.path.join(COP_DIR, "graphs", "maceio.gpickle")

CSV_CRIMES = os.path.join(BASE_DIR, "CVP_INTELIGENCIA_2019_2024.csv")
OUT_DIR = os.path.join(BASE_DIR, "saida")               # artefatos da pipeline
INSTANCIA_JSON = os.path.join(OUT_DIR, "instancia.json")
DENORM_JSON = os.path.join(OUT_DIR, "denorm.json")
DF_AGRUPADO_CSV = os.path.join(OUT_DIR, "df_ID_agrupado.csv")

# ILS (binario ELF -> WSL)
ILS_DIR = os.path.join(BASE_DIR, "Algoritmo ILS COP - Janio")
ILS_BIN = "./main"
# Passar uma seed como 2o argumento faz o main rodar 1 unica execucao
# (num_execucoes=1), como o app.py do cop-middleware faz (usa "1"). Sem seed,
# o main roda 3 execucoes. Use None para 3 execucoes.
ILS_SEED = "1"

# infra
HADOOP_HOME = os.path.join(BASE_DIR, "data", "hadoop")
JAVA_HOME = r"C:\Program Files\Microsoft\jdk-21.0.11.10-hotspot"

# ---------------------------------------------------------------- cidade / grafo
CIDADE = "Maceió"
EDGE_LENGTH_THRESHOLD = 5.0     # igual ao app.py (CityHub(city, 5))

# ---------------------------------------------------------------- instancia
# Area ampliada de Maceio (poligono maior -> mais candidatas dentro -> mais
# trabalho real na visibilidade, evidenciando melhor o ganho do Spark).
# Coordenadas em [lat, lon] (convertidas do GeoJSON, que vem em [lon, lat]).
POLIGONO = [
    [-9.6555518, -35.7699466],
    [-9.6534793, -35.7455528],
    [-9.6263192, -35.7526313],
    [-9.5930452, -35.7919768],
    [-9.5755561, -35.8058968],
    [-9.5334027, -35.7949000],
    [-9.5265194, -35.7655502],
    [-9.5257385, -35.7296621],
    [-9.5374850, -35.7088409],
    [-9.5686604, -35.6913655],
    [-9.6185467, -35.6867620],
    [-9.6496621, -35.6982982],
    [-9.6698565, -35.6879684],
    [-9.6876320, -35.7319789],
    [-9.6827020, -35.7636830],
    [-9.6681573, -35.7666366],
]
BASE = [-9.6532745, -35.7261008]
TMAX = 360
TPROT = 180
QTD_VEICULOS = 1
VELOCIDADE = 2

# multiplicadores por natureza (app.py usa 1.0 como default)
MULTIPLICADORES = {}            # vazio => 1.0 para tudo

# ---------------------------------------------------------------- spark
SPARK_APP_NAME = "PTOP_Maceio_Spark"
SPARK_MASTER = "local[*]"       # benchmark sobrescreve (local[1], local[2], ...)
SPARK_DRIVER_MEMORY = "4g"
SPARK_SHUFFLE_PARTITIONS = "16"

# O snap constroi 1 CityHub (~400k vertices) por worker -> limitar particoes
# evita estouro de memoria (o snap em si e barato). A visibilidade (Camada 2)
# NAO usa CityHub, entao pode usar todos os nucleos.
SNAP_PARTITIONS = 4
