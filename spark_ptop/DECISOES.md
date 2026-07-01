# Pipeline PTOP + Apache Spark — Decisões técnicas

Documento de apoio ao artigo. Registra o que a pipeline faz e por quê.

## Objetivo

Pegar o **gerador de instâncias real** do TCC (serviço `cop-middleware`) — que transforma
o histórico de crimes (CVP 2019–2024) em uma instância do *Cooperative/Team Orienteering
Problem* e a resolve com um ILS em C++ — e **trazê-lo para o Apache Spark**, paralelizando
as etapas pesadas **sem alterar o resultado**. A instância usa uma **área ampliada de
Maceió** (polígono maior → mais candidatas dentro da região → mais trabalho real na
visibilidade O(n²)), evidenciando melhor o ganho da paralelização.

Não foi adicionada lógica nova de modelagem: as funções de domínio são as mesmas do
`cop-middleware/misc` (`CityHubLib`, `filter_novo`, `instance_novo`); o Spark apenas
distribui os laços caros.

## Arquitetura (3 camadas)

| Camada | O que faz | Origem da lógica | Paralelização |
|--------|-----------|------------------|---------------|
| 1 — Ingestão | CSV → limpeza → **snap crime→esquina (CityHub)** → pontuação por decaimento temporal → agrupamento por esquina (`df_ID_agrupado`) | `app.py /process_database` | Spark no snap (`mapInPandas`) |
| 2 — Geração | **grafo de visibilidade** (ângulo, raio 250 m) → **conjunto dominante mínimo** (ILP/PuLP) → redistribuição de pontuação → **matriz de distâncias** (`haversine × 1.25`) → `instancia.json` | `instance_novo.encontrar_esquinas_visiveis_poligono` + `graph_txt_alt` | Spark na visibilidade (RDD) e na matriz; ILP/redistribuição seriais |
| 3 — Execução | resolve a instância com o ILS COP (binário C++) | `executar_parelelo.sh` / `app.py` | Spark distribui as instâncias (1 por tarefa) em vez dos lotes do bash |

## Decisões

- **D1 — Grafo offline (gpickle).** O `instance_novo` original baixa o grafo via
  `osmnx.graph_from_place` (Overpass, instável/sem rede no ambiente). Usamos o
  `graphs/maceio.gpickle` já presente — é um `pickle` puro do mesmo grafo. O CityHub
  carrega-o e o converte para não-direcionado; como a visibilidade precisa de
  `successors/predecessors`, carregamos **também** o gpickle cru (MultiDiGraph direcionado).
- **D2 — Distância = `haversine × 1.25`.** É exatamente o cálculo do `graph_txt_alt` real
  (fator de sinuosidade), não roteamento viário. Mantido idêntico.
- **D3 — CityHub por processo (singleton).** A construção da malha refinada
  (`EDGE_LENGTH_THRESHOLD = 5`, como no `app.py`) custa ~12 s e gera ~400 k vértices +
  BallTree. Cada worker constrói uma vez e reaproveita.
- **D4 — `networkx ≥ 3`.** `nx.read_gpickle` foi removido; aplicamos um *monkeypatch*
  (`pickle.load`) sem editar o `cop-middleware`. As funções de `osmnx` usadas
  (`great_circle`, `euclidean`, `nearest_nodes`) existem na 2.x.
- **D5 — Resultado idêntico serial × Spark.** As versões Spark chamam os mesmos helpers
  (`calculate_angle`, `ponto_dentro_poligono`, `haversine`, `query_point_in_city_mesh`);
  o `--serial` é o baseline de comparação.
- **D6 — ILS via WSL.** O binário `main` é ELF (Linux); roda em `wsl bash -lc "./main …"`.

## Onde o Spark realmente ganha (Amdahl)

- **Visibilidade (Camada 2):** trecho **O(n²)** sobre as esquinas candidatas
  (`nearest_nodes` + pares dentro do raio + ângulo). É o **gargalo** e o principal alvo de
  escalabilidade.
- **Snap (Camada 1):** o cálculo em si é barato; o custo é a construção do CityHub. Bom
  para a discussão de **ingestão/volume**, mas dominado por *setup* (não escala em speedup).
- **Matriz (Camada 2):** `numVertex` é pequeno após o MDS (algumas centenas), e cada par é
  barato, então é quase instantânea — calculada serial, sem ganho em paralelizar.

Essa análise (gargalo real vs. partes baratas, lei de Amdahl) é, em si, um resultado a
discutir no artigo.

## Configuração da instância (`config.py`)

Polígono da **área ampliada de Maceió** (16 vértices, em `POLIGONO`), base fixa,
`maxTime = 360`, `protectionTime = 180`, `vehicleTypes = [1]`, velocidade `2`
(o `instance_novo` divide por 2 → 1 km/h no JSON).

## Como rodar

```bash
python -m spark_ptop.run                 # pipeline completa (local[*]) + ILS
python -m spark_ptop.run --serial        # baseline serial
python -m spark_ptop.run --master local[4] --no-ils
python -m spark_ptop.benchmark_vis --reuse-serial --cores 2 4 8 16   # escalabilidade -> saida/benchmark.csv
python -m spark_ptop.benchmark_crossover # crossover (serial x Spark variando n)
```
