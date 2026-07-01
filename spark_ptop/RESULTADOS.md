# Resultados e material para o artigo

Material consolidado do experimento **PTOP + Apache Spark** (paralelização do gerador de
instâncias real do TCC com Spark). Acompanha `DECISOES.md` (decisões técnicas). Os números
abaixo são os reportados no artigo (`artigo/main.pdf`), sobre a **área ampliada de Maceió**.

---

## 1. Contexto e problema

Otimização de rotas de patrulhamento da Polícia Militar modelada como **Police Team
Orienteering Problem (PTOP)**: dado um histórico de crimes, selecionar pontos (esquinas) e
construir rotas de viaturas que maximizam a "pontuação" coberta dentro de um limite de
tempo. O solver é um **ILS (Iterated Local Search)** em C++.

A geração de uma instância a partir do dado bruto envolve etapas custosas (snap dos crimes
na malha viária, grafo de visibilidade O(n²), conjunto dominante mínimo via ILP, matriz de
distâncias). O experimento traz esse gerador **real** (serviço `cop-middleware`) para o
**Apache Spark**, paralelizando os trechos pesados sem alterar o resultado.

## 2. Dataset (dado real)

- Fonte: `CVP_INTELIGENCIA_2019_2024.csv` — boletins de crime (CVP) de Alagoas, 2019–2024.
  **Dado sensível: não versionado** (ver `.gitignore`).
- Codificação **UTF-8**; separador `;`.
- Registros brutos lidos: **50.154**.
- Após limpeza (dedup por lat/lon/data, coords válidas) e recorte de **Maceió**: **30.647** crimes.
- Pontuação por **decaimento temporal** (referência = data máxima do dataset).

## 3. Metodologia / pipeline (3 camadas)

Ambiente: Intel Core i5-12500H (12 núcleos físicos / 16 lógicos), 16 GB RAM, Windows 11;
PySpark 4.1 em `local[k]`; Java 21; Python 3.11. Grafo viário de Maceió pré-baixado
(`maceio.gpickle`) — execução **offline**.

| Camada | Processamento | Paralelização Spark |
|--------|---------------|---------------------|
| 1 — Ingestão | CSV → limpeza → **snap crime→esquina** (CityHub/BallTree) → pontuação → agrupa por esquina | `mapInPandas` no snap (limitado a 4 partições por memória) |
| 2 — Geração | **grafo de visibilidade** (ângulo, raio 250 m) → **MDS** (ILP/PuLP) → redistribuição → matriz (`haversine×1.25`) | `RDD.map` na visibilidade (O(n²)); MDS e matriz seriais |
| 3 — Execução | resolve com o ILS COP (C++) | distribui instâncias entre workers |

Equivalência serial × Spark garantida: as duas vias chamam os **mesmos** helpers do
`cop-middleware/misc`, apenas distribuídos.

## 4. Instância gerada (área ampliada de Maceió)

- Esquinas (após snap+agrupamento): **7.811**
- Candidatas (Numero_Crimes ≥ média): **1.581**
- Vértices da instância final (após MDS): **numVertex = 637**

## 5. Tempo por etapa (geração: serial × Spark local[16], em s)

Fonte: `saida/benchmark.csv`, `saida/relatorio_run.json`.

| Etapa | Serial | Spark local[16] |
|-------|-------:|----------------:|
| C1 — snap | 9,78 | 32,88 |
| C2 — visibilidade | 394,88 | 68,46 |
| C2 — conj. dominante + redistribuição | 571,33 | 571,33 |
| C2 — matriz | 0,27 | 0,27 |
| **Total (geração)** | **976,26** | **672,94** |

Visibilidade acelera **5,8×**, mas o fim-a-fim fica em **1,45×**: o MDS serial (~571 s)
torna-se a fração serial dominante (Lei de Amdahl).

## 6. Escalabilidade da visibilidade (variando núcleos)

Fonte: `saida/benchmark.csv` e `saida/bench_verif.csv` (serial e local[1] remedidos em
processos dedicados, para um baseline fidedigno). n = 1.581 candidatas.

| Config | Visibilidade (s) | Speedup vs serial | Speedup vs local[1] |
|--------|-----------------:|------------------:|--------------------:|
| serial    | 394,88 | 1,00× | —     |
| local[1]  | 350,32 | 1,13× | 1,00× |
| local[2]  | 180,00 | 2,19× | 1,95× |
| local[4]  | 110,88 | 3,56× | 3,16× |
| local[8]  | 84,05  | 4,70× | 4,17× |
| local[16] | 68,46  | 5,77× | 5,12× |

Já com 1 núcleo o Spark iguala o serial (worker ~13% mais rápido que o laço Pandas, por
menor pressão de memória/GC). Daí escala quase linear em poucos núcleos e satura nos
maiores, quando o overhead de coordenação passa a pesar.

## 7. Crossover (escalabilidade × tamanho do problema)

Fonte: `saida/crossover.csv`. Visibilidade serial × Spark local[16] variando n.

| n candidatas | Serial (s) | Spark local[16] (s) | Speedup |
|-------------:|-----------:|--------------------:|--------:|
| 500   | 125,07 | 40,71  | 3,07× |
| 1.000 | 233,16 | 48,55  | 4,80× |
| 2.000 | 726,29 | 105,33 | 6,90× |

O speedup **cresce com n**: como o serial é O(n²) e o Spark amortiza seu overhead fixo
sobre mais trabalho, a vantagem da distribuição aumenta com o tamanho do problema.

## 8. Discussão (Amdahl / overhead)

- **Visibilidade O(n²)** é o gargalo e o alvo legítimo: escala bem (5,8× em 16 núcleos) e
  sua vantagem cresce com n.
- **Snap** é *setup-bound* (construir o CityHub por worker), então fica mais lento no Spark.
- **Matriz** é pequena após o MDS → serial instantânea.
- **MDS** (ILP, serial, ~571 s) vira o novo teto: acelerar o gargalo desloca o limite para
  a maior etapa que permanece serial (Lei de Amdahl) → fim-a-fim limitado a 1,45×.

## 9. Reprodutibilidade

```bash
python -m spark_ptop.run                                  # pipeline completa (local[*]) + ILS
python -m spark_ptop.run --serial --no-ils                # baseline serial (geração)
python -m spark_ptop.benchmark_vis --reuse-serial --cores 2 4 8 16   # escalabilidade
python -m spark_ptop.benchmark_crossover                  # crossover
python artigo/gerar_figuras.py                            # figuras do artigo
```

Artefatos **agregados/anonimizados** em `saida/` (versionáveis): `instancia.json`,
`denorm.json`, `relatorio_run.json`, `benchmark.csv`, `crossover.csv`, `bench_verif.csv`.
**Não versionar**: `CVP_INTELIGENCIA_2019_2024.csv` e `saida/df_ID_agrupado.csv` (contêm
dados sensíveis: endereços, coordenadas, narrativas).
