# Paralelização com Apache Spark de um *pipeline* de geração de instâncias para roteamento de patrulhamento policial

Projeto final da disciplina **Gerenciamento de Dados em Larga Escala**.

Este trabalho reescreve, sobre o **Apache Spark**, um *pipeline* real de pré-processamento
que transforma um histórico de ocorrências criminais de Maceió-AL em uma instância do
*Police Team Orienteering Problem* (PTOP). A lógica de domínio é preservada integralmente;
o Spark apenas **distribui as etapas custosas** (ingestão/*snap* e a construção do grafo de
visibilidade, de complexidade quadrática), permitindo avaliar ingestão, volume,
particionamento, paralelismo e escalabilidade sobre **dados reais**.

O artigo completo está em [`artigo/main.pdf`](artigo/main.pdf).

> ⚠️ **Dados sensíveis e componentes privados** não estão neste repositório, por questões
> éticas e de privacidade. O que é reproduzível e o que ficou de fora está justificado em
> **[ARTEFATOS.md](ARTEFATOS.md)**.

## Principais resultados

Área ampliada de Maceió · 30.647 ocorrências → 1.581 candidatas → instância de 637 vértices.

| Métrica | Resultado |
|---|---|
| Visibilidade O(n²): serial → Spark local[16] | 394,9 s → 68,5 s (**5,8×**) |
| Escalabilidade interna (local[1] → local[16]) | **5,1×** |
| *Crossover* (o *speedup* cresce com n) | 3,1× (n=500) → 6,9× (n=2.000) |
| Ganho fim-a-fim da geração | **1,45×** (limitado pela etapa serial de seleção — Lei de Amdahl) |

## Estrutura

```
.
├── artigo/              Artigo SBC (fonte LaTeX + PDF) e gerador de figuras
│   ├── main.tex / main.pdf
│   ├── refs.bib, sbc-template.sty
│   ├── gerar_figuras.py
│   └── figuras/         Figuras do artigo (.pdf e .png)
├── spark_ptop/          Pipeline PySpark (a contribuição deste trabalho)
│   ├── config.py        Configuração (polígono, parâmetros, caminhos)
│   ├── common.py        Sessão Spark, singletons (CityHub, grafo), helpers
│   ├── etapa1_ingestao.py   Camada 1: CSV → limpeza → snap (mapInPandas) → pontuação
│   ├── etapa2_geracao.py    Camada 2: visibilidade (RDD+broadcast) → MDS → matriz
│   ├── etapa3_execucao.py   Camada 3: distribuição do solver ILS
│   ├── run.py               Orquestrador (--serial | --master local[k] | --no-ils)
│   ├── benchmark_vis.py     Escalabilidade da visibilidade por núcleos
│   ├── benchmark_crossover.py  Estudo de crossover (speedup × n)
│   ├── bench_one.py         Medição isolada (1 config por processo)
│   ├── DECISOES.md          Decisões técnicas
│   └── RESULTADOS.md        Resultados consolidados
├── saida/               Resultados AGREGADOS/ANONIMIZADOS (versionáveis)
│   ├── benchmark.csv, crossover.csv, bench_verif.csv
│   ├── instancia.json       Instância gerada (escores + matriz, sem PII)
│   └── relatorio_run.json
├── requirements.txt
├── ARTEFATOS.md         O que é reproduzível, o que ficou de fora e por quê
└── .gitignore
```

## Reprodutibilidade

**Sem os componentes privados** (só com este repositório), é possível:

```bash
pip install matplotlib
python artigo/gerar_figuras.py     # regenera as figuras a partir dos CSVs em saida/
```

e recompilar o artigo (`pdflatex` + `bibtex` em `artigo/`).

**Execução fim-a-fim** (Camadas 1–3) requer, além deste repositório, o gerador de
instâncias `cop-middleware` e a base CVP — ambos privados (ver [ARTEFATOS.md](ARTEFATOS.md)).
Com eles disponíveis:

```bash
python -m spark_ptop.run --serial --no-ils          # baseline serial (geração)
python -m spark_ptop.run --master local[16] --no-ils # geração distribuída
python -m spark_ptop.benchmark_vis --reuse-serial --cores 2 4 8 16
python -m spark_ptop.benchmark_crossover
```

## Créditos

O *pipeline* de geração de instâncias (`cop-middleware`) foi desenvolvido por José Janio
M. de Castro Junior em projeto de iniciação científica do qual o autor participou, no
âmbito do Programa Coruja (parceria com a SSP-AL). Este trabalho é a camada de
paralelização em Spark sobre aquele gerador.
