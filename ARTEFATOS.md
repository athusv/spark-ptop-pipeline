# Artefatos reprodutíveis, dados sensíveis e reprodutibilidade

> O enunciado do trabalho indica: *"Será considerado diferencial disponibilizar artefatos
> reproduzíveis (GitHub, Jupyter/Colab, Docker, etc.)"*.

Este repositório busca esse diferencial, mas dentro de um limite inegociável: **parte dos
insumos é sensível ou privada e não pode ser publicada**. Este documento explica o que foi
disponibilizado, o que foi deliberadamente omitido e como reproduzir os resultados.

## 1. O que está incluído (reproduzível)

| Artefato | Onde | Observação |
|---|---|---|
| Artigo (fonte + PDF) | `artigo/` | Compilável com `pdflatex` + `bibtex` |
| Código da pipeline PySpark | `spark_ptop/` | A contribuição avaliada nesta disciplina |
| Resultados agregados | `saida/*.csv` | Tempos e *speedups* medidos (sem PII) |
| Instância gerada | `saida/instancia.json` | Escores e matriz de distâncias, **anonimizados** |
| Relatório de execução | `saida/relatorio_run.json` | Contagens e tempos por etapa |
| Gerador de figuras | `artigo/gerar_figuras.py` | Reproduz as figuras a partir dos CSVs |

Ou seja: **todos os números e figuras do artigo podem ser reconferidos** a partir dos CSVs
agregados, sem acesso a nenhum dado sensível.

## 2. O que NÃO está incluído — e por quê

| Item omitido | Motivo |
|---|---|
| `CVP_INTELIGENCIA_2019_2024.csv` (base bruta) | **Dado sensível**: contém endereços, coordenadas exatas e narrativas de ocorrências (vítimas). Divulgação vedada por questões éticas e legais. |
| `saida/df_ID_agrupado.csv` (intermediário) | Deriva do dado bruto e ainda carrega endereços e coordenadas. |
| `cop-middleware/` (gerador de instâncias) | **Componente privado** do projeto de pesquisa (Programa Coruja / parceria SSP-AL), não autorizado para redistribuição pública. |
| Binário do *solver* ILS (C++) | Componente privado do mesmo projeto. |

Nenhuma dessas omissões afeta a **verificabilidade dos resultados relatados**: o artigo
reporta somente estatísticas agregadas (contagens, tempos, *speedups*), e esses agregados
estão neste repositório.

## 3. Como reproduzir SEM os componentes privados

Basta este repositório e Python com `matplotlib`:

```bash
pip install matplotlib
python artigo/gerar_figuras.py     # lê saida/*.csv e regera artigo/figuras/*.pdf
```

O artigo também recompila a partir de `artigo/main.tex` (LaTeX + `bibtex`). Assim, um
avaliador confere **todos os gráficos e tabelas** do artigo sem tocar em nenhum dado
sensível.

## 4. Como reproduzir INTEGRALMENTE (com os componentes privados)

Quem tiver acesso autorizado ao `cop-middleware` e à base CVP:

1. Colocar `cop-middleware/` na raiz (com `graphs/maceio.gpickle`) e a base CVP conforme
   `spark_ptop/config.py`.
2. Instalar as dependências: `pip install -r requirements.txt`.
3. Executar:
   ```bash
   python -m spark_ptop.run --serial --no-ils           # baseline serial (geração)
   python -m spark_ptop.run --master local[16] --no-ils  # geração distribuída
   python -m spark_ptop.benchmark_vis --reuse-serial --cores 2 4 8 16
   python -m spark_ptop.benchmark_crossover
   ```

A equivalência serial × Spark é garantida por construção: as duas vias chamam exatamente
as mesmas funções de domínio (ver `spark_ptop/DECISOES.md`).

## 5. Nota de anonimização

Os registros individuais foram usados apenas no pré-processamento interno. Este repositório
e o artigo reportam somente estatísticas agregadas, sem informação pessoal identificável,
coordenadas pontuais ou endereços. O `.gitignore` bloqueia, por precaução, os arquivos
sensíveis, mesmo que sejam recriados localmente durante a execução.
