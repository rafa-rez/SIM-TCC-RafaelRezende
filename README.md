# SIM — Sistema de Informações Municipais

> **EN:** Conversational GovTech assistant on WhatsApp making Brazilian municipal open data accessible to citizens. Combines **Text-to-SQL** (`DuckDB` + `GPT-4.1-mini`) over state/federal accounting tables (SICOM/TCE-MG & CGU) with **Hybrid RAG** (`Qdrant` + semantic search + exact numeric act-identifier matching) over Official Gazettes.  
> **Key findings:** Context engineering pushed a compact LLM past a flagship model at **5× lower cost and latency** (**100% SQL execution**, **71.25%** exact functional equivalence vs. **58.75%** `GPT-4o`); hybrid lexical+semantic retrieval lifted decree top-5 recall from **22.5% → 97.5%** (manual audit; 100% automated); and LLM-as-a-Judge audits confirmed high retrieval alone does not eliminate synthesis omissions.

Plataforma conversacional multi-instância para consulta a dados abertos municipais via WhatsApp. **Instância piloto:** Caeté (MG), IBGE `3110004`.

**Autor:** Rafael Alves Silva Rezende (DCC/UFLA) · **Orientador:** Prof. Dr. Denilson Alves Pereira  
**Artigo final (padrão SBC):** [`docs/artigo/sim_artigo_sbc_v1.pdf`](docs/artigo/sim_artigo_sbc_v1.pdf)

---

## Arquitetura

![Arquitetura operacional do SIM](docs/artigo/figuras/imgs/arquitetura_sim.png)

- **Canal conversacional:** WhatsApp → `WAHA` → `n8n` → Agente orquestrador (`GPT-4o`), que roteia intenções, redige a resposta em linguagem acessível, cita os arquivos primários (`fontes_csv` ou PDFs) e declara explicitamente lacunas reais de publicação (como a ausência da folha nominal de 2020–2022).
- **Text-to-SQL (`DuckDB :memory:` + `GPT-4.1-mini`):** consulta 86 *views* somente leitura (SICOM/TCE-MG + CGU, 2020–2025) em chamada única com esquema DDL compactado, *Smart Sampling* e regras declarativas de domínio.
- **RAG híbrido (`Qdrant` + `text-embedding-3-small`):** busca semântica combinada a casamento léxico por identificador numérico exato do ato e deduplicação sobre 9.346 *chunks* do Diário Oficial.

---

## Resultados da Validação Experimental

Todas as métricas de SQL abaixo utilizam **Equivalência Funcional exata (EF, τ = 0)** após normalização determinística (sem tolerância relativa).

### Lotes I e II — Text-to-SQL: Modelo, Contexto e Adaptação de Domínio (*N* = 80)

| Configuração | VSR (%) | EF (%) | IC 95% EF | Tokens In | Latência | Custo (80 q.) |
|---|---:|---:|:---:|---:|---:|---:|
| E1 (`GPT-4.1-mini`, Prompt A — linha de base) | 97,50 (78) | **62,50** (50) | 51,5–72,3 | 15,9k | 6,22 s | US$ 0,56 |
| E2 (`GPT-4.1-mini`, esquema estendido) | 96,25 (77) | 58,75 (47) | 47,8–68,9 | 34,7k | 8,19 s | US$ 1,16 |
| E3 (`GPT-4o-mini`, Prompt A) | 90,00 (72) | 46,25 (37) | 35,7–57,1 | 15,9k | **3,98 s** | US$ 0,21 |
| E4 (`GPT-4o`, Prompt A) | 97,50 (78) | 58,75 (47) | 47,8–68,9 | 15,9k | 29,52 s | US$ 3,45 |
| **Prompt B (`GPT-4.1-mini`, regras de domínio)\*** | **100,00 (80)** | **71,25 (57)** | 60,5–80,0 | 18,2k | 5,59 s | US$ 0,64 |

<sub>*Avaliação retrospectiva (upper-bound) sobre o conjunto principal: saldo +7 acertos frente a E1 (12 correções − 5 regressões; McNemar exato p = 0,1435), 5,3× mais rápido e 5,4× mais barato que E4 (GPT-4o).</sub>

### Lote II — Validação Externa (*Holdout* Congelado, *N* = 30)

| Prompt (`GPT-4.1-mini`) | VSR (%) | EF Global (%) | Fácil (10) | Médio (10) | Difícil (10) | Latência |
|---|---:|---:|---:|---:|---:|---:|
| Prompt A (linha de base) | 96,67 (29) | 83,33 (25) | 80,0% (8) | 80,0% (8) | 90,0% (9) | 6,09 s |
| Prompt B (regras de domínio) | 93,33 (28) | 83,33 (25) | 70,0% (7) | 80,0% (8) | **100,0% (10)** | **5,52 s** |

<sub>Empate global (p = 1,00; 3 correções vs. 3 regressões): regras estruturais generalizaram bem nas consultas complexas, enquanto instruções específicas sobre tabelas frequentes induziram viés de ancoragem em tabelas correlatas.</sub>

### Lote III — Recuperação Documental RAG (`golden_rag_v1.3`, *N* = 40, *k* = 5)

| Estratégia | Recall@5 Global | MRR@5 Global | `com_numero` (*n* = 32) | `tematico` (*n* = 8) |
|---|---:|---:|---:|---:|
| Busca densa isolada | 22,50% (9) | 13,17% | Rec 3,12% / MRR 0,62% | Rec 100% / MRR 63,33% |
| + Deduplicação | 22,50% (9) | 14,79% | Rec 3,12% / MRR 1,04% | Rec 100% / MRR 69,79% |
| + Filtro por tipo de ato | 22,50% (9) | 15,42% | Rec 3,12% / MRR 1,04% | Rec 100% / MRR 72,92% |
| **+ Híbrida (nº de ato) — automatizado** | **100,00% (40)** | **97,50%** | **Rec 100% / MRR 100%** | **Rec 100% / MRR 87,50%** |
| **+ Híbrida — auditoria manual estrita\*** | **97,50% (39)** | **96,25%** | **Rec 100% / MRR 100%** | **Rec 87,50% / MRR 81,25%** |

<sub>*Descontando 1 falso positivo em 2º lugar no Caso 035 (tematico).</sub>

### Etapa Qualitativa — Auditoria da Síntese (*LLM-as-a-Judge*)

| Indicador (`GPT-4o` avaliado por `GPT-4.1-mini`) | SQL (E1, *n* = 30) | RAG (Híbrido, *n* = 20) |
|---|---:|---:|
| JAR (`correto` ou `parcialmente_correto`) | 100,0% (30/30) | 100,0% (20/20) |
| Taxa estrita (`correto`, fidelidade da verbalização) | **86,7%** (26/30) | **95,0%** (19/20) |
| Acurácia composta fim a fim (EF = 1 e `correto`) | **53,3%** (16/30) | — |
| Alucinação / omissão sinalizada | — | 5,0% (1/20; Caso 034) |

---

## Replicação

```powershell
cd avaliacao
pip install -r requirements.txt
.\run_metrics_pipeline.ps1              # Text-to-SQL E1–E4 (offline, sem API)
.\run_metrics_pipeline.ps1 -WithRag     # SQL + RAG (Qdrant + OpenAI)
```

Guia detalhado: [`docs/REPLICACAO.md`](docs/REPLICACAO.md) · Definições formais das métricas: [`docs/METRICAS.md`](docs/METRICAS.md)

---

## Estrutura do Repositório

| Pasta / Arquivo | Conteúdo |
|---|---|
| [`docs/artigo/`](docs/artigo/) | Artigo final em LaTeX (template SBC), figuras TikZ e PDF compilado ([`sim_artigo_sbc_v1.pdf`](docs/artigo/sim_artigo_sbc_v1.pdf)) |
| [`avaliacao/dados/`](avaliacao/dados/) | Conjuntos de referência: SQL principal (80), *holdout* externo (30) e RAG (40) |
| [`avaliacao/eval/`](avaliacao/eval/) | Prompts avaliados (Prompts A/B e rubricas), executores SQL/RAG e auditoria qualitativa |
| [`avaliacao/experimentos/`](avaliacao/experimentos/) | Resultados brutos e métricas dos Lotes I–III, *holdout* (`h1`/`h2`) e auditorias qualitativas |
| [`avaliacao/scripts/`](avaliacao/scripts/) | Gerador e executor do *holdout* (`build_golden_holdout_v1.py`, `run_holdout_eval.py`) |
| [`scripts_python/`](scripts_python/) | API analítica (`FastAPI` + `DuckDB :memory:`) e indexador `Qdrant` |
| [`docker-compose.yml`](docker-compose.yml) | Stack local: `Qdrant`, `n8n`, API `DuckDB`, `Redis` |

---

## Licença

Dados públicos municipais e federais (SICOM/TCE-MG e CGU). Código, benchmarks e documentação sob [`LICENSE`](LICENSE).
