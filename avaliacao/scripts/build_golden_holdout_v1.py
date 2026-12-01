#!/usr/bin/env python3
"""
Construtor reprodutível do conjunto de referência Holdout Inédito SQL (N=30)
para validação fora da amostra do Lote II (Prompt A vs. Prompt B).

Metodologia (schema-driven, congelamento prévio / blind freeze):
- Seleciona 30 consultas inéditas cobrindo tabelas e domínios do esquema SICOM/CGU
  de Caeté/MG disjuntos tanto das 10 intenções-base do golden_dataset_v1.0.csv
  quanto das regras pontuais da Seção 3.6 do Prompt B (sem SAAE, Prime Consultoria,
  proxy de terceirização ou armadilha SETOPI).
- Estratificação balanceada por critérios estruturais objetivos definidos a priori:
    * fácil   (n=10): 1 tabela, sem JOIN nem CTE, filtro simples e agregação escalar.
    * médio   (n=10): 1 JOIN ou GROUP BY com ranking/série histórica/distribuição.
    * difícil (n=10): >=2 JOINs, múltiplas CTEs, funções de janela (ROW_NUMBER) ou
                      cruzamento inter-bases SICOM x CGU / indicador fiscal composto.
- Valida todas as 30 consultas de referência no DuckDB local antes de congelar o CSV
  e exporta os result sets de referência em avaliacao/dados/golden_holdout/.

Uso:
  python avaliacao/scripts/build_golden_holdout_v1.py
"""

from __future__ import annotations

import csv
import hashlib
import json
import sys
from datetime import datetime
from pathlib import Path

AVALIACAO_ROOT = Path(__file__).resolve().parents[1]
if str(AVALIACAO_ROOT) not in sys.path:
    sys.path.insert(0, str(AVALIACAO_ROOT))

from eval.lib.duckdb_engine import execute_query_local

OUT_DIR = AVALIACAO_ROOT / "dados" / "golden_holdout"
REF_DIR = OUT_DIR / "reference_results"
CSV_PATH = OUT_DIR / "golden_holdout_v1.0.csv"
MANIFEST_PATH = OUT_DIR / "manifest_holdout_v1.0.json"

FIELDS = [
    "id_teste",
    "dificuldade",
    "criterio_dificuldade",
    "categoria",
    "input_usuario",
    "query_referencia",
    "tabelas_esperadas",
    "condicao_esperada",
    "espera_dados",
    "colunas_resposta",
    "observacoes",
]

HOLD_CASES: list[dict[str, str]] = [
    # FÁCIL (10 casos)
    {
        "id_teste": "101",
        "dificuldade": "facil",
        "criterio_dificuldade": "1 tabela; filtro simples + SUM",
        "categoria": "Receitas",
        "input_usuario": "Qual foi o valor total realizado de receitas na origem Transferências Correntes no ano de 2024?",
        "query_referencia": (
            "SELECT SUM(CAST(vlr_realizadoateperiodo AS DECIMAL)) AS total_transferencias_correntes "
            "FROM receita_receita "
            "WHERE ano_referencia = 2024 AND dsc_origem ILIKE '%TRANSFER%CORRENT%';"
        ),
        "tabelas_esperadas": "receita_receita",
        "condicao_esperada": "2024,transfer",
        "espera_dados": "sim",
        "colunas_resposta": "total_transferencias_correntes",
        "observacoes": "Receitas por origem (fora das 10 intenções v1)",
    },
    {
        "id_teste": "102",
        "dificuldade": "facil",
        "criterio_dificuldade": "1 tabela; filtro simples + SUM",
        "categoria": "Despesas por Funcao",
        "input_usuario": "Qual foi o valor total liquidado na função Urbanismo em 2024?",
        "query_referencia": (
            "SELECT SUM(CAST(vlr_liquidado AS DECIMAL)) AS total_urbanismo "
            "FROM despesa_despesa "
            "WHERE ano_referencia = 2024 AND dsc_funcao ILIKE '%URBANISMO%';"
        ),
        "tabelas_esperadas": "despesa_despesa",
        "condicao_esperada": "2024,urbanismo",
        "espera_dados": "sim",
        "colunas_resposta": "total_urbanismo",
        "observacoes": "Função orçamentária inédita (Urbanismo)",
    },
    {
        "id_teste": "103",
        "dificuldade": "facil",
        "criterio_dificuldade": "1 tabela; filtro simples + SUM",
        "categoria": "Despesas por Funcao",
        "input_usuario": "Qual foi o valor total liquidado na função Cultura em 2023?",
        "query_referencia": (
            "SELECT SUM(CAST(vlr_liquidado AS DECIMAL)) AS total_cultura "
            "FROM despesa_despesa "
            "WHERE ano_referencia = 2023 AND dsc_funcao ILIKE '%CULTURA%';"
        ),
        "tabelas_esperadas": "despesa_despesa",
        "condicao_esperada": "2023,cultura",
        "espera_dados": "sim",
        "colunas_resposta": "total_cultura",
        "observacoes": "Função orçamentária inédita (Cultura)",
    },
    {
        "id_teste": "104",
        "dificuldade": "facil",
        "criterio_dificuldade": "1 tabela; filtro simples + SUM",
        "categoria": "Alteracoes Orcamentarias",
        "input_usuario": "Qual foi o valor total aberto por decretos de crédito suplementar no ano de 2024?",
        "query_referencia": (
            "SELECT SUM(CAST(vlr_aberto AS DECIMAL)) AS total_credito_suplementar "
            "FROM despesa_decretos "
            "WHERE ano_referencia = 2024 AND dsc_tipo_decreto ILIKE '%SUPLEMENTAR%';"
        ),
        "tabelas_esperadas": "despesa_decretos",
        "condicao_esperada": "2024,suplementar",
        "espera_dados": "sim",
        "colunas_resposta": "total_credito_suplementar",
        "observacoes": "Tabela despesa_decretos não usada no v1",
    },
    {
        "id_teste": "105",
        "dificuldade": "facil",
        "criterio_dificuldade": "1 tabela; filtro por ano + COUNT e SUM",
        "categoria": "Contratos Rescisoes",
        "input_usuario": "Quantas rescisões de contrato foram registradas em 2024 e qual o valor total rescindido?",
        "query_referencia": (
            "SELECT COUNT(*) AS qtd_rescisoes, SUM(CAST(vlr_rescisao AS DECIMAL)) AS total_rescisao "
            "FROM contrato_resContrato "
            "WHERE ano_referencia = 2024;"
        ),
        "tabelas_esperadas": "contrato_resContrato",
        "condicao_esperada": "2024",
        "espera_dados": "sim",
        "colunas_resposta": "qtd_rescisoes,total_rescisao",
        "observacoes": "Tabela contrato_resContrato inédita",
    },
    {
        "id_teste": "106",
        "dificuldade": "facil",
        "criterio_dificuldade": "1 tabela; filtro por ano + SUM",
        "categoria": "CGU Programas Sociais",
        "input_usuario": "Qual foi o valor total pago no Auxílio Emergencial em Caeté no ano de 2020?",
        "query_referencia": (
            'SELECT SUM(CAST("VALOR BENEFÍCIO" AS DECIMAL)) AS total_auxilio_emergencial '
            "FROM cgu_auxilio_emergencial "
            "WHERE ano_referencia = 2020;"
        ),
        "tabelas_esperadas": "cgu_auxilio_emergencial",
        "condicao_esperada": "2020",
        "espera_dados": "sim",
        "colunas_resposta": "total_auxilio_emergencial",
        "observacoes": "Tabela cgu_auxilio_emergencial inédita no v1",
    },
    {
        "id_teste": "107",
        "dificuldade": "facil",
        "criterio_dificuldade": "1 tabela; filtro por ano + SUM",
        "categoria": "CGU Programas Sociais",
        "input_usuario": "Qual foi o valor total pago em parcelas do BPC no ano de 2025?",
        "query_referencia": (
            'SELECT SUM(CAST("VALOR PARCELA" AS DECIMAL)) AS total_bpc_2025 '
            "FROM cgu_bpc "
            "WHERE ano_referencia = 2025;"
        ),
        "tabelas_esperadas": "cgu_bpc",
        "condicao_esperada": "2025",
        "espera_dados": "sim",
        "colunas_resposta": "total_bpc_2025",
        "observacoes": "Soma monetária de BPC em 2025",
    },
    {
        "id_teste": "108",
        "dificuldade": "facil",
        "criterio_dificuldade": "1 tabela; filtro textual + COUNT",
        "categoria": "Licitacoes Dispensas",
        "input_usuario": "Quantos processos de inexigibilidade constam na tabela de dispensas em 2025?",
        "query_referencia": (
            "SELECT COUNT(*) AS qtd_inexigibilidades "
            "FROM licitacao_dispensa "
            "WHERE ano_referencia = 2025 AND dsc_tipo_processo ILIKE '%INEX%';"
        ),
        "tabelas_esperadas": "licitacao_dispensa",
        "condicao_esperada": "2025,inex",
        "espera_dados": "sim",
        "colunas_resposta": "qtd_inexigibilidades",
        "observacoes": "Filtro por inexigibilidade em licitacao_dispensa",
    },
    {
        "id_teste": "109",
        "dificuldade": "facil",
        "criterio_dificuldade": "1 tabela; filtro textual + SUM",
        "categoria": "Movimentacao Bancaria",
        "input_usuario": "Qual foi o valor total movimentado em pagamentos via Banco do Brasil no ano de 2024?",
        "query_referencia": (
            "SELECT SUM(CAST(vlr_movimentacao AS DECIMAL)) AS total_banco_brasil "
            "FROM despesa_movPagamento "
            "WHERE ano_referencia = 2024 AND dsc_inst_financeira ILIKE '%BANCO DO BRASIL%';"
        ),
        "tabelas_esperadas": "despesa_movPagamento",
        "condicao_esperada": "2024,banco do brasil",
        "espera_dados": "sim",
        "colunas_resposta": "total_banco_brasil",
        "observacoes": "Tabela despesa_movPagamento inédita",
    },
    {
        "id_teste": "110",
        "dificuldade": "facil",
        "criterio_dificuldade": "1 tabela; filtro por ano + SUM",
        "categoria": "Despesas Liquidacao",
        "input_usuario": "Qual foi o valor total de anulações de liquidação registradas em 2024?",
        "query_referencia": (
            "SELECT SUM(CAST(vlr_anu_liquidacao AS DECIMAL)) AS total_anu_liquidacao "
            "FROM despesa_liquidacao "
            "WHERE ano_referencia = 2024;"
        ),
        "tabelas_esperadas": "despesa_liquidacao",
        "condicao_esperada": "2024",
        "espera_dados": "sim",
        "colunas_resposta": "total_anu_liquidacao",
        "observacoes": "Tabela despesa_liquidacao inédita",
    },
    # MÉDIO (10 casos)
    {
        "id_teste": "111",
        "dificuldade": "medio",
        "criterio_dificuldade": "GROUP BY categórico + ORDER BY",
        "categoria": "Receitas",
        "input_usuario": "Liste o valor total realizado em 2024 para cada origem de receita (dsc_origem), ordenado do maior para o menor.",
        "query_referencia": (
            "SELECT dsc_origem, SUM(CAST(vlr_realizadoateperiodo AS DECIMAL)) AS total_realizado "
            "FROM receita_receita "
            "WHERE ano_referencia = 2024 "
            "GROUP BY dsc_origem "
            "ORDER BY total_realizado DESC;"
        ),
        "tabelas_esperadas": "receita_receita",
        "condicao_esperada": "2024,dsc_origem",
        "espera_dados": "sim",
        "colunas_resposta": "dsc_origem,total_realizado",
        "observacoes": "Distribuição de receitas por origem",
    },
    {
        "id_teste": "112",
        "dificuldade": "medio",
        "criterio_dificuldade": "GROUP BY categórico em tabela setorial",
        "categoria": "Saude Setorial",
        "input_usuario": "Qual foi o valor liquidado em saúde em 2024 por subfunção (dsc_subfuncao), em ordem decrescente?",
        "query_referencia": (
            "SELECT dsc_subfuncao, SUM(CAST(vlr_liquidado AS DECIMAL)) AS total_liquidado "
            "FROM saude_saude "
            "WHERE ano_referencia = 2024 "
            "GROUP BY dsc_subfuncao "
            "ORDER BY total_liquidado DESC;"
        ),
        "tabelas_esperadas": "saude_saude",
        "condicao_esperada": "2024,dsc_subfuncao",
        "espera_dados": "sim",
        "colunas_resposta": "dsc_subfuncao,total_liquidado",
        "observacoes": "Desagregação setorial de saúde por subfunção",
    },
    {
        "id_teste": "113",
        "dificuldade": "medio",
        "criterio_dificuldade": "GROUP BY categórico em tabela setorial",
        "categoria": "Educacao Setorial",
        "input_usuario": "Qual foi o valor liquidado em educação em 2024 por subfunção (dsc_subfuncao), em ordem decrescente?",
        "query_referencia": (
            "SELECT dsc_subfuncao, SUM(CAST(vlr_liquidado AS DECIMAL)) AS total_liquidado "
            "FROM educacao_educacao "
            "WHERE ano_referencia = 2024 "
            "GROUP BY dsc_subfuncao "
            "ORDER BY total_liquidado DESC;"
        ),
        "tabelas_esperadas": "educacao_educacao",
        "condicao_esperada": "2024,dsc_subfuncao",
        "espera_dados": "sim",
        "colunas_resposta": "dsc_subfuncao,total_liquidado",
        "observacoes": "Desagregação setorial de educação por subfunção",
    },
    {
        "id_teste": "114",
        "dificuldade": "medio",
        "criterio_dificuldade": "GROUP BY categórico + ORDER BY",
        "categoria": "Frota",
        "input_usuario": "Qual foi o total gasto com a frota em 2024 por tipo de gasto (dsc_tipo_gasto), ordenado do maior para o menor?",
        "query_referencia": (
            "SELECT dsc_tipo_gasto, SUM(CAST(vlr_gasto AS DECIMAL)) AS total_gasto "
            "FROM frota_gastoFrota "
            "WHERE ano_referencia = 2024 "
            "GROUP BY dsc_tipo_gasto "
            "ORDER BY total_gasto DESC;"
        ),
        "tabelas_esperadas": "frota_gastoFrota",
        "condicao_esperada": "2024,dsc_tipo_gasto",
        "espera_dados": "sim",
        "colunas_resposta": "dsc_tipo_gasto,total_gasto",
        "observacoes": "Distribuição de gastos da frota por tipo de gasto",
    },
    {
        "id_teste": "115",
        "dificuldade": "medio",
        "criterio_dificuldade": "GROUP BY categórico + COUNT",
        "categoria": "Licitacoes",
        "input_usuario": "Quantas licitações foram registradas por modalidade (dsc_modalidade) no ano de 2024?",
        "query_referencia": (
            "SELECT dsc_modalidade, COUNT(*) AS qtd_licitacoes "
            "FROM licitacao_licitacao "
            "WHERE ano_referencia = 2024 "
            "GROUP BY dsc_modalidade "
            "ORDER BY qtd_licitacoes DESC;"
        ),
        "tabelas_esperadas": "licitacao_licitacao",
        "condicao_esperada": "2024,dsc_modalidade",
        "espera_dados": "sim",
        "colunas_resposta": "dsc_modalidade,qtd_licitacoes",
        "observacoes": "Contagem de licitações por modalidade",
    },
    {
        "id_teste": "116",
        "dificuldade": "medio",
        "criterio_dificuldade": "GROUP BY + ranking Top-K com colunas com espaço",
        "categoria": "CGU Transferencias",
        "input_usuario": 'Quais foram os 5 programas federais ("NOME PROGRAMA") com maior valor transferido para Caeté em 2024?',
        "query_referencia": (
            'SELECT "NOME PROGRAMA" AS programa, SUM(CAST("VALOR TRANSFERIDO" AS DECIMAL)) AS total_transferido '
            "FROM cgu_transferencias "
            "WHERE ano_referencia = 2024 "
            'GROUP BY "NOME PROGRAMA" '
            "ORDER BY total_transferido DESC "
            "LIMIT 5;"
        ),
        "tabelas_esperadas": "cgu_transferencias",
        "condicao_esperada": "2024,nome programa",
        "espera_dados": "sim",
        "colunas_resposta": "programa,total_transferido",
        "observacoes": "Ranking de programas federais na CGU",
    },
    {
        "id_teste": "117",
        "dificuldade": "medio",
        "criterio_dificuldade": "Série histórica multi-ano (GROUP BY ano_referencia)",
        "categoria": "CGU Programas Sociais",
        "input_usuario": "Mostre a evolução anual do valor total pago em parcelas do BPC em Caeté de 2020 a 2025.",
        "query_referencia": (
            'SELECT ano_referencia, SUM(CAST("VALOR PARCELA" AS DECIMAL)) AS total_bpc '
            "FROM cgu_bpc "
            "WHERE ano_referencia BETWEEN 2020 AND 2025 "
            "GROUP BY ano_referencia "
            "ORDER BY ano_referencia;"
        ),
        "tabelas_esperadas": "cgu_bpc",
        "condicao_esperada": "ano_referencia",
        "espera_dados": "sim",
        "colunas_resposta": "ano_referencia,total_bpc",
        "observacoes": "Série histórica multi-ano do BPC",
    },
    {
        "id_teste": "118",
        "dificuldade": "medio",
        "criterio_dificuldade": "GROUP BY categórico + ORDER BY",
        "categoria": "Movimentacao Bancaria",
        "input_usuario": "Liste o valor total movimentado em pagamentos por instituição financeira (dsc_inst_financeira) em 2024, do maior para o menor.",
        "query_referencia": (
            "SELECT dsc_inst_financeira, SUM(CAST(vlr_movimentacao AS DECIMAL)) AS total_movimentado "
            "FROM despesa_movPagamento "
            "WHERE ano_referencia = 2024 "
            "GROUP BY dsc_inst_financeira "
            "ORDER BY total_movimentado DESC;"
        ),
        "tabelas_esperadas": "despesa_movPagamento",
        "condicao_esperada": "2024,dsc_inst_financeira",
        "espera_dados": "sim",
        "colunas_resposta": "dsc_inst_financeira,total_movimentado",
        "observacoes": "Distribuição de pagamentos por banco",
    },
    {
        "id_teste": "119",
        "dificuldade": "medio",
        "criterio_dificuldade": "1 JOIN entre tabela de rescisão e contratado",
        "categoria": "Contratos Rescisoes",
        "input_usuario": "Liste os contratos rescindidos em 2024 com o número do contrato, o nome do credor e o valor da rescisão.",
        "query_referencia": (
            "SELECT r.num_contrato, cc.dsc_nome_credor, CAST(r.vlr_rescisao AS DECIMAL) AS vlr_rescisao "
            "FROM contrato_resContrato r "
            "LEFT JOIN contrato_contContrato cc "
            "  ON r.seq_contrato = cc.seq_contrato AND r.ano_referencia = cc.ano_referencia "
            "WHERE r.ano_referencia = 2024 "
            "ORDER BY vlr_rescisao DESC;"
        ),
        "tabelas_esperadas": "contrato_resContrato,contrato_contContrato",
        "condicao_esperada": "2024,seq_contrato",
        "espera_dados": "sim",
        "colunas_resposta": "num_contrato,dsc_nome_credor,vlr_rescisao",
        "observacoes": "JOIN entre rescisões e cadastro de contratados",
    },
    {
        "id_teste": "120",
        "dificuldade": "medio",
        "criterio_dificuldade": "GROUP BY + ranking Top-K em tabela de notas fiscais",
        "categoria": "Notas Fiscais",
        "input_usuario": "Quais foram os 5 emitentes (nom_emitente) com maior valor líquido total em notas fiscais registradas em 2024?",
        "query_referencia": (
            "SELECT nom_emitente, SUM(CAST(vlr_liquido AS DECIMAL)) AS total_liquido "
            "FROM despesa_notasfiscais "
            "WHERE ano_referencia = 2024 "
            "GROUP BY nom_emitente "
            "ORDER BY total_liquido DESC "
            "LIMIT 5;"
        ),
        "tabelas_esperadas": "despesa_notasfiscais",
        "condicao_esperada": "2024,nom_emitente",
        "espera_dados": "sim",
        "colunas_resposta": "nom_emitente,total_liquido",
        "observacoes": "Ranking em tabela despesa_notasfiscais (inédita no v1)",
    },
    # DIFÍCIL (10 casos)
    {
        "id_teste": "121",
        "dificuldade": "dificil",
        "criterio_dificuldade": "2 CTEs inter-tabelas + indicador fiscal composto (FUNDEB)",
        "categoria": "Calculo Fiscal",
        "input_usuario": "Calcule o percentual de aplicação do FUNDEB Magistério em 2024 (despesa liquidada de pessoal 3.1 em educação dividida pela receita realizada de fonte FUNDEB, multiplicada por 100).",
        "query_referencia": (
            "WITH desp_mag AS ("
            "  SELECT SUM(CAST(vlr_liquidado AS DECIMAL)) AS total_desp "
            "  FROM educacao_educacao "
            "  WHERE ano_referencia = 2024 AND dsc_nat_despesa ILIKE '%3.1%'"
            "), rec_fundeb AS ("
            "  SELECT SUM(CAST(vlr_realizadoateperiodo AS DECIMAL)) AS total_rec "
            "  FROM receita_receita "
            "  WHERE ano_referencia = 2024 AND dsc_fonterecurso ILIKE '%FUNDEB%'"
            ") "
            "SELECT (d.total_desp / NULLIF(r.total_rec, 0)) * 100 AS pct_fundeb_magisterio "
            "FROM desp_mag d, rec_fundeb r;"
        ),
        "tabelas_esperadas": "educacao_educacao,receita_receita",
        "condicao_esperada": "2024,fundeb,3.1",
        "espera_dados": "sim",
        "colunas_resposta": "pct_fundeb_magisterio",
        "observacoes": "Indicador FUNDEB Magistério (não avaliado no v1)",
    },
    {
        "id_teste": "122",
        "dificuldade": "dificil",
        "criterio_dificuldade": "Agregação múltipla + razão derivada com NULLIF + ranking",
        "categoria": "Execucao Orcamentaria",
        "input_usuario": "Para as 5 funções orçamentárias com maior despesa liquidada em 2024, informe a função, o total previsto, o total liquidado e a taxa percentual de execução (liquidado dividido por previsto vezes 100).",
        "query_referencia": (
            "SELECT dsc_funcao, "
            "  SUM(CAST(vlr_previsto AS DECIMAL)) AS total_previsto, "
            "  SUM(CAST(vlr_liquidado AS DECIMAL)) AS total_liquidado, "
            "  (SUM(CAST(vlr_liquidado AS DECIMAL)) / NULLIF(SUM(CAST(vlr_previsto AS DECIMAL)), 0)) * 100 AS taxa_execucao_pct "
            "FROM despesa_despesa "
            "WHERE ano_referencia = 2024 "
            "GROUP BY dsc_funcao "
            "ORDER BY total_liquidado DESC "
            "LIMIT 5;"
        ),
        "tabelas_esperadas": "despesa_despesa",
        "condicao_esperada": "2024,nullif",
        "espera_dados": "sim",
        "colunas_resposta": "dsc_funcao,total_previsto,total_liquidado,taxa_execucao_pct",
        "observacoes": "Taxa de execução orçamentária por função",
    },
    {
        "id_teste": "123",
        "dificuldade": "dificil",
        "criterio_dificuldade": "CTE + Window Function ROW_NUMBER() PARTITION BY ano",
        "categoria": "CGU Transferencias",
        "input_usuario": 'Quais foram os 3 programas federais ("NOME PROGRAMA") com maior valor transferido para Caeté em cada ano entre 2023 e 2025?',
        "query_referencia": (
            "WITH agg AS ("
            '  SELECT ano_referencia, "NOME PROGRAMA" AS programa, '
            '    SUM(CAST("VALOR TRANSFERIDO" AS DECIMAL)) AS total_transferido '
            "  FROM cgu_transferencias "
            "  WHERE ano_referencia BETWEEN 2023 AND 2025 "
            '  GROUP BY ano_referencia, "NOME PROGRAMA"'
            "), ranked AS ("
            "  SELECT ano_referencia, programa, total_transferido, "
            "    ROW_NUMBER() OVER (PARTITION BY ano_referencia ORDER BY total_transferido DESC) AS rn "
            "  FROM agg"
            ") "
            "SELECT ano_referencia, programa, total_transferido "
            "FROM ranked WHERE rn <= 3 "
            "ORDER BY ano_referencia, total_transferido DESC;"
        ),
        "tabelas_esperadas": "cgu_transferencias",
        "condicao_esperada": "row_number,partition by",
        "espera_dados": "sim",
        "colunas_resposta": "ano_referencia,programa,total_transferido",
        "observacoes": "Top-3 particionado por ano em CGU Transferências",
    },
    {
        "id_teste": "124",
        "dificuldade": "dificil",
        "criterio_dificuldade": "CTE + Window Function ROW_NUMBER() PARTITION BY ano",
        "categoria": "Despesas por Funcao",
        "input_usuario": "Quais foram as 3 funções orçamentárias com maior despesa liquidada em cada ano entre 2023 e 2025?",
        "query_referencia": (
            "WITH agg AS ("
            "  SELECT ano_referencia, dsc_funcao, SUM(CAST(vlr_liquidado AS DECIMAL)) AS total_liquidado "
            "  FROM despesa_despesa "
            "  WHERE ano_referencia BETWEEN 2023 AND 2025 "
            "  GROUP BY ano_referencia, dsc_funcao"
            "), ranked AS ("
            "  SELECT ano_referencia, dsc_funcao, total_liquidado, "
            "    ROW_NUMBER() OVER (PARTITION BY ano_referencia ORDER BY total_liquidado DESC) AS rn "
            "  FROM agg"
            ") "
            "SELECT ano_referencia, dsc_funcao, total_liquidado "
            "FROM ranked WHERE rn <= 3 "
            "ORDER BY ano_referencia, total_liquidado DESC;"
        ),
        "tabelas_esperadas": "despesa_despesa",
        "condicao_esperada": "row_number,partition by",
        "espera_dados": "sim",
        "colunas_resposta": "ano_referencia,dsc_funcao,total_liquidado",
        "observacoes": "Top-3 funções por ano via window function",
    },
    {
        "id_teste": "125",
        "dificuldade": "dificil",
        "criterio_dificuldade": "2 CTEs agregadas por ano + JOIN inter-tabelas",
        "categoria": "Execucao Orcamentaria",
        "input_usuario": "Compare, ano a ano de 2022 a 2025, o valor total empenhado (tabela empenho_empenho) e o valor total liquidado (tabela despesa_liquidacao) no município.",
        "query_referencia": (
            "WITH emp AS ("
            "  SELECT ano_referencia, SUM(CAST(vlr_empenhado AS DECIMAL)) AS total_empenhado "
            "  FROM empenho_empenho "
            "  WHERE ano_referencia BETWEEN 2022 AND 2025 "
            "  GROUP BY ano_referencia"
            "), liq AS ("
            "  SELECT ano_referencia, SUM(CAST(vlr_liquidacao AS DECIMAL)) AS total_liquidado "
            "  FROM despesa_liquidacao "
            "  WHERE ano_referencia BETWEEN 2022 AND 2025 "
            "  GROUP BY ano_referencia"
            ") "
            "SELECT e.ano_referencia, e.total_empenhado, l.total_liquidado "
            "FROM emp e JOIN liq l ON e.ano_referencia = l.ano_referencia "
            "ORDER BY e.ano_referencia;"
        ),
        "tabelas_esperadas": "empenho_empenho,despesa_liquidacao",
        "condicao_esperada": "ano_referencia,2022,2025",
        "espera_dados": "sim",
        "colunas_resposta": "ano_referencia,total_empenhado,total_liquidado",
        "observacoes": "Conciliação anual empenho x liquidação via CTEs",
    },
    {
        "id_teste": "126",
        "dificuldade": "dificil",
        "criterio_dificuldade": "JOIN composto (seq_licitacao + ano_referencia) + COUNT DISTINCT + ranking",
        "categoria": "Licitacoes",
        "input_usuario": "Liste as 5 licitações de 2024 com maior quantidade de itens distintos homologados, exibindo o número do processo (num_processo), o objeto da licitação e a quantidade de itens homologados.",
        "query_referencia": (
            "SELECT l.num_processo, l.dsc_objeto_licitacao, "
            "  COUNT(DISTINCT h.seq_item_licitacao) AS qtd_itens_homologados "
            "FROM licitacao_licitacao l "
            "JOIN licitacao_homologLicitacao h "
            "  ON l.seq_licitacao = h.seq_licitacao AND l.ano_referencia = h.ano_referencia "
            "WHERE l.ano_referencia = 2024 "
            "GROUP BY l.seq_licitacao, l.num_processo, l.dsc_objeto_licitacao "
            "ORDER BY qtd_itens_homologados DESC "
            "LIMIT 5;"
        ),
        "tabelas_esperadas": "licitacao_licitacao,licitacao_homologLicitacao",
        "condicao_esperada": "2024,seq_licitacao,distinct",
        "espera_dados": "sim",
        "colunas_resposta": "num_processo,dsc_objeto_licitacao,qtd_itens_homologados",
        "observacoes": "Contagem distinta de itens homologados por processo licitatório",
    },
    {
        "id_teste": "127",
        "dificuldade": "dificil",
        "criterio_dificuldade": "JOIN + filtros de órgão e higiene + dupla agregação (COUNT + SUM)",
        "categoria": "Contratos",
        "input_usuario": "Quais foram os 5 credores com maior valor total contratado pela Prefeitura (cod_orgao 2, 4, 5) em 2024, exibindo o nome do credor, a quantidade de contratos e o valor total contratado?",
        "query_referencia": (
            "SELECT cc.dsc_nome_credor, COUNT(DISTINCT c.seq_contrato) AS qtd_contratos, "
            "  SUM(CAST(c.vlr_contrato AS DECIMAL)) AS total_contratado "
            "FROM contrato_contratos c "
            "JOIN contrato_contContrato cc "
            "  ON c.seq_contrato = cc.seq_contrato AND c.ano_referencia = cc.ano_referencia "
            "WHERE c.ano_referencia = 2024 "
            "  AND CAST(c.cod_orgao AS INTEGER) IN (2, 4, 5) "
            "  AND COALESCE(cc.dsc_nome_credor, '') NOT ILIKE '%NAO INFORMADO%' "
            "  AND COALESCE(cc.num_doc_credor, '') NOT IN ('-1', '0') "
            "GROUP BY cc.dsc_nome_credor "
            "ORDER BY total_contratado DESC "
            "LIMIT 5;"
        ),
        "tabelas_esperadas": "contrato_contratos,contrato_contContrato",
        "condicao_esperada": "2024,cod_orgao,seq_contrato",
        "espera_dados": "sim",
        "colunas_resposta": "dsc_nome_credor,qtd_contratos,total_contratado",
        "observacoes": "Agregação de contratos da prefeitura por credor",
    },
    {
        "id_teste": "128",
        "dificuldade": "dificil",
        "criterio_dificuldade": "2 CTEs inter-bases SICOM x CGU por nome normalizado (LGPD)",
        "categoria": "Cruzamento Investigativo",
        "input_usuario": "Liste até 20 servidores municipais ativos em 2024 que também constam como beneficiários do BPC em 2024 (cruzando pelo nome normalizado), trazendo o nome, o maior salário líquido e o total recebido de BPC no ano, ordenados pelo maior total federal.",
        "query_referencia": (
            "WITH serv AS ("
            "  SELECT TRIM(UPPER(p.nom_pessoa)) AS nome, MAX(CAST(r.vlr_rmn_liquida AS DECIMAL)) AS max_salario_2024 "
            "  FROM remuneracao_municipio r "
            "  JOIN pessoa_municipio p ON r.seq_dim_pessoa = p.seq_dim_pessoa "
            "  WHERE r.ano_referencia = 2024 "
            "    AND r.dsc_sit_serv_pens ILIKE '%Ativo%' "
            "    AND COALESCE(p.nom_pessoa, '') NOT ILIKE '%NAO INFORMADO%' "
            "  GROUP BY TRIM(UPPER(p.nom_pessoa))"
            "), bpc AS ("
            '  SELECT TRIM(UPPER("NOME BENEFICIÁRIO")) AS nome, '
            '    SUM(CAST("VALOR PARCELA" AS DECIMAL)) AS total_bpc_2024 '
            "  FROM cgu_bpc "
            "  WHERE ano_referencia = 2024 "
            '  GROUP BY TRIM(UPPER("NOME BENEFICIÁRIO"))'
            ") "
            "SELECT s.nome, s.max_salario_2024, b.total_bpc_2024 "
            "FROM serv s JOIN bpc b ON s.nome = b.nome "
            "ORDER BY b.total_bpc_2024 DESC "
            "LIMIT 20;"
        ),
        "tabelas_esperadas": "remuneracao_municipio,pessoa_municipio,cgu_bpc",
        "condicao_esperada": "2024,ativo",
        "espera_dados": "sim",
        "colunas_resposta": "nome,max_salario_2024,total_bpc_2024",
        "observacoes": "Cruzamento SICOM RH x CGU BPC em 2024",
    },
    {
        "id_teste": "129",
        "dificuldade": "dificil",
        "criterio_dificuldade": "2 CTEs inter-bases SICOM x CGU por documento/CNPJ",
        "categoria": "Cruzamento Investigativo",
        "input_usuario": "Quais foram os 5 fornecedores que mais receberam pagamentos municipais (SICOM) em 2025 e que também receberam recursos em CGU Despesas Favorecidos no mesmo ano? Exiba o documento do credor, o total municipal e o total federal.",
        "query_referencia": (
            "WITH mun AS ("
            "  SELECT CAST(num_doc_credor AS VARCHAR) AS doc, "
            "    SUM(CAST(vlr_pag_fonte AS DECIMAL)) AS total_municipal "
            "  FROM despesa_pagamento "
            "  WHERE ano_referencia = 2025 "
            "    AND COALESCE(nom_credor, '') NOT ILIKE '%NAO INFORMADO%' "
            "    AND COALESCE(num_doc_credor, '') NOT IN ('-1', '0') "
            "  GROUP BY CAST(num_doc_credor AS VARCHAR)"
            "), fed AS ("
            '  SELECT CAST("Código Favorecido" AS VARCHAR) AS doc, '
            '    SUM(CAST("Valor Recebido" AS DECIMAL)) AS total_federal '
            "  FROM cgu_despesas_favorecidos "
            "  WHERE ano_referencia = 2025 "
            '  GROUP BY CAST("Código Favorecido" AS VARCHAR)'
            ") "
            "SELECT m.doc, m.total_municipal, f.total_federal "
            "FROM mun m JOIN fed f ON m.doc = f.doc "
            "ORDER BY m.total_municipal DESC "
            "LIMIT 5;"
        ),
        "tabelas_esperadas": "despesa_pagamento,cgu_despesas_favorecidos",
        "condicao_esperada": "2025,num_doc_credor",
        "espera_dados": "sim",
        "colunas_resposta": "doc,total_municipal,total_federal",
        "observacoes": "Cruzamento SICOM x CGU despesas favorecidos em 2025",
    },
    {
        "id_teste": "130",
        "dificuldade": "dificil",
        "criterio_dificuldade": "JOIN movimentação x cadastro (sem igualdade de ano) + higiene + dupla agregação",
        "categoria": "Frota",
        "input_usuario": "Qual foi o gasto total e a quilometragem total rodada pela frota em 2024 agrupados por situação do veículo (dsc_situacaoveiculo), excluindo marcas DIVERSOS e placas inválidas (-1 ou NÃO INFORMADO)?",
        "query_referencia": (
            "SELECT f.dsc_situacaoveiculo, "
            "  SUM(CAST(g.vlr_gasto AS DECIMAL)) AS total_gasto, "
            "  SUM(CAST(g.num_marc_final AS INTEGER) - CAST(g.num_marc_inicial AS INTEGER)) AS km_rodado "
            "FROM frota_gastoFrota g "
            "JOIN frota_frota f ON g.seq_veiculo = f.seq_veiculo "
            "WHERE g.ano_referencia = 2024 "
            "  AND COALESCE(f.dsc_marca, '') NOT ILIKE '%DIVERSOS%' "
            "  AND COALESCE(f.dsc_num_placa, '') NOT IN ('-1', 'NÃO INFORMADO') "
            "GROUP BY f.dsc_situacaoveiculo "
            "ORDER BY total_gasto DESC;"
        ),
        "tabelas_esperadas": "frota_gastoFrota,frota_frota",
        "condicao_esperada": "2024,seq_veiculo,dsc_situacaoveiculo",
        "espera_dados": "sim",
        "colunas_resposta": "dsc_situacaoveiculo,total_gasto,km_rodado",
        "observacoes": "JOIN cadastro frota + dupla métrica (gasto e km)",
    },
]


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    REF_DIR.mkdir(parents=True, exist_ok=True)

    manifest_items = []
    errors = []

    for case in HOLD_CASES:
        tid = case["id_teste"]
        res = execute_query_local(case["query_referencia"])
        rows = res.get("data") or []
        ok = bool(res.get("ok")) and len(rows) > 0
        if not ok:
            errors.append((tid, res.get("error"), len(rows)))

        cols = list(rows[0].keys()) if rows else []
        ref_payload = {
            "id_teste": tid,
            "source": "golden_holdout_v1.0",
            "sql": case["query_referencia"],
            "columns": cols,
            "rows": rows,
            "row_count": len(rows),
            "col_count": len(cols),
            "elapsed_ms": res.get("elapsed_ms"),
            "error": res.get("error"),
        }
        (REF_DIR / f"{int(tid):03d}.json").write_text(
            json.dumps(ref_payload, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        manifest_items.append(
            {
                "id_teste": tid,
                "dificuldade": case["dificuldade"],
                "categoria": case["categoria"],
                "ok": ok,
                "row_count": len(rows),
                "columns": cols,
                "colunas_resposta": case["colunas_resposta"],
                "preview_row0": rows[0] if rows else None,
            }
        )
        status = "OK" if ok else f"FAIL({res.get('error')}, rows={len(rows)})"
        print(f"  [{tid}] ({case['dificuldade']:7s}) {status:10s} rows={len(rows):3d} | {case['input_usuario'][:62]}")

    if errors:
        print(f"\n[ERRO] {len(errors)} consultas falharam ou retornaram 0 linhas: {errors}")
        sys.exit(1)

    with CSV_PATH.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS, delimiter=";")
        writer.writeheader()
        writer.writerows(HOLD_CASES)

    sha256 = hashlib.sha256(CSV_PATH.read_bytes()).hexdigest()
    manifest = {
        "dataset": str(CSV_PATH.relative_to(AVALIACAO_ROOT)),
        "version": "1.0",
        "created_at": datetime.now().isoformat(),
        "n_total": len(HOLD_CASES),
        "by_dificuldade": {
            d: sum(1 for c in HOLD_CASES if c["dificuldade"] == d)
            for d in ("facil", "medio", "dificil")
        },
        "sha256_csv": sha256,
        "items": manifest_items,
    }
    MANIFEST_PATH.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n[OK] Holdout congelado em {CSV_PATH} (N={len(HOLD_CASES)}, sha256={sha256[:12]}...)")


if __name__ == "__main__":
    main()
