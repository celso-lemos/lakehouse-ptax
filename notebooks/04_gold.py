# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold
# MAGIC Uma tabela mede o câmbio mensal. A outra estima o custo mínimo e máximo de
# MAGIC uma compra fictícia de 10.000 unidades de cada moeda. Todos os valores estão em reais.

# COMMAND ----------

from ptax import parametros

catalogo, _ = parametros(dbutils)
silver = f"`{catalogo}`.silver.cotacoes_diarias"
mensal = f"`{catalogo}`.gold.cambio_mensal"
orcamento = f"`{catalogo}`.gold.cenarios_orcamento"

spark.sql(f"""
    CREATE OR REPLACE TABLE {mensal} USING DELTA
    COMMENT 'Qual foi a cotação de venda média, mínima e máxima de cada moeda no mês?'
    AS SELECT moeda, trunc(data_cotacao, 'MM') AS mes,
        COUNT(*) AS dias_com_cotacao,
        CAST(AVG(cotacao_venda) AS DECIMAL(12,4)) AS venda_media,
        MIN(cotacao_venda) AS venda_minima,
        MAX(cotacao_venda) AS venda_maxima
    FROM {silver} GROUP BY moeda, trunc(data_cotacao, 'MM')
""")
spark.sql(f"""
    CREATE OR REPLACE TABLE {orcamento} USING DELTA
    COMMENT 'Quanto custaria em reais uma compra de 10 mil unidades nos extremos de cada mês?'
    AS SELECT moeda, mes, dias_com_cotacao, 10000 AS quantidade_moeda,
        CAST(10000 * venda_minima AS DECIMAL(18,2)) AS custo_minimo_brl,
        CAST(10000 * venda_maxima AS DECIMAL(18,2)) AS custo_maximo_brl,
        CAST(10000 * (venda_maxima - venda_minima) AS DECIMAL(18,2)) AS variacao_brl
    FROM {mensal}
""")

# COMMAND ----------

checagem = spark.sql(f"""
    WITH origem AS (
        SELECT moeda, trunc(data_cotacao, 'MM') AS mes, COUNT(*) AS dias_silver,
            MIN(cotacao_venda) * 10000 AS minimo, MAX(cotacao_venda) * 10000 AS maximo
        FROM {silver} GROUP BY moeda, trunc(data_cotacao, 'MM')
    )
    SELECT moeda, mes, dias_silver, mensal.dias_com_cotacao AS dias_cambio,
        cenario.dias_com_cotacao AS dias_orcamento,
        CASE WHEN origem.dias_silver = mensal.dias_com_cotacao
               AND origem.dias_silver = cenario.dias_com_cotacao
               AND cenario.quantidade_moeda = 10000
               AND origem.minimo = cenario.custo_minimo_brl
               AND origem.maximo = cenario.custo_maximo_brl
               AND origem.maximo - origem.minimo = cenario.variacao_brl
             THEN 0 ELSE 1 END AS divergencia
    FROM origem
    FULL OUTER JOIN {mensal} AS mensal USING (moeda, mes)
    FULL OUTER JOIN {orcamento} AS cenario USING (moeda, mes)
""")
checagem.createOrReplaceTempView("ptax_gold_conferencia")
resumo = spark.sql("""
    SELECT moeda, year(mes) AS ano, SUM(dias_silver) AS dias_silver,
        SUM(dias_cambio) AS dias_gold_cambio, SUM(dias_orcamento) AS dias_gold_orcamento,
        SUM(divergencia) AS meses_divergentes
    FROM ptax_gold_conferencia GROUP BY moeda, year(mes) ORDER BY ano, moeda
""").collect()
for linha in resumo:
    print(linha.asDict())
if not resumo or any(linha.meses_divergentes for linha in resumo):
    raise ValueError("As contagens ou os valores da Gold divergem dos calculados na Silver.")

print("Maiores variações mensais de custo por moeda, em reais")
display(spark.sql(f"""
    SELECT moeda, mes, custo_minimo_brl, custo_maximo_brl, variacao_brl
    FROM (
        SELECT *, ROW_NUMBER() OVER (
            PARTITION BY moeda, year(mes) ORDER BY variacao_brl DESC, mes
        ) AS ordem
        FROM {orcamento}
    ) WHERE ordem = 1
    ORDER BY mes, moeda
"""))
