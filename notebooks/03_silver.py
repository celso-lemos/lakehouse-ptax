# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver com contrato
# MAGIC Uma linha por moeda e data. O horário local da publicação identifica a versão.
# MAGIC Só entram boletins de fechamento. Uma regra de qualidade violada interrompe a tarefa
# MAGIC antes do MERGE. Repetições com horários diferentes ficam no relatório de escopo.

# COMMAND ----------

from ptax import MOEDAS, parametros

catalogo, ano = parametros(dbutils)
destino = f"`{catalogo}`.silver.cotacoes_diarias"
bronze = " UNION ALL ".join(
    f"SELECT ano, moeda, boletim_json FROM `{catalogo}`.bronze.ptax_{moeda.lower()}_raw WHERE ano = {ano}"
    for moeda in MOEDAS
)
spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW ptax_boletins AS
    SELECT ano, moeda,
        get_json_object(boletim_json, '$.tipoBoletim') AS boletim,
        try_cast(get_json_object(boletim_json, '$.dataHoraCotacao') AS TIMESTAMP_NTZ) AS publicado_em,
        try_cast(get_json_object(boletim_json, '$.cotacaoCompra') AS DECIMAL(12,4)) AS cotacao_compra,
        try_cast(get_json_object(boletim_json, '$.cotacaoVenda') AS DECIMAL(12,4)) AS cotacao_venda
    FROM ({bronze})
""")

escopo = spark.sql("""
    SELECT moeda, COUNT(*) AS bronze,
        count_if(boletim = 'Fechamento') AS fechamentos,
        COUNT(*) - count_if(boletim = 'Fechamento') AS fora_do_escopo,
        count_if(boletim IS NULL OR trim(boletim) = '') AS sem_tipo
    FROM ptax_boletins GROUP BY moeda ORDER BY moeda
""").collect()
for linha in escopo:
    print(linha.asDict())
if {linha.moeda for linha in escopo if linha.fechamentos > 0} != set(MOEDAS):
    raise ValueError("A Bronze precisa conter fechamentos de USD e EUR para o ano solicitado.")

spark.sql("""
    CREATE OR REPLACE TEMP VIEW ptax_fechamentos AS
    SELECT ano, moeda, CAST(publicado_em AS DATE) AS data_cotacao,
        publicado_em, cotacao_compra, cotacao_venda
    FROM ptax_boletins WHERE boletim = 'Fechamento'
""")
qualidade = spark.sql("""
    SELECT
        count_if(moeda IS NULL OR data_cotacao IS NULL) AS chave_nula,
        count_if(data_cotacao IS NULL OR year(data_cotacao) <> ano
            OR data_cotacao > current_date()) AS data_invalida,
        count_if(cotacao_compra IS NULL OR cotacao_venda IS NULL
            OR cotacao_compra <= 0 OR cotacao_venda <= 0
            OR cotacao_compra > cotacao_venda) AS cotacao_invalida
    FROM ptax_fechamentos
""").first().asDict()
qualidade["sem_tipo_boletim"] = sum(linha.sem_tipo for linha in escopo)
qualidade["linhas_com_versao_conflitante"] = spark.sql("""
    SELECT COALESCE(SUM(linhas), 0)
    FROM (
        SELECT COUNT(*) AS linhas FROM ptax_fechamentos
        GROUP BY moeda, data_cotacao, publicado_em
        HAVING COUNT(DISTINCT struct(cotacao_compra, cotacao_venda)) > 1
    )
""").first()[0]

spark.sql("""
    CREATE OR REPLACE TEMP VIEW ptax_diario AS
    SELECT moeda, data_cotacao, publicado_em, cotacao_compra, cotacao_venda
    FROM (
        SELECT *, ROW_NUMBER() OVER (
            PARTITION BY moeda, data_cotacao ORDER BY publicado_em DESC
        ) AS ordem
        FROM ptax_fechamentos
    ) WHERE ordem = 1
""")
qualidade["linhas_com_chave_repetida_apos_selecao"] = spark.sql("""
    SELECT COALESCE(SUM(linhas), 0)
    FROM (
        SELECT COUNT(*) AS linhas FROM ptax_diario
        GROUP BY moeda, data_cotacao HAVING COUNT(*) > 1
    )
""").first()[0]
for regra, violacoes in qualidade.items():
    print(f"Qualidade | {regra} | linhas com violação={violacoes}")
if any(qualidade.values()):
    raise ValueError("Falha de qualidade. A Silver não foi atualizada.")

# COMMAND ----------

contagens_diarias = {
    linha.moeda: linha.dias
    for linha in spark.sql("SELECT moeda, COUNT(*) AS dias FROM ptax_diario GROUP BY moeda").collect()
}
for linha in escopo:
    dias = contagens_diarias[linha.moeda]
    print(f"{linha.moeda} | Bronze={linha.bronze} | fora do escopo={linha.fora_do_escopo} "
          f"| fechamentos={linha.fechamentos} | versões anteriores={linha.fechamentos - dias} "
          f"| fechamentos diários={dias}")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {destino} (
        moeda STRING NOT NULL COMMENT 'Código ISO da moeda estrangeira',
        data_cotacao DATE NOT NULL COMMENT 'Data local do fechamento, parte da chave',
        publicado_em TIMESTAMP_NTZ NOT NULL COMMENT 'Horário local do boletim PTAX, usado como versão',
        cotacao_compra DECIMAL(12,4) NOT NULL COMMENT 'Reais por unidade da moeda na cotação de compra',
        cotacao_venda DECIMAL(12,4) NOT NULL COMMENT 'Reais por unidade da moeda na cotação de venda'
    ) USING DELTA COMMENT 'Fechamento PTAX mais recente por moeda e dia'
""")

merge = f"""
    MERGE INTO {destino} AS alvo
    USING ptax_diario AS novo
    ON alvo.moeda = novo.moeda AND alvo.data_cotacao = novo.data_cotacao
    WHEN MATCHED AND novo.publicado_em > alvo.publicado_em THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
"""
for tentativa in (1, 2):
    resultado = spark.sql(merge).first().asDict()
    afetadas = resultado["num_affected_rows"]
    print(f"MERGE {tentativa} | linhas afetadas={afetadas} | métricas={resultado}")
    if tentativa == 2 and afetadas != 0:
        raise ValueError("O segundo MERGE deveria afetar zero linhas.")

contagens_silver = {
    linha.moeda: linha.dias
    for linha in spark.sql(f"""
        SELECT moeda, COUNT(*) AS dias FROM {destino}
        WHERE year(data_cotacao) = {ano} GROUP BY moeda
    """).collect()
}
print(f"Bronze após filtro e seleção={contagens_diarias} | Silver={contagens_silver}")
if contagens_silver != contagens_diarias:
    raise ValueError("A contagem da Silver diverge do escopo diário conferido na Bronze.")
