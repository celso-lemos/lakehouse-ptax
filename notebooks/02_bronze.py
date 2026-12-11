# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze por moeda e ano
# MAGIC Usa o mesmo notebook para as duas moedas. Carrega todos os boletins do arquivo e
# MAGIC substitui apenas o ano solicitado na tabela Delta da moeda, preservando os demais anos.

# COMMAND ----------

import json
from pathlib import Path

from ptax import caminho_landing, ler_boletins, moeda_widget, parametros

catalogo, ano = parametros(dbutils)
moeda = moeda_widget(dbutils)
arquivo = caminho_landing(catalogo, ano, moeda)
tabela = f"`{catalogo}`.bronze.ptax_{moeda.lower()}_raw"

registros = ler_boletins(Path(arquivo).read_bytes())
linhas = [(ano, moeda, arquivo, json.dumps(item, ensure_ascii=False)) for item in registros]
dados = spark.createDataFrame(linhas, "ano INT, moeda STRING, arquivo STRING, boletim_json STRING")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {tabela} (
        ano INT, moeda STRING, arquivo STRING, boletim_json STRING
    ) USING DELTA COMMENT 'Boletins da PTAX tal como recebidos para esta moeda'
""")
(dados.write.format("delta")
    .mode("overwrite")
    .option("replaceWhere", f"ano = {ano}")
    .saveAsTable(tabela))

total_bronze = spark.sql(f"SELECT COUNT(*) FROM {tabela} WHERE ano = {ano}").first()[0]
if total_bronze != len(registros):
    raise ValueError("A quantidade de boletins da Bronze diverge da Landing.")
print(f"{moeda}/{ano} | Landing={len(registros)} | Bronze={total_bronze}")
