# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Estrutura
# MAGIC Cria o catálogo, os três schemas e a pasta gerenciada para as respostas do Banco Central.

# COMMAND ----------

from ptax import parametros

catalogo, _ = parametros(dbutils)
spark.sql(f"CREATE CATALOG IF NOT EXISTS `{catalogo}` COMMENT 'Projeto de câmbio PTAX'")
for camada in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalogo}`.`{camada}`")
spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS `{catalogo}`.bronze.landing
    COMMENT 'Respostas originais da API PTAX por ano e moeda'
""")
print(f"Estrutura disponível em {catalogo}: bronze, silver, gold e bronze.landing.")
