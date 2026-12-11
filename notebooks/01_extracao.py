# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Da API para a Landing
# MAGIC Guarda o JSON original. Compara o total retornado pela API com o arquivo relido no volume.

# COMMAND ----------

from hashlib import sha256
import json
from pathlib import Path

from ptax import caminho_landing, consultar, ler_boletins, moeda_widget, parametros

catalogo, ano = parametros(dbutils)
moeda = moeda_widget(dbutils)
dbutils.widgets.dropdown("origem", "api", ["api", "snapshot"])
origem = dbutils.widgets.get("origem")

if origem == "api":
    status, conteudo, registros = consultar(ano, moeda)
    total_api = len(registros)
elif origem == "snapshot":
    pasta = Path.cwd().parent / "dados" / "ptax"
    manifesto = json.loads((pasta / "manifesto.json").read_text(encoding="utf-8"))
    evidencia = manifesto[f"{ano}-{moeda}"]
    conteudo = (pasta / evidencia["arquivo"]).read_bytes()
    status, total_api = evidencia["http_status"], evidencia["boletins"]
    if status != 200 or sha256(conteudo).hexdigest() != evidencia["sha256"]:
        raise ValueError("O snapshot não corresponde à resposta registrada da API.")
else:
    raise ValueError("origem deve ser api ou snapshot.")

if len(ler_boletins(conteudo)) != total_api:
    raise ValueError("A contagem da resposta não confere com o total da extração.")

destino = Path(caminho_landing(catalogo, ano, moeda))
dbutils.fs.mkdirs(str(destino.parent))
destino.write_bytes(conteudo)

releitura = destino.read_bytes()
total_landing = len(ler_boletins(releitura))
if releitura != conteudo or total_landing != total_api:
    raise ValueError("O arquivo na Landing diverge do corpo recebido da API.")

print(f"{moeda}/{ano} | origem={origem} | HTTP={status} | API={total_api} | Landing={total_landing}")
