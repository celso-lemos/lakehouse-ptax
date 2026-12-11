"""Parâmetros do projeto e acesso à API PTAX."""
import json
import re
from urllib.parse import urlencode
from urllib.request import urlopen

MOEDAS = ("USD", "EUR")
BASE = "https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata/"
CONSULTA = "CotacaoMoedaPeriodo(moeda=@moeda,dataInicial=@dataInicial,dataFinalCotacao=@dataFinalCotacao)"
CAMPOS = {"cotacaoCompra", "cotacaoVenda", "dataHoraCotacao", "tipoBoletim"}


def parametros(dbutils):
    dbutils.widgets.text("catalogo", "lakehouse_ptax")
    dbutils.widgets.text("ano", "2025")
    catalogo = dbutils.widgets.get("catalogo")
    ano = dbutils.widgets.get("ano")
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", catalogo):
        raise ValueError("Use letras minúsculas, números e _ no catálogo, começando com letra.")
    if not re.fullmatch(r"20[0-9]{2}", ano):
        raise ValueError("Informe um ano no formato AAAA, entre 2000 e 2099.")
    return catalogo, int(ano)


def moeda_widget(dbutils):
    dbutils.widgets.dropdown("moeda", "USD", list(MOEDAS))
    moeda = dbutils.widgets.get("moeda")
    if moeda not in MOEDAS:
        raise ValueError(f"Moeda deve ser uma de {MOEDAS}.")
    return moeda


def caminho_landing(catalogo, ano, moeda):
    return f"/Volumes/{catalogo}/bronze/landing/ptax/ano={ano}/moeda={moeda}/boletins.json"


def ler_boletins(conteudo):
    payload = json.loads(conteudo)
    if payload.get("@odata.nextLink") or payload.get("odata.nextLink"):
        raise ValueError("Resposta PTAX paginada. Reduza a janela antes de gravar a landing.")
    registros = payload["value"]
    if not isinstance(registros, list) or not registros:
        raise ValueError("A PTAX retornou uma lista de boletins vazia ou inválida.")
    if any(not isinstance(item, dict) or not CAMPOS <= item.keys() for item in registros):
        raise ValueError("A resposta PTAX não contém os campos esperados em todos os boletins.")
    total_api = payload.get("@odata.count", payload.get("odata.count", len(registros)))
    if int(total_api) != len(registros):
        raise ValueError(f"Resposta incompleta: API indicou {total_api} e vieram {len(registros)}.")
    return registros


def consultar(ano, moeda):
    consulta = urlencode({
        "@moeda": f"'{moeda}'",
        "@dataInicial": f"'01-01-{ano}'",
        "@dataFinalCotacao": f"'12-31-{ano}'",
        "$format": "json",
    })
    with urlopen(f"{BASE}{CONSULTA}?{consulta}", timeout=35) as resposta:
        conteudo = resposta.read()
        status = resposta.status
    return status, conteudo, ler_boletins(conteudo)
