# Impacto do câmbio no orçamento de compras internacionais

Projeto final do curso de Lakehouse no Databricks Free Edition.

**Pergunta de negócio.** Quanto variaria, em reais, o custo de uma compra fictícia de 10.000 dólares ou 10.000 euros conforme o dia do mês escolhido, em 2025?

A simulação usa a cotação de **venda** de fechamento como referência em reais por unidade da moeda estrangeira. As duas moedas são analisadas separadamente. O cálculo considera apenas a cotação, sem tarifas, impostos ou margem bancária.

## Fonte e recorte

A [API PTAX do Banco Central do Brasil](https://dadosabertos.bcb.gov.br/dataset/taxas-de-cambio-todos-os-boletins-diarios) fornece boletins em JSON sem chave. A função `CotacaoMoedaPeriodo` recebe uma moeda e duas datas no formato `MM-DD-AAAA`. O projeto consulta USD e EUR de 01/01/2025 a 31/12/2025, inclusive. A resposta de referência coube em uma chamada por moeda e não trouxe link de continuação. O código interrompe a extração se encontrar paginação, uma resposta vazia, campos ausentes ou divergência na contagem informada pelo serviço.

## Da API à Gold

| Etapa | Unidade de dados e decisão |
| --- | --- |
| Estrutura | Catálogo próprio `lakehouse_ptax`, schemas `bronze`, `silver` e `gold` e volume gerenciado `bronze.landing`. |
| Landing | Um corpo JSON original por moeda e ano em `ptax/ano=AAAA/moeda=XXX/boletins.json`. A extração relê o arquivo e compara bytes e contagem com a resposta antes de seguir. |
| Bronze | Um registro por boletim retornado. O mesmo notebook recebe os widgets `ano` e `moeda` e deriva o arquivo e a tabela `ptax_usd_raw` ou `ptax_eur_raw`. A escrita Delta sobrescreve somente o ano escolhido na tabela da moeda, evitando duplicação em reexecuções e incorporando revisões do arquivo histórico. |
| Silver | Uma linha por moeda e data em `silver.cotacoes_diarias`. A tabela tem colunas tipadas e documentadas. Mantemos somente o boletim `Fechamento`. A chave é `(moeda, data_cotacao)`. O endpoint fornece o horário da publicação e não traz um campo separado de última atualização. Usamos esse horário como versão local em `TIMESTAMP_NTZ`. Se houver dois fechamentos no dia, fica o de horário mais recente. |
| Gold mensal | `gold.cambio_mensal` responde qual foi a cotação média, mínima e máxima de venda por mês e moeda e informa quantos dias entraram no cálculo. |
| Gold de orçamento | `gold.cenarios_orcamento` responde quanto custariam 10.000 unidades aos extremos mensais. A diferença entre o maior e o menor custo mostra a variação em reais. |

Na consulta de referência, cada moeda teve dois boletins de fechamento em 23/04/2025, com a mesma cotação e horários diferentes. O notebook registra quantas versões foram descartadas. O `MERGE` insere uma chave nova e só atualiza uma chave existente se o horário recebido for maior. A Silver executa o mesmo `MERGE` duas vezes e exige zero linhas afetadas na segunda execução.

## Qualidade e conferências

A Silver imprime o número de linhas que viola cada regra e faz o Job falhar antes de atualizar a tabela se houver qualquer violação.

- **Boletim identificado.** O tipo não pode estar ausente ou em branco, pois ele determina o escopo.
- **Chave preenchida.** Moeda e data precisam estar preenchidas nos fechamentos.
- **Data válida.** A data de fechamento deve pertencer ao ano consultado e não pode estar no futuro.
- **Cotações válidas.** Compra e venda devem ser positivas, e a compra deve ser menor ou igual à venda. Essa relação foi observada nos dados de referência das duas moedas.
- **Versão consistente.** Uma moeda com o mesmo dia e horário deve ter os mesmos valores de compra e venda.
- **Chave única.** Após escolher a versão mais recente, cada par de moeda e data pode aparecer uma única vez.

A extração compara API e Landing. A Bronze compara Landing e Bronze. A Silver mostra a contagem antes e depois do filtro de fechamento e da escolha da versão, por moeda. As duas Gold reconciliam a **soma de dias com cotação** com a Silver por ano e moeda. A Gold de orçamento também confere cada cenário mensal contra os extremos calculados diretamente na Silver.

## Referência de 2025

| Moeda | Boletins na API | Fechamentos | Versões anteriores | Dias distintos |
| --- | ---: | ---: | ---: | ---: |
| USD | 1.254 | 253 | 1 | 252 |
| EUR | 1.254 | 253 | 1 | 252 |

Abril foi o mês com maior diferença entre os custos nos dados de referência. A compra em dólares variou de **R$ 56.067,00** a **R$ 60.605,00**, diferença de **R$ 4.538,00**. Em euros, variou de **R$ 61.615,00** a **R$ 66.941,00**, diferença de **R$ 5.326,00**.

### Validação local

O pipeline foi conferido em Spark e Delta com as respostas originais acima. As duas moedas tiveram zero violações nas regras, o primeiro MERGE inseriu 504 linhas e o segundo alterou zero. A soma de dias em cada Gold bateu com a Silver: 252 para USD e 252 para EUR. As conferências do Databricks devem ser coletadas na execução do Job.

## Como executar

1. Conecte o repositório a um Git folder no seu Databricks Free Edition e abra o `databricks.yml` na pasta para usar o painel do bundle.
2. Selecione o target `dev`, clique em **Deploy** e rode o Job `pipeline_ptax`. A configuração define as dependências, usa computação serverless e roda **estrutura → extração e Bronze de USD → extração e Bronze de EUR → Silver → Gold**.
3. Abra a execução. Confira as contagens nos logs de extração, Bronze, Silver e Gold e guarde o print do Job com todas as tarefas verdes.

O padrão do Job é `ano=2025` e `origem=api`. Se a computação serverless do workspace bloquear a chamada externa, rode com `origem=snapshot` para reproduzir a carga de 2025 com os dois JSONs originais já extraídos da fonte. O [manifesto dos arquivos](dados/ptax/manifesto.json) registra o HTTP, a data da consulta, a contagem e o SHA-256 de cada resposta. Registre no formulário qual origem foi usada no Job.

Pelo terminal do VS Code, com a [CLI do Databricks](https://docs.databricks.com/aws/en/dev-tools/cli/install) instalada, os comandos equivalentes são:

```bash
databricks auth login --host "https://ENDERECO-DO-SEU-WORKSPACE" --profile ptax
databricks bundle validate -t dev -p ptax
databricks bundle deploy -t dev -p ptax
databricks bundle run -t dev -p ptax pipeline_ptax
```

O [formulário de entrega](https://github.com/ckoliveiraa/lakehouse-sismico/issues/new?template=projeto-final.yml) pede o repositório público, a fonte e a pergunta, as contagens e regras de qualidade, o segundo MERGE com zero mudanças e o print do Job. Use os resultados da execução do seu workspace.
