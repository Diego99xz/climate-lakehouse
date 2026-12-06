# Climate Lakehouse

## 1. Apresentação

Pipeline de Engenharia de Dados para coletar, validar e analisar dados meteorológicos históricos das capitais brasileiras. O projeto aplica arquitetura Medalhão, ingestão incremental com Auto Loader, transformações idempotentes em Delta Lake e orquestração parametrizada com Lakeflow Jobs e Databricks Asset Bundles.

[![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)](https://www.databricks.com/)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-003366)](https://delta.io/)
[![Open-Meteo](https://img.shields.io/badge/Dados-Open--Meteo-2E8B57)](https://open-meteo.com/)

## Destaques do processamento nacional

| Indicador | Resultado |
| --- | --- |
| Capitais brasileiras processadas | 27/27 (100% das capitais) |
| Regiões brasileiras representadas | 5 |
| Período | 365 dias de 2025 |
| Arquivos JSON na Landing | 324 |
| Registros diários distintos na Silver | 9.855 |
| Tabelas Delta no Unity Catalog | 30 |
| Regras de Data Quality na Silver | 9 |
| Reconciliação das capitais | Aprovada, zero inconsistências |

**Escopo geográfico:** a cobertura de 100% refere-se às 27 capitais brasileiras, não à totalidade do território brasileiro.

## Sumário

- [1. Apresentação](#1-apresentação)
- [2. Tecnologias](#2-tecnologias)
- [3. Objetivo e perguntas de negócio](#3-objetivo-e-perguntas-de-negócio)
- [4. Arquitetura](#4-arquitetura)
- [5. Fonte dos dados](#5-fonte-dos-dados)
- [6. Camadas Medalhão](#6-camadas-medalhão)
- [7. Data Quality](#7-data-quality)
- [8. Orquestração](#8-orquestração)
- [9. Estrutura do repositório](#9-estrutura-do-repositório)
- [10. Como executar](#10-como-executar)
- [11. Testes e evidências](#11-testes-e-evidências)
- [12. Decisões técnicas](#12-decisões-técnicas)
- [13. Limitações e escopo](#13-limitações-e-escopo)
- [14. Autor e referências](#14-autor-e-referências)

## 2. Tecnologias

| Tecnologia | Uso no projeto |
| --- | --- |
| Python | Parametrização, ingestão e validações |
| PySpark | Leitura, transformação e qualidade dos dados |
| Spark SQL | Agregações e reconciliações na Gold |
| Databricks | Plataforma de processamento e armazenamento |
| Delta Lake | Tabelas das camadas Bronze, Silver e Gold |
| Unity Catalog | Governança de tabelas e volumes |
| Auto Loader | Ingestão incremental dos arquivos JSON |
| Lakeflow Jobs | Orquestração das etapas do pipeline |
| Databricks Asset Bundles | Versionamento e implantação do Job |
| Serverless Compute | Execução das tasks no Free Edition |
| Open-Meteo API | Fonte dos dados meteorológicos históricos |
| Git e GitHub | Versionamento do código e colaboração |
| YAML | Configuração do Bundle e do Job |

## 3. Objetivo e perguntas de negócio

O pipeline processa dados diários de temperatura, precipitação e vento para as capitais brasileiras. Os dados passam por validações de qualidade e são consolidados em indicadores anuais de temperatura e mensais de precipitação.

Os indicadores implementados permitem responder perguntas como:

- Qual é a temperatura média, máxima e mínima anual por capital?
- Quantos dias tiveram temperatura máxima igual ou superior a 30 °C ou 35 °C?
- Qual foi o total e a média diária de precipitação por capital e mês?
- Quantos dias tiveram chuva, precipitação de pelo menos 20 mm ou de pelo menos 50 mm?
- Qual foi a maior precipitação diária e o total de horas com precipitação em cada mês?
- Qual percentual dos dias de cada mês teve chuva ou precipitação elevada?

Os limites de 30 °C, 35 °C, 20 mm e 50 mm são critérios analíticos definidos pelo projeto; não são apresentados como classificações meteorológicas oficiais. Os resultados numéricos de clima não são inferidos neste documento.

## 4. Arquitetura

```mermaid
flowchart LR
    API["Open-Meteo Historical Weather API<br/>ERA5"] -->|"JSON diário em arquivos mensais"| LANDING

    subgraph UC["Unity Catalog"]
        LANDING["Landing<br/>Volume com JSON por cidade, ano e mês"]
        BRONZE["Bronze<br/>Tabelas Delta por cidade"]
        SILVER["Silver<br/>Tabela Delta compartilhada"]
        GOLD["Gold<br/>Indicadores Delta"]
    end

    LANDING -->|"Auto Loader cloudFiles<br/>schema e checkpoint"| BRONZE
    BRONZE -->|"Normalização diária<br/>e nove regras de qualidade"| SILVER
    SILVER -->|"Agregação SQL<br/>granularidade e reconciliação"| GOLD
```

### Unity Catalog

Os recursos do pipeline estão organizados no catálogo `clima`:

| Schema | Recursos |
| --- | --- |
| `clima.bronze` | 27 tabelas Delta e os volumes `landing` e `checkpoints` |
| `clima.silver` | Tabela Delta `clima.silver.eventos_climaticos` |
| `clima.gold` | Tabelas Delta `clima.gold.indicadores_temperatura` e `clima.gold.indicadores_precipitacao` |

São 30 tabelas Delta no total — 27 Bronze, uma Silver e duas Gold — além dos dois volumes Bronze.

![Estrutura do Unity Catalog com o catálogo clima, schemas, tabelas e volumes do pipeline](docs/evidencias/03_unity_catalog.png)

*Estrutura observada no Unity Catalog: tabelas Bronze por capital, volumes de Landing e checkpoints, tabela Silver compartilhada e tabelas Gold.*

## 5. Fonte dos dados

Os dados são consultados pela [Historical Weather API da Open-Meteo](https://open-meteo.com/en/docs/historical-weather-api), no endpoint de arquivo histórico, usando o modelo de reanálise **ERA5**. O escopo nacional validado neste projeto é o ano de **2025**, para **27 capitais**, abrangendo as cinco regiões brasileiras.

As variáveis diárias solicitadas são:

- `temperature_2m_max`, `temperature_2m_min` e `temperature_2m_mean`.
- `precipitation_sum` e `precipitation_hours`.
- `wind_speed_10m_max`.

Os arquivos de origem são JSON mensais, organizados por cidade, ano e mês na Landing. Após a normalização, os registros da Silver têm granularidade diária, com uma linha por cidade e data.

ERA5 é um produto de reanálise: combina observações com modelos para estimar condições meteorológicas em uma grade. Não deve ser interpretado como medição direta de uma estação meteorológica específica. A Open-Meteo informa que seus dados de API são oferecidos sob [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). O uso gratuito da API é destinado a fins não comerciais, conforme os [termos da Open-Meteo](https://open-meteo.com/en/terms).

**Atribuição da fonte:** dados meteorológicos históricos fornecidos pela [Open-Meteo](https://open-meteo.com/), baseados em ERA5; dados transformados e agregados por este projeto. Consulte a [licença CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) e os [termos de uso](https://open-meteo.com/en/terms).

## 6. Camadas Medalhão

### Landing

Armazena as respostas JSON da API em arquivos mensais, organizados por cidade e ano. Quando a extração está desabilitada, o pipeline reutiliza os arquivos já disponíveis, após as validações previstas.

### Bronze

O Auto Loader lê os JSON com `cloudFiles` e grava os dados de origem em tabelas Delta separadas por cidade. Cada cidade tem seu próprio caminho de checkpoint e de schema do Auto Loader. A ingestão incremental preserva a estrutura recebida e valida aspectos como arquivos, calendário e dados resgatados.

### Silver

Uma tabela Delta compartilhada contém os registros meteorológicos normalizados em granularidade diária. A transformação tipa os campos, deduplica por cidade e data, aplica regras de qualidade e usa `MERGE` com a versão de ingestão para permitir reexecuções idempotentes.

### Gold

Um notebook exclusivamente SQL produz indicadores anuais de temperatura e mensais de precipitação. Também verifica a granularidade esperada, reconcilia os totais com a Silver e executa asserções que interrompem a task quando há inconsistências.

## 7. Data Quality

A Silver implementa nove regras:

| Regra | Validação |
| --- | --- |
| DQ01 | Chave composta `cidade_id` e `data` nula |
| DQ02 | Variáveis meteorológicas nulas ou NaN |
| DQ03 | Temperaturas fora da ordem mínima ≤ média ≤ máxima |
| DQ04 | Precipitação negativa |
| DQ05 | Horas de precipitação fora do intervalo de 0 a 24 |
| DQ06 | Velocidade do vento negativa |
| DQ07 | Data futura |
| DQ08 | Timestamp de versão nulo |
| DQ09 | Chaves duplicadas após a deduplicação |

As demais validações verificam a seleção e o calendário anual, a presença e consistência dos arquivos mensais, os dados da Bronze, a unicidade e cobertura diária da Silver, a granularidade das tabelas Gold e a reconciliação de volumes e indicadores entre Silver e Gold. Uma inconsistência provoca erro em vez de ser tratada como sucesso.

![Resultado das regras DQ01 a DQ08 para a cidade de Rio Branco](docs/evidencias/04_data_quality.png)

*A captura mostra a execução de DQ01 a DQ08 para Rio Branco; ela não demonstra a regra DQ09.*

## 8. Orquestração

O Lakeflow Job é definido em [resources/climate_lakehouse.job.yml](resources/climate_lakehouse.job.yml) e implantado pelo Bundle configurado em [databricks.yml](databricks.yml). A execução é sob demanda, sem agendamento recorrente.

```mermaid
flowchart TD
    R["resolver_cidades<br/>valida seleção e publica task value"] -->|"ALL_SUCCESS"| B
    B["bronze_por_cidade<br/>For each, concorrência 1<br/>bronze_ingestao_por_cidade"]
    B -->|"ALL_SUCCESS após as iterações"| S
    S["silver_por_cidade<br/>For each, concorrência 1<br/>silver_normalizacao_por_cidade"]
    S -->|"ALL_SUCCESS após as iterações"| G["gold_agregacao<br/>consolidação global"]
    G -->|"ALL_SUCCESS"| V["validar_completude<br/>reconciliação final"]
```

![Grafo do Lakeflow Job com as tasks principais e as duas iterações For each](docs/evidencias/01_lakeflow_job.png)

*Grafo do Job `climate_lakehouse`: Bronze e Silver executadas sequencialmente por cidade, seguidas pela Gold e validação final.*

O Job possui cinco tasks principais. O resolver valida os IDs selecionados a partir da fonte centralizada em [config/cidades.py](config/cidades.py) e publica a lista para as iterações via task values. Bronze e Silver percorrem a mesma lista em duas For each tasks sequenciais; a Silver só começa após o sucesso de todas as iterações da Bronze. A Gold consolida os dados existentes na tabela Silver depois da conclusão de todas as cidades selecionadas.

As tasks dependentes usam `ALL_SUCCESS`. Uma falha impede o avanço para as etapas seguintes e a validação final reprovada deixa o Job com falha. `max_concurrent_runs` e a concorrência das iterações estão configurados como `1`. O Job usa Serverless com `environment_version: "6"`, sem cluster clássico. As tasks não têm retries automáticos; o timeout do Job é de quatro horas, e os timeouts das tasks variam entre cinco e 30 minutos, conforme o YAML.

As quatro notebook tasks Python recebem o parâmetro técnico `project_root` para localizar o pacote `config` no workspace. Esse parâmetro não é um parâmetro de negócio do Job e não é enviado à Gold.

## 9. Estrutura do repositório

```text
climate-lakehouse/
├── config/
│   ├── __init__.py
│   └── cidades.py
├── docs/
│   └── evidencias/
│       ├── 01_lakeflow_job.png
│       ├── 02_historico_execucoes.png
│       ├── 03_unity_catalog.png
│       ├── 04_data_quality.png
│       └── 05_reconciliacao_nacional.png
├── exploration/
│   └── exploracao_api_open_meteo.ipynb
├── notebooks/
│   ├── auxiliares/
│   │   ├── resolver_cidades.ipynb
│   │   └── validar_completude.ipynb
│   ├── bronze_ingestao.ipynb
│   ├── gold_agregacao.ipynb
│   └── silver_normalizacao.ipynb
├── resources/
│   └── climate_lakehouse.job.yml
├── .gitignore
├── databricks.yml
└── README.md
```

| Arquivo | Responsabilidade |
| --- | --- |
| `config/cidades.py` | Fonte única dos IDs, nomes, UFs, coordenadas e fusos das 27 capitais |
| `notebooks/auxiliares/resolver_cidades.ipynb` | Valida parâmetros e resolve a lista de cidades selecionadas |
| `notebooks/bronze_ingestao.ipynb` | Extração opcional, arquivos Landing e ingestão incremental Bronze |
| `notebooks/silver_normalizacao.ipynb` | Normalização, qualidade, deduplicação e `MERGE` |
| `notebooks/gold_agregacao.ipynb` | Indicadores SQL e reconciliações Silver x Gold |
| `notebooks/auxiliares/validar_completude.ipynb` | Validação final da cobertura entre as camadas |
| `resources/climate_lakehouse.job.yml` | Definição das tasks, parâmetros e dependências do Job |
| `databricks.yml` | Configuração do Bundle, sincronização e target `dev` |
| `.gitignore` | Exclusão de artefatos locais e arquivos que não devem ser versionados |

## 10. Como executar

### Pré-requisitos

- Workspace Databricks Free Edition e Databricks CLI configurados.
- Databricks CLI v1.30.0 foi a versão usada na validação do projeto.
- Perfil de autenticação local `dev` válido.
- Acesso e permissões aos recursos usados no Unity Catalog.
- Catálogo `clima`, schemas `bronze`, `silver` e `gold`, além dos volumes `clima.bronze.landing` e `clima.bronze.checkpoints`, disponíveis no workspace.
- Para `extrair=nao`, arquivos mensais válidos previamente disponíveis na Landing.

Os notebooks não criam o catálogo, os schemas nem os volumes. O notebook Silver cria a tabela compartilhada com `CREATE TABLE IF NOT EXISTS`; a saída Bronze é escrita pelo sink `.toTable`; a Gold cria ou substitui suas tabelas de indicadores. Portanto, os namespaces e os volumes necessários são pré-requisitos do workspace, e as permissões devem permitir leitura e escrita.

### Validar e implantar

Na raiz do repositório:

```bash
databricks auth profiles
databricks bundle validate -t dev
databricks bundle sync --dry-run -t dev
databricks bundle deploy -t dev
```

Após o deploy, abra o Job `climate_lakehouse` na interface do Lakeflow Jobs, escolha executar sob demanda e informe os parâmetros da execução. A execução nacional foi processada em lotes para controlar o consumo das cotas do Free Edition.

### Parâmetros do Job

| Parâmetro | Padrão | Descrição |
| --- | --- | --- |
| `ano` | `2025` | Ano consultado e validado |
| `cidades` | `sao_paulo,rio_de_janeiro` | IDs separados por vírgula ou `todas` |
| `extrair` | `nao` | Define se a etapa Bronze consulta a API |

- `extrair=sim`: consulta a Open-Meteo para a cidade e o ano informados e cria ou reutiliza os arquivos mensais conforme a lógica do notebook.
- `extrair=nao`: não solicita dados novos à API; requer que os arquivos válidos já estejam disponíveis na Landing.

O parâmetro `cidades` é textual e usa IDs definidos em `config/cidades.py`; não é uma lista JSON fornecida manualmente. A execução de todas as capitais pode ser solicitada com `cidades=todas`, respeitando as cotas do ambiente.

## 11. Testes e evidências

Foram realizados testes interativos dos notebooks, validação de idempotência, reconciliação Bronze x Silver e Silver x Gold, validação do Asset Bundle, simulação da sincronização, deploy bem-sucedido e testes automatizados positivo e negativo isolado com `cidade_invalida`. O processamento nacional foi executado em lotes e a reconciliação nacional definitiva foi aprovada.

Não se afirma que foram testadas falhas internas em todas as iterações das For each tasks.

![Histórico de execuções do Lakeflow Job, com sete execuções bem-sucedidas e uma falha intencional](docs/evidencias/02_historico_execucoes.png)

*Histórico do Job: sete execuções bem-sucedidas e uma falha intencional no teste com `cidade_invalida`.*

### Resultado nacional — 2025

| Verificação | Resultado | Estado |
| --- | ---: | --- |
| Capitais processadas | 27/27 | Aprovado |
| Cobertura das regiões brasileiras | 5/5 | Aprovado |
| Arquivos JSON na Landing | 324/324 | Aprovado |
| Registros mensais na Bronze | 324/324 | Aprovado |
| Registros diários distintos na Silver | 9.855/9.855 | Aprovado |
| Indicadores anuais de temperatura na Gold | 27 linhas | Aprovado |
| Indicadores mensais de precipitação na Gold | 324 linhas | Aprovado |
| Inconsistências na reconciliação nacional | 0 | Aprovado |
| Cobertura das capitais brasileiras | 100% (27/27) | Aprovado |
| Reconciliação nacional | — | **Aprovada** |

![Reconciliação nacional aprovada para as 27 capitais, com 9.855 registros diários e zero inconsistências](docs/evidencias/05_reconciliacao_nacional.png)

*Reconciliação consolidada do escopo de capitais de 2025: 27/27 aprovadas, 9.855 registros Silver e nenhuma inconsistência. A cobertura representa as capitais, não todos os pontos do território brasileiro.*

## 12. Decisões técnicas

- **Arquitetura Medalhão:** separa arquivos de origem, ingestão estruturada, dados normalizados e indicadores de consumo.
- **Arquivos mensais e registros diários:** os arquivos mensais preservam a resposta da fonte; a Silver expõe os dados no nível diário, adequado às validações e agregações implementadas.
- **Auto Loader e checkpoints por cidade:** permitem acompanhar a ingestão incremental de cada origem sem compartilhar o estado entre cidades.
- **Delta `MERGE`:** atualiza registros pela chave composta `cidade_id` e `data`, aplicando a versão de ingestão e suportando reexecuções idempotentes.
- **Capitais centralizadas:** `config/cidades.py` evita duplicar a lista em configurações do Job e em notebooks.
- **Execução serializada e em lotes:** limita a concorrência na tabela Silver compartilhada e ajuda a administrar as cotas gratuitas.
- **Serverless:** é o compute disponível no Free Edition e evita a configuração de clusters clássicos.
- **Infraestrutura como código:** Bundle e Job versionados tornam a configuração revisável e reproduzível.

## 13. Limitações e escopo

- O Databricks Free Edition tem cotas de uso e limitações de recursos; execuções podem precisar ser divididas em lotes. Consulte as [limitações oficiais do Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).
- A documentação atual do Free Edition informa o limite de cinco tasks de Job concorrentes por conta e que o compute pode ficar indisponível após exceder as cotas. O Job deste projeto limita a concorrência das execuções e das iterações a um.
- Os resultados nacionais documentados cobrem 2025. Não há evidência de execução validada para múltiplos anos.
- ERA5 é uma reanálise meteorológica baseada em modelos e observações, não uma leitura direta de estação por capital.
- O projeto foi validado no Free Edition, não em ambiente produtivo; não há garantia de confiabilidade ou SLA desse ambiente gratuito.
- Não há registro de testes específicos da propagação de falhas internas de todas as iterações das For each tasks.
- O uso gratuito da API Open-Meteo está sujeito aos termos de uso não comerciais e às condições de atribuição da CC BY 4.0.

## 14. Autor e referências

**Autor:** [Diego Melo](https://github.com/Diego99xz)

### Referências oficiais

- [Python](https://docs.python.org/3/) · [PySpark](https://spark.apache.org/docs/latest/api/python/) · [Spark SQL](https://spark.apache.org/docs/latest/sql-ref.html)
- [Databricks Free Edition e limitações](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) · [Serverless Compute](https://docs.databricks.com/aws/en/compute/serverless/)
- [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/) · [Delta Lake](https://docs.databricks.com/aws/en/delta/) · [Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/)
- [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/) · [Databricks Asset Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)
- [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) · [termos de uso](https://open-meteo.com/en/terms) · [licença CC BY 4.0](https://open-meteo.com/en/licence)
- [Git](https://git-scm.com/doc) · [GitHub Docs](https://docs.github.com/) · [Especificação YAML 1.2.2](https://yaml.org/spec/1.2.2/)
