# Urban Mobility Analytics

Desenvolvi um pipeline em Python e PostgreSQL para analisar as corridas dos táxis amarelos de Nova York. Com os arquivos mensais da [NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), calculei o total de corridas, a receita, o ticket médio e a distância média por dia de embarque.

## Arquitetura Medallion

| Camada | Processamento |
| --- | --- |
| **Bronze** | O [script de download](src/download.py) salva o Parquet original em `data/bronze/` e o reutiliza nas próximas execuções. |
| **Silver** | O [tratamento com pandas](src/silver.py) remove duplicatas, calcula a duração e marca corridas inválidas antes da carga em `silver.yellow_taxi_trips`. |
| **Gold** | O dbt cria e testa a view [`gold.vw_daily_taxi_metrics`](dbt/models/vw_daily_taxi_metrics.sql) a partir das corridas válidas e da tabela `silver.ref_payment_type`. |

## Como executar

Na raiz do projeto, use o Docker Compose para iniciar o PostgreSQL e processar o arquivo completo de **janeiro de 2025**. A primeira execução exige acesso à internet.

```sh
docker compose up -d --wait db
docker compose run --rm --build app
```

O terminal exibe as [corridas por tipo de pagamento](sql/03_trips_by_payment.sql) e os [indicadores diários](sql/04_daily_metrics.sql).

### Incluir fevereiro (opcional)

Depois da primeira carga, execute a [DAG do Airflow](dags/urban_mobility.py). Ela baixa o arquivo de fevereiro, reutiliza o de janeiro e processa os dois meses com PySpark.

```sh
docker compose --profile full run --rm --build airflow
```

## Resultados

| Arquivos de 2025 | Corridas na Silver | Corridas válidas | Receita (US$) |
| --- | ---: | ---: | ---: |
| Janeiro | 3.475.226 | 3.324.463 | 76.393.387,51 |
| Janeiro e fevereiro | 7.052.769 | 6.746.483 | 148.253.326,87 |

Todas as corridas válidas entram na contagem e na distância média, medida em milhas. Para a receita e o ticket médio, considerei apenas as pagas com cartão de crédito ou dinheiro. [Decisões técnicas](docs/decisoes-tecnicas.md)

### Conferir os dados

O primeiro comando mostra os totais por arquivo. O segundo testa as regras da Silver e compara a Gold com os indicadores recalculados a partir da Bronze.

```sh
docker compose run --rm app python -m src.report
docker compose run --rm app python -m pytest -q tests/test_silver.py tests/check_totals.py
```

Use `docker compose down` para parar os serviços e manter os dados nos volumes.
