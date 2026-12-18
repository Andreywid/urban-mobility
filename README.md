# Urban Mobility Analytics

Desenvolvi este pipeline para acompanhar como o volume de corridas e a receita dos táxis amarelos de Nova York variam ao longo do mês. A partir dos arquivos da [NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), o Python trata as viagens e o PostgreSQL reúne os indicadores por dia de embarque.

## Arquitetura Medallion

| Camada | Processamento |
| --- | --- |
| **Bronze** | O [download](src/download.py) preserva o Parquet original em `data/bronze/`. Nas próximas execuções, o pipeline verifica o arquivo antes de reutilizá-lo. |
| **Silver** | O [tratamento com pandas](src/silver.py) remove duplicatas, calcula a duração e sinaliza corridas inválidas e viagens acima de seis horas. O PostgreSQL valida o lote antes de atualizar `silver.yellow_taxi_trips`. |
| **Gold** | O dbt cria e testa a view [`gold.vw_daily_taxi_metrics`](dbt/models/vw_daily_taxi_metrics.sql) com os indicadores diários das corridas válidas. |

## Como executar

Na raiz do projeto, use o Docker Compose para iniciar o PostgreSQL e processar o arquivo completo de **janeiro de 2025**. A primeira execução exige acesso à internet.

```sh
docker compose up -d --wait db
docker compose run --rm --build app
```

O terminal exibe as [corridas da Silver por tipo de pagamento](sql/03_trips_by_payment.sql), inclusive as inválidas, e os [indicadores diários da Gold](sql/04_daily_metrics.sql).

### Incluir fevereiro (opcional)

Depois da primeira carga, execute a [DAG do Airflow](dags/urban_mobility.py). Ela baixa o arquivo de fevereiro, reutiliza o de janeiro e processa os dois meses com PySpark.

```sh
docker compose --profile full run --rm --build airflow
```

## Resultados

| Arquivos de 2025 | Corridas na Silver | Válidas | Cartão ou dinheiro | Receita (US$) | Ticket médio (US$) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Janeiro | 3.475.226 | 3.324.463 | 2.791.841 | 76.393.387,51 | 27,36 |
| Janeiro e fevereiro | 7.052.769 | 6.746.483 | 5.423.506 | 148.253.326,87 | 27,34 |

Todas as corridas válidas entram na contagem e na distância média em milhas. A receita soma apenas os valores das corridas válidas pagas com cartão de crédito ou dinheiro. Dividi essa soma pelo número dessas corridas (`paid_trips`) para calcular o ticket médio do período. [Decisões técnicas](docs/decisoes-tecnicas.md)

### Conferir os dados

O primeiro comando mostra os totais por arquivo e os motivos de invalidez. O segundo testa as regras da Silver e compara a Gold com os indicadores recalculados a partir da Bronze.

```sh
docker compose run --rm app python -m src.report
docker compose run --rm app python -m pytest -q tests/test_silver.py tests/check_totals.py
```

Use `docker compose down` para parar os serviços e manter os dados nos volumes.
