# Decisões técnicas

## Processamento mensal

Guardei o Parquet original para repetir o tratamento sem outro download. Cada download gera um JSON com a URL, o horário em UTC, o tamanho, a quantidade de linhas e o SHA-256. Quando existe um hash registrado, a transformação o confere mesmo se executada separadamente.

Como janeiro coube em memória, usei pandas para tratar as colunas. Para os dois meses, usei o Airflow para executar as etapas em sequência e o PySpark para processar os dados em partições. [Comparei os resultados dos dois motores](../tests/test_parity.py) no mesmo arquivo de janeiro.

## Qualidade das corridas

O arquivo não tem um ID por corrida. Para preservar viagens que coincidem em horário e local, só removo duplicatas quando os 20 campos originais são iguais no mesmo arquivo.

Uma corrida válida exige desembarque posterior ao embarque, distância positiva e valor total maior ou igual a zero. Viagens acima de seis horas recebem um alerta e podem ser válidas. Mantive as inválidas na Silver para [consultar os motivos](../sql/05_inspect.sql) sem contar a mesma corrida duas vezes.

No arquivo de janeiro, 115 corridas válidas têm mais de 1.000 milhas registradas. Elas elevam a distância média de 3,17 para 6,03 milhas. Mantive esses registros na Gold porque a regra de distância só exige um valor positivo.

## Recarga no PostgreSQL

O arquivo de janeiro inclui embarques em 31/12/2024 e 01/02/2025. Como a Gold agrupa por dia de embarque (`pickup_date`), essa carga gera 33 datas.

Fevereiro também trouxe 30 corridas válidas de 31/01. Para preservá-las ao reprocessar janeiro, a [carga mensal](../src/database.py) usa o mês do arquivo (`source_month`). O PostgreSQL confere a data, a duração e as duas marcações de cada corrida em uma tabela temporária. Se houver divergência, a transação mantém o lote anterior.

## Pagamentos e ticket médio

O código `0` aparece nos arquivos da TLC e está ausente da [tabela de referência](../sql/02_payments.sql). Usei `LEFT JOIN` para manter essas corridas na contagem e na distância média quando são válidas. O dbt [confere os indicadores](../dbt/tests/reconcile_valid_trips.sql) usando diretamente os códigos de cartão (1) e dinheiro (2).

Em 1º de janeiro, 69.307 das 83.377 corridas válidas entraram na receita. O ticket médio foi de **US$ 29,56** (US$ 2.048.921,35 ÷ 69.307). Uma corrida com código 1 ou 2 e valor zero também entra no divisor. Se o dia não tiver nenhuma corrida elegível, a receita é zero e o ticket fica nulo.
