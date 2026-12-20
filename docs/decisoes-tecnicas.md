# Decisões técnicas

## Processamento mensal

O arquivo de janeiro coube em memória, então usei pandas para aplicar as regras por coluna. Implementei as mesmas regras em PySpark para comparar o processamento em partições. Com o Airflow, consigo acompanhar cada etapa da carga dos dois meses. [Teste de equivalência](../tests/test_parity.py)

## Qualidade das corridas

O arquivo não tem um ID por corrida. Para preservar viagens que coincidem em horário e local, só removo duplicatas quando os 20 campos originais são iguais no mesmo arquivo.

Uma corrida válida exige desembarque posterior ao embarque, distância positiva e valor total maior ou igual a zero. As demais ficam na Silver para inspeção. Viagens acima de seis horas recebem um alerta e podem ser válidas. [Regras da Silver](../src/silver.py)

## Recarga no PostgreSQL

O arquivo de janeiro inclui embarques em 31/12/2024 e 01/02/2025. Como a Gold agrupa por dia de embarque (`pickup_date`), essa carga gera 33 datas.

O arquivo de fevereiro também trouxe 30 corridas válidas de 31/01. Para preservá-las ao reprocessar janeiro, o PostgreSQL substitui cada lote pelo mês do arquivo (`source_month`) em uma única transação. [Carga mensal](../src/database.py)

## Pagamentos e ticket médio

O dbt testa a view a cada carga. Um caso importante é o código de pagamento `0`, presente nos arquivos da TLC e ausente da [tabela de referência](../sql/02_payments.sql). Com o `LEFT JOIN`, essas corridas entram na contagem e na distância média quando são válidas.

Em 1º de janeiro, 69.307 das 83.377 corridas válidas foram pagas com cartão ou dinheiro. O ticket médio foi de **US$ 29,56** (US$ 2.048.921,35 ÷ 69.307). [Cálculo na Gold](../dbt/models/vw_daily_taxi_metrics.sql)
