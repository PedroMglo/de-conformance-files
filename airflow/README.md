# conformance-files

Consumidor exclusivamente sintético. Deployment gerido pelo Airflow-Management.
Mesmo SHA em air-dev e main; Connections e estado definidos pelo ambiente aprovado.
DAG pausado e opt-in por defeito. Nenhum dado ou consumidor real.

Para comprovar continuidade durante um rollout, `hold_seconds` (0–120, default 0) mantém a task sintética de preparação ativa durante uma janela limitada. Só se aplica após opt-in explícito; não altera datasets nem introduz um scheduler.
