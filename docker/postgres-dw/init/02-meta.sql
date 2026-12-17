-- Registro das falhas e novas tentativas das tasks do Airflow, gravado pelos
-- callbacks de dags/alertas.py. Fica no DW, e não só no log do Airflow, para
-- ser consultado por SQL junto com os dados que cada execução produz.

CREATE SCHEMA IF NOT EXISTS meta;

CREATE TABLE IF NOT EXISTS meta.execucoes (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    dag_id text NOT NULL,
    task_id text NOT NULL,
    run_id text NOT NULL,
    map_index integer NOT NULL DEFAULT -1,
    tentativa integer NOT NULL,
    estado text NOT NULL CHECK (estado IN ('falhou', 'nova_tentativa')),
    erro text,
    registrado_em timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS execucoes_dag_registrado_em
    ON meta.execucoes (dag_id, registrado_em DESC);
