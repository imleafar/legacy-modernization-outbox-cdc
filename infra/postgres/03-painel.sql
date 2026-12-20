-- O painel só observa: lê dados e estatísticas, sem poder gravar em lugar nenhum.
CREATE ROLE painel LOGIN PASSWORD 'painel' IN ROLE pg_read_all_data, pg_monitor;
GRANT CONNECT ON DATABASE pessoa_db, cadastro_db, legado_db TO painel;
