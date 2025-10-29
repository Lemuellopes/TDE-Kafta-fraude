-- sql/create_tables.sql
CREATE TABLE IF NOT EXISTS transacoes (
  id SERIAL PRIMARY KEY,
  id_transacao VARCHAR(100) UNIQUE,
  id_cliente VARCHAR(100),
  valor NUMERIC(12,2),
  country VARCHAR(100),
  city VARCHAR(100),
  hora TIMESTAMPTZ,
  fraude BOOLEAN DEFAULT false,
  motivos TEXT,
  raw JSONB,
  criado_em TIMESTAMPTZ DEFAULT now()
);
