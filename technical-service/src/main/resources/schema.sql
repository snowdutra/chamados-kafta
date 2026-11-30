CREATE TABLE IF NOT EXISTS chamados_especializados (
  id UUID PRIMARY KEY,
  nome_cliente VARCHAR(160) NOT NULL,
  descricao VARCHAR(2000) NOT NULL,
  tipo_conexao VARCHAR(10),
  velocidade_contratada INTEGER,
  velocidade_informada INTEGER,
  possui_sinal BOOLEAN,
  endereco_instalacao VARCHAR(300),
  necessita_visita BOOLEAN
);
