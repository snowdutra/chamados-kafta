CREATE TABLE IF NOT EXISTS chamados_especializados (
  id UUID PRIMARY KEY,
  nome_cliente VARCHAR(160) NOT NULL,
  descricao VARCHAR(2000) NOT NULL,
  numero_fatura VARCHAR(80),
  valor_fatura DECIMAL(12, 2),
  data_vencimento DATE,
  data_pagamento DATE,
  forma_pagamento VARCHAR(10)
);
