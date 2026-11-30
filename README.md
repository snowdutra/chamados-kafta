# Sistema de gerenciamento de chamados

Projeto da atividade **MS-AV-03: Microsserviços com Kafka**. Uma operadora recebe chamados de clientes, classifica por categoria e encaminha cada um ao atendimento técnico ou financeiro. O [enunciado original](https://github.com/esensato/ms-2026-02/blob/main/MS-AV-03-Microservi%C3%A7os-Kafka.md) é a referência para os endpoints e atributos.

## Arquitetura

```text
Cliente ── HTTP ──> ticket-service ──> H2 da triagem + histórico/outbox
                        │
                        ├── Kafka: chamado-tecnico ────> technical-service ──> H2 técnico
                        └── Kafka: chamado-financeiro ──> financial-service ──> H2 financeiro

config-server ── HTTP ──> configuração dos três serviços (porta, Kafka e H2)
```

| Serviço | Porta local | Responsabilidade |
|---|---:|---|
| `ticket-service` | 8081 | Abre e consulta chamados, lista e registra o histórico |
| `technical-service` | 8082 | Consome `chamado-tecnico` e permite consultar e preencher os dados técnicos |
| `financial-service` | 8083 | Consome `chamado-financeiro` e permite consultar e preencher os dados financeiros |
| `config-server` | 8888 | Entrega configurações pelo Spring Cloud Config (perfil nativo) |

## Como rodar

**Docker Desktop / Docker Engine com Compose v2**. No Windows, use o PowerShell com o Docker Desktop aberto. Na raiz:

```bash
docker compose up --build -d
docker compose ps
```

As APIs ficam disponíveis apenas na interface local. Para ver os logs: `docker compose logs -f`. Para parar sem perder os dados: `docker compose down`. **Só para apagar os dados de demonstração e começar do zero:** `docker compose down -v`.

### Testar pelo mesmo caminho usado na apresentação

Com Python 3 no host e a aplicação rodando:

```bash
python scripts/testar_fluxo.py
```

No Windows, também é possível usar `py -3 scripts/testar_fluxo.py`. O teste consulta o Config Server, abre chamados das duas categorias, espera o consumo real pelo Kafka, verifica que cada setor só recebeu o chamado correto e testa consultas, listas, histórico, atualização, validação e 404. Os dados gerados são fictícios.

### Rodar sem Docker

Requer **JDK 21**, **Maven 3.9+**, e um broker Kafka disponível. O padrão para Kafka é `localhost:9092`; para outra porta, defina `KAFKA_BOOTSTRAP_SERVERS` no ambiente dos três serviços.

```bash
mvn clean package
```

Inicie o Config Server abaixo e, depois de ele subir, execute cada um dos outros comandos em um terminal separado:

```bash
java -jar config-server/target/config-server-1.0.0.jar
java -jar ticket-service/target/ticket-service-1.0.0.jar
java -jar technical-service/target/technical-service-1.0.0.jar
java -jar financial-service/target/financial-service-1.0.0.jar
```

O Config Server usa os YAMLs de `config-server/src/main/resources/config-repo`. Para conferir o que ele serve, abra `http://localhost:8888/ticket-service/default`. Os bancos locais são arquivos distintos em `./data` por padrão; defina `DB_DIR` para outro diretório de dados. A configuração do Config Server é obrigatória: se ele não estiver disponível ao iniciar os outros serviços, esses processos falham em vez de usar configurações escondidas.

## Endpoints

| Porta | Método | Caminho |
|---:|---|---|
| 8081 | POST | `/api/chamados` |
| 8081 | GET | `/api/chamados` |
| 8081 | GET | `/api/chamados/{id}` |
| 8081 | GET | `/api/chamados/{id}/historico` |
| 8082 | GET | `/api/chamados/tecnico` |
| 8082 | GET | `/api/chamados/tecnico/{id}` |
| 8082 | PUT | `/api/chamados/tecnico/{id}` |
| 8083 | GET | `/api/chamados/financeiro` |
| 8083 | GET | `/api/chamados/financeiro/{id}` |
| 8083 | PUT | `/api/chamados/financeiro/{id}` |

Exemplo de corpo para abrir um chamado (`POST` na porta 8081; responde `201 Created`):

```json
{
  "nomeCliente": "Cliente fictício",
  "email": "cliente@example.com",
  "telefone": "(11) 99999-0000",
  "categoria": "TECNICO",
  "descricao": "Conexão intermitente"
}
```

Para demonstrar o fluxo, copie o `id` retornado. Mostre-o no histórico da triagem e consulte o mesmo identificador na API técnica. Troque a categoria por `FINANCEIRO` para demonstrar a outra rota. Um exemplo de atualização técnica (`PUT` na porta 8082):

```json
{
  "tipoConexao": "FIBRA",
  "velocidadeContratada": 500,
  "velocidadeInformada": 80,
  "possuiSinal": true,
  "enderecoInstalacao": "Endereço de demonstração",
  "necessitaVisita": false
}
```

Exemplo de atualização financeira (`PUT` na porta 8083):

```json
{
  "numeroFatura": "FAT-001",
  "valorFatura": 129.90,
  "dataVencimento": "2026-12-10",
  "dataPagamento": "2026-12-08",
  "formaPagamento": "PIX"
}
```

## Decisões de implementação

- **Contrato do Kafka:** a mensagem contém somente `id`, `nomeCliente` e `descricao`. O UUID é a chave e permanece igual nos bancos. E-mail e telefone ficam na triagem, conforme o escopo do enunciado. Use apenas dados fictícios neste projeto local.
- **Consistência eventual:** a abertura, o primeiro evento do histórico e a publicação pendente são gravados na mesma transação H2. O publicador lê a tabela de saída (outbox) e só registra `ENCAMINHADO` após confirmação do Kafka. Esse status de histórico confirma a publicação, não o consumo. Uma consulta especializada pode retornar 404 logo após a abertura; o teste repete a consulta até o consumo.
- **Reentrega:** uma publicação confirmada pelo Kafka pode ser repetida se a triagem falhar antes de atualizar sua base. Cada consumidor ignora o UUID duplicado sem sobrescrever os dados já preenchidos.
- **Atualizações:** os atributos especializados começam nulos. O `PUT` substitui os dados especializados (campo omitido volta a nulo) e preserva `id`, `nomeCliente` e `descricao`. O chamado central nasce `ABERTO`; o contrato pedido não inclui uma operação para fechá-lo.
- **Escopo de aula:** broker único, persistência H2 por serviço e execução local; não é uma configuração de produção. O histórico cobre abertura e encaminhamento na triagem, não as atualizações das equipes.
