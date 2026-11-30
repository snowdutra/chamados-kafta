# Validação da entrega

**Ambiente usado:** OpenJDK 21, Maven 3.9.12, Spring Boot 3.5.16, os quatro JARs e um Kafka 4.1.2 real em modo KRaft. Os serviços usaram três arquivos H2 distintos.

| Verificação | Resultado |
|---|---|
| Build dos quatro módulos Maven | Passou |
| Config Server fornece porta, Kafka e H2 a cada aplicação | Passou |
| Abertura técnica e financeira, retorno HTTP 201 e cabeçalho Location | Passou |
| Consulta e listagem na triagem; histórico de abertura e encaminhamento | Passou |
| Consumo real pelos dois tópicos, sem entrega cruzada e com o mesmo UUID | Passou |
| Campos especializados inicialmente nulos; atualização, consulta e listagem nos dois setores | Passou |
| Categoria, e-mail e valores inválidos; identificadores inexistentes | Passou |
| Validação estática de `compose.yaml` com `docker compose config --quiet` | Passou |

O fluxo foi executado com `python3 scripts/testar_fluxo.py`. O Docker Engine não estava disponível no ambiente de validação: o teste rodou com os JARs e o Kafka diretamente, não com os contêineres. O procedimento de subida com Compose está no README.
