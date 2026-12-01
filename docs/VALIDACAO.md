# Validação da entrega

## Teste inicial com JARs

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

O fluxo foi executado com `python3 scripts/testar_fluxo.py`. Nesse primeiro ambiente, o teste rodou com os JARs e o Kafka diretamente, sem contêineres. O procedimento de subida com Compose está no README.

## Teste de ponta a ponta no Windows com Docker Compose

O build das quatro imagens foi concluído no Docker Desktop, em modo Linux. Após o ajuste do diretório de dados do Kafka no [commit `f461577`](https://github.com/snowdutra/chamados-kafta/commit/f46157771b81c9323b3c55c93ca52e01c1ccf13d), a execução de `docker compose up -d` iniciou os cinco contêineres. Kafka e Config Server passaram nas verificações de saúde.

Na raiz do projeto, `py -3 scripts/testar_fluxo.py` produziu o seguinte resultado (identificadores de teste omitidos):

```text
OK: Config Server entrega portas, Kafka e três bancos separados.
OK: validação HTTP 400 e respostas HTTP 404.
OK: TECNICO, publicação Kafka, roteamento exclusivo, H2, GET/lista/PUT e histórico.
OK: FINANCEIRO, publicação Kafka, roteamento exclusivo, H2, GET/lista/PUT e histórico.
Fluxo completo validado.
```
