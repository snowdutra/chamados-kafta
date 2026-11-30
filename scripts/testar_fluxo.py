"""Teste ponta a ponta pelo mesmo HTTP usado na demonstração. Python 3, sem dependências."""
import json
import os
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4

def request(base, path, method="GET", data=None):
    req = Request(base + path, method=method, headers={"Content-Type": "application/json"},
                  data=json.dumps(data).encode() if data is not None else None)
    try:
        with urlopen(req, timeout=5) as response:
            return response.status, json.load(response), response.headers
    except HTTPError as error:
        return error.code, None, error.headers

def expect(base, path, code=200, method="GET", data=None):
    status, body, headers = request(base, path, method, data)
    if status != code:
        raise AssertionError(f"{method} {base}{path}: HTTP {status}; esperado {code}")
    return body, headers

def wait_until(predicate, label, seconds=80):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            answer = predicate()
            if answer:
                return answer
        except (URLError, TimeoutError):
            pass
        time.sleep(0.5)
    raise AssertionError(f"Tempo esgotado: {label}")

def main():
    ticket = os.getenv("TICKET_URL", "http://localhost:8081")
    tech = os.getenv("TECHNICAL_URL", "http://localhost:8082")
    financial = os.getenv("FINANCIAL_URL", "http://localhost:8083")
    config = os.getenv("CONFIG_URL", "http://localhost:8888")
    root = "/api/chamados"
    tecnico, financeiro = root + "/tecnico", root + "/financeiro"

    for base in (ticket, tech, financial, config):
        wait_until(lambda: request(base, "/actuator/health")[0] == 200, f"saúde de {base}")
    for app, port, db in (("ticket-service", 8081, "ticket"), ("technical-service", 8082, "technical"),
                          ("financial-service", 8083, "financial")):
        details, _ = expect(config, f"/{app}/default")
        source = details["propertySources"][0]["source"]
        assert source["server.port"] == port
        assert source["spring.kafka.bootstrap-servers"]
        assert f"/{db};" in source["spring.datasource.url"]
    print("OK: Config Server entrega portas, Kafka e três bancos separados.")

    draft = {"nomeCliente": "Cliente fictício", "email": "cliente@example.com",
             "telefone": "(11) 99999-0000", "descricao": "Exemplo de aula"}
    expect(ticket, root, 400, "POST", {**draft, "categoria": "INVALIDA"})
    expect(ticket, root, 400, "POST", {**draft, "categoria": "TECNICO", "email": "inválido"})
    missing = str(uuid4())
    expect(ticket, f"{root}/{missing}", 404)
    expect(ticket, f"{root}/{missing}/historico", 404)
    expect(tech, f"{tecnico}/{missing}", 404, "PUT", {})
    expect(financial, f"{financeiro}/{missing}", 404, "PUT", {})
    print("OK: validação HTTP 400 e respostas HTTP 404.")

    ids = {}
    for category, base, path, other, otherpath, updates in [
        ("TECNICO", tech, tecnico, financial, financeiro,
         {"tipoConexao": "FIBRA", "velocidadeContratada": 500, "velocidadeInformada": 80,
          "possuiSinal": True, "enderecoInstalacao": "Endereço de demonstração", "necessitaVisita": False}),
        ("FINANCEIRO", financial, financeiro, tech, tecnico,
         {"numeroFatura": "FAT-001", "valorFatura": 129.90, "dataVencimento": "2026-12-10",
          "dataPagamento": "2026-12-08", "formaPagamento": "PIX"}),
    ]:
        created, headers = expect(ticket, root, 201, "POST", {**draft, "categoria": category})
        uid = ids[category] = created["id"]
        assert headers["Location"] == f"{root}/{uid}"
        assert created["status"] == "ABERTO" and created["dataAbertura"]
        assert expect(ticket, f"{root}/{uid}")[0] == created
        assert any(x["id"] == uid for x in expect(ticket, root)[0])
        def receive():
            status, body, _ = request(base, f"{path}/{uid}")
            if status == 404:
                return None
            assert status == 200, f"Recepção de {category} retornou {status}"
            return body
        before = wait_until(receive, f"consumo Kafka {category}")
        assert before["id"] == uid and before["nomeCliente"] == draft["nomeCliente"]
        assert before["descricao"] == draft["descricao"]
        assert set(before) == {"id", "nomeCliente", "descricao", *updates}
        assert all(before[k] is None for k in updates)
        expect(other, f"{otherpath}/{uid}", 404)
        invalid_fields = {"velocidadeInformada": -1} if category == "TECNICO" else {"valorFatura": -1}
        expect(base, f"{path}/{uid}", 400, "PUT", invalid_fields)
        after, _ = expect(base, f"{path}/{uid}", 200, "PUT", updates)
        assert all(after[k] == v for k, v in updates.items())
        assert all(after[k] == before[k] for k in ("id", "nomeCliente", "descricao"))
        assert expect(base, f"{path}/{uid}")[0] == after
        assert any(x == after for x in expect(base, path)[0])
        hist = wait_until(
            lambda: (lambda v: v if len(v) == 2 else None)(expect(ticket, f"{root}/{uid}/historico")[0]),
            f"histórico {category}"
        )
        assert [x["evento"] for x in hist] == ["ABERTO", "ENCAMINHADO"]
        assert hist[-1]["detalhe"].endswith("chamado-" + path.split("/")[-1])
        print(f"OK: {category}, publicação Kafka, roteamento exclusivo, H2, GET/lista/PUT e histórico ({uid}).")
    print("Fluxo completo validado.")

if __name__ == "__main__":
    main()
