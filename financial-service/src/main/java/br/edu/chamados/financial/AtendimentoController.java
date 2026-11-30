package br.edu.chamados.financial;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/chamados/financeiro")
class AtendimentoController {
    enum FormaPagamento { PIX, BOLETO, CARTAO }
    record Evento(UUID id, String nomeCliente, String descricao) {}
    record Chamado(UUID id, String nomeCliente, String descricao,
        String numeroFatura,
        BigDecimal valorFatura,
        LocalDate dataVencimento,
        LocalDate dataPagamento,
        FormaPagamento formaPagamento) {}
    record Atualizacao(
        @Size(max = 80) String numeroFatura,
        @PositiveOrZero @Digits(integer = 10, fraction = 2) BigDecimal valorFatura,
        LocalDate dataVencimento,
        LocalDate dataPagamento,
        FormaPagamento formaPagamento) {}

    private static final RowMapper<Chamado> MAPEAR = (r, n) -> new Chamado(
        r.getObject("id", UUID.class), r.getString("nome_cliente"), r.getString("descricao"),
        r.getString("numero_fatura"),
        r.getObject("valor_fatura", BigDecimal.class),
        r.getObject("data_vencimento", LocalDate.class),
        r.getObject("data_pagamento", LocalDate.class),
        enumOuNulo(r.getString("forma_pagamento")));

    private final JdbcTemplate db;
    private final ObjectMapper json;

    AtendimentoController(JdbcTemplate db, ObjectMapper json) {
        this.db = db;
        this.json = json;
    }

    @KafkaListener(topics = "chamado-financeiro")
    public void importar(String mensagem) throws JsonProcessingException {
        Evento evento = json.readValue(mensagem, Evento.class);
        try {
            db.update("INSERT INTO chamados_especializados (id, nome_cliente, descricao) VALUES (?, ?, ?)",
                evento.id(), evento.nomeCliente(), evento.descricao());
        } catch (DuplicateKeyException ignorado) {
            // Reentrega de Kafka: preserva os dados preenchidos pela equipe.
        }
    }

    @PutMapping("/{id}")
    Chamado atualizar(@PathVariable UUID id, @Valid @RequestBody Atualizacao a) {
        int alteradas = db.update("""
            UPDATE chamados_especializados SET numero_fatura = ?, valor_fatura = ?, data_vencimento = ?, data_pagamento = ?, forma_pagamento = ?
            WHERE id = ?
            """, a.numeroFatura(), a.valorFatura(), a.dataVencimento(), a.dataPagamento(), nomeOuNulo(a.formaPagamento()), id);
        if (alteradas == 0) throw naoEncontrado();
        return consultar(id);
    }

    @GetMapping("/{id}")
    Chamado consultar(@PathVariable UUID id) {
        return db.query("SELECT * FROM chamados_especializados WHERE id = ?", MAPEAR, id)
            .stream().findFirst().orElseThrow(AtendimentoController::naoEncontrado);
    }

    @GetMapping
    List<Chamado> listar() {
        return db.query("SELECT * FROM chamados_especializados ORDER BY id", MAPEAR);
    }

    private static ResponseStatusException naoEncontrado() {
        return new ResponseStatusException(HttpStatus.NOT_FOUND, "Chamado não encontrado");
    }

    private static FormaPagamento enumOuNulo(String valor) {
        return valor == null ? null : FormaPagamento.valueOf(valor);
    }

    private static String nomeOuNulo(FormaPagamento valor) {
        return valor == null ? null : valor.name();
    }
}
