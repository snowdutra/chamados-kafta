package br.edu.chamados.technical;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;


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
@RequestMapping("/api/chamados/tecnico")
class AtendimentoController {
    enum TipoConexao { FIBRA, RADIO, CABO }
    record Evento(UUID id, String nomeCliente, String descricao) {}
    record Chamado(UUID id, String nomeCliente, String descricao,
        TipoConexao tipoConexao,
        Integer velocidadeContratada,
        Integer velocidadeInformada,
        Boolean possuiSinal,
        String enderecoInstalacao,
        Boolean necessitaVisita) {}
    record Atualizacao(
        TipoConexao tipoConexao,
        @Positive Integer velocidadeContratada,
        @PositiveOrZero Integer velocidadeInformada,
        Boolean possuiSinal,
        @Size(max = 300) String enderecoInstalacao,
        Boolean necessitaVisita) {}

    private static final RowMapper<Chamado> MAPEAR = (r, n) -> new Chamado(
        r.getObject("id", UUID.class), r.getString("nome_cliente"), r.getString("descricao"),
        enumOuNulo(r.getString("tipo_conexao")),
        r.getObject("velocidade_contratada", Integer.class),
        r.getObject("velocidade_informada", Integer.class),
        r.getObject("possui_sinal", Boolean.class),
        r.getString("endereco_instalacao"),
        r.getObject("necessita_visita", Boolean.class));

    private final JdbcTemplate db;
    private final ObjectMapper json;

    AtendimentoController(JdbcTemplate db, ObjectMapper json) {
        this.db = db;
        this.json = json;
    }

    @KafkaListener(topics = "chamado-tecnico")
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
            UPDATE chamados_especializados SET tipo_conexao = ?, velocidade_contratada = ?, velocidade_informada = ?, possui_sinal = ?, endereco_instalacao = ?, necessita_visita = ?
            WHERE id = ?
            """, nomeOuNulo(a.tipoConexao()), a.velocidadeContratada(), a.velocidadeInformada(), a.possuiSinal(), a.enderecoInstalacao(), a.necessitaVisita(), id);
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

    private static TipoConexao enumOuNulo(String valor) {
        return valor == null ? null : TipoConexao.valueOf(valor);
    }

    private static String nomeOuNulo(TipoConexao valor) {
        return valor == null ? null : valor.name();
    }
}
