package br.edu.chamados.ticket;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.net.URI;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/chamados")
class ChamadoController {
    enum Categoria {
        TECNICO("chamado-tecnico"), FINANCEIRO("chamado-financeiro");

        final String topico;

        Categoria(String topico) {
            this.topico = topico;
        }
    }
    enum Status { ABERTO, FECHADO }

    record Abertura(
        @NotBlank @Size(max = 160) String nomeCliente,
        @NotBlank @Email @Size(max = 254) String email,
        @NotBlank @Size(max = 32) String telefone,
        @NotNull Categoria categoria,
        @NotBlank @Size(max = 2000) String descricao
    ) {}
    record Chamado(UUID id, String nomeCliente, String email, String telefone, Categoria categoria,
                   String descricao, Status status, OffsetDateTime dataAbertura) {}
    record Evento(UUID id, String nomeCliente, String descricao) {}
    record Historico(String evento, String detalhe, OffsetDateTime dataEvento) {}

    private static final RowMapper<Chamado> MAPEAR = (r, n) -> new Chamado(
        r.getObject("id", UUID.class), r.getString("nome_cliente"), r.getString("email"),
        r.getString("telefone"), Categoria.valueOf(r.getString("categoria")),
        r.getString("descricao"), Status.valueOf(r.getString("status")),
        r.getObject("data_abertura", OffsetDateTime.class)
    );

    private final JdbcTemplate db;
    private final ObjectMapper json;

    ChamadoController(JdbcTemplate db, ObjectMapper json) {
        this.db = db;
        this.json = json;
    }

    @PostMapping
    @Transactional
    public ResponseEntity<Chamado> abrir(@Valid @RequestBody Abertura a) {
        UUID id = UUID.randomUUID();
        var agora = OffsetDateTime.now(ZoneOffset.UTC).truncatedTo(ChronoUnit.MICROS);
        var chamado = new Chamado(id, a.nomeCliente(), a.email(), a.telefone(),
            a.categoria(), a.descricao(), Status.ABERTO, agora);
        String mensagem;
        try {
            mensagem = json.writeValueAsString(new Evento(id, a.nomeCliente(), a.descricao()));
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Não foi possível serializar o evento", ex);
        }
        db.update("""
            INSERT INTO chamados
                (id, nome_cliente, email, telefone, categoria, descricao, status, data_abertura)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, id, a.nomeCliente(), a.email(), a.telefone(), a.categoria().name(),
            a.descricao(), Status.ABERTO.name(), agora);
        db.update("INSERT INTO historico (chamado_id, evento, detalhe, data_evento) VALUES (?, ?, ?, ?)",
            id, "ABERTO", "Chamado registrado pela triagem", agora);
        db.update("INSERT INTO outbox (chamado_id, topico, mensagem, criado_em) VALUES (?, ?, ?, ?)",
            id, a.categoria().topico, mensagem, agora);
        return ResponseEntity.created(URI.create("/api/chamados/" + id)).body(chamado);
    }

    @GetMapping("/{id}")
    Chamado consultar(@PathVariable UUID id) {
        return db.query("SELECT * FROM chamados WHERE id = ?", MAPEAR, id).stream().findFirst()
            .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Chamado não encontrado"));
    }

    @GetMapping
    List<Chamado> listar() {
        return db.query("SELECT * FROM chamados ORDER BY data_abertura, id", MAPEAR);
    }

    @GetMapping("/{id}/historico")
    List<Historico> historico(@PathVariable UUID id) {
        consultar(id);
        return db.query("SELECT * FROM historico WHERE chamado_id = ? ORDER BY sequencia",
            (r, n) -> new Historico(r.getString("evento"), r.getString("detalhe"),
                r.getObject("data_evento", OffsetDateTime.class)), id);
    }
}
