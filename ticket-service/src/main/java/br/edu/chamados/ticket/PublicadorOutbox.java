package br.edu.chamados.ticket;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
class PublicadorOutbox {
    private static final Logger LOG = LoggerFactory.getLogger(PublicadorOutbox.class);

    private final JdbcTemplate db;
    private final KafkaTemplate<String, String> kafka;
    private final TransactionTemplate tx;

    PublicadorOutbox(JdbcTemplate db, KafkaTemplate<String, String> kafka, TransactionTemplate tx) {
        this.db = db;
        this.kafka = kafka;
        this.tx = tx;
    }

    @Bean
    NewTopic chamadoTecnico() {
        return TopicBuilder.name("chamado-tecnico").partitions(1).replicas(1).build();
    }

    @Bean
    NewTopic chamadoFinanceiro() {
        return TopicBuilder.name("chamado-financeiro").partitions(1).replicas(1).build();
    }

    record Pendente(UUID id, String topico, String mensagem) {}

    @Scheduled(fixedDelay = 1000)
    void publicar() {
        var pendentes = db.query("SELECT * FROM outbox ORDER BY criado_em, chamado_id LIMIT 25",
            (r, n) -> new Pendente(r.getObject("chamado_id", UUID.class),
                r.getString("topico"), r.getString("mensagem")));
        for (var p : pendentes) {
            try {
                kafka.send(p.topico(), p.id().toString(), p.mensagem()).get(7, TimeUnit.SECONDS);
                tx.executeWithoutResult(s -> {
                    if (db.update("DELETE FROM outbox WHERE chamado_id = ?", p.id()) == 1) {
                        db.update("""
                            INSERT INTO historico (chamado_id, evento, detalhe, data_evento)
                            VALUES (?, ?, ?, ?)
                            """, p.id(), "ENCAMINHADO", "Publicado no tópico " + p.topico(),
                            OffsetDateTime.now(ZoneOffset.UTC));
                    }
                });
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (ExecutionException | TimeoutException | RuntimeException e) {
                LOG.warn("Publicação pendente para {} no tópico {}: {}", p.id(), p.topico(),
                    e.getClass().getSimpleName());
                return;
            }
        }
    }
}
