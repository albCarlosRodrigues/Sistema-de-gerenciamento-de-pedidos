package br.com.ebac.pedidos.order;

import br.com.ebac.pedidos.model.Pedido;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class PedidoService {
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final PedidoRepository repository;
    private final String topico;

    public PedidoService(KafkaTemplate<String, String> kafka, ObjectMapper mapper,
                         PedidoRepository repository, @Value("${pedidos.topico}") String topico) {
        this.kafka = kafka;
        this.mapper = mapper;
        this.repository = repository;
        this.topico = topico;
    }

    public void processar(List<Map<String, Object>> pedidos) {
        if (pedidos == null || pedidos.isEmpty() || pedidos.stream().anyMatch(p -> p == null || p.isEmpty())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Envie uma lista de pedidos preenchidos.");
        }
        try {
            String json = mapper.writeValueAsString(pedidos);
            kafka.send(topico, UUID.randomUUID().toString(), json).get();
        } catch (JsonProcessingException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Pedido inválido.", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Envio interrompido.", e);
        } catch (ExecutionException | org.springframework.kafka.KafkaException | org.apache.kafka.common.KafkaException e) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Falha ao publicar no Kafka.", e);
        }
    }

    public List<Pedido> listar() {
        try {
            return repository.findAll();
        } catch (DataAccessException e) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "MongoDB indisponível.", e);
        }
    }
}
