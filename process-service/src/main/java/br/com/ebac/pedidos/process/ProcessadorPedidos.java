package br.com.ebac.pedidos.process;

import br.com.ebac.pedidos.model.Pedido;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class ProcessadorPedidos {
    private final PedidoRepository repository;
    private final ObjectMapper mapper;

    public ProcessadorPedidos(PedidoRepository repository, ObjectMapper mapper) {
        this.repository = repository;
        this.mapper = mapper;
    }

    @KafkaListener(topics = "${pedidos.topico}")
    public void salvar(ConsumerRecord<String, String> evento) throws JsonProcessingException {
        List<Map<String, Object>> pedidos = mapper.readValue(evento.value(), new TypeReference<>() {});
        String lote = evento.topic() + "-" + evento.partition() + "-" + evento.offset();
        for (int indice = 0; indice < pedidos.size(); indice++) {
            repository.save(new Pedido(lote + "-" + indice, pedidos.get(indice)));
        }
    }
}
