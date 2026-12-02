package br.com.ebac.pedidos.print;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class ImpressoraPedidos {
    private static final Logger LOG = LoggerFactory.getLogger(ImpressoraPedidos.class);
    private final ObjectMapper mapper;

    public ImpressoraPedidos(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @KafkaListener(topics = "${pedidos.topico}")
    public void imprimir(String lote) throws JsonProcessingException {
        for (JsonNode pedido : mapper.readTree(lote)) {
            LOG.info("Pedido recebido: {}", pedido);
        }
    }
}
