package br.com.ebac.pedidos.model;

import java.util.Map;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

@Document(collection = "pedidos")
public record Pedido(@Id String id, Map<String, Object> pedidos) {
}
