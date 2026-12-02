package br.com.ebac.pedidos.process;

import br.com.ebac.pedidos.model.Pedido;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import static org.mockito.Mockito.*;

class ProcessadorPedidosTest {
    @Test
    void preservaItensVariaveisEReutilizaOsIdsNaReentrega() throws Exception {
        var repository = mock(PedidoRepository.class);
        var processador = new ProcessadorPedidos(repository, new ObjectMapper());
        String lote = """
                [{"pedido":{"itens":[{"produto":"TV","quantidade":2},{"produto":"Sorvete","sabor":"uva"}]}},
                 {"pedido":{"itens":[{"produto":"Carro","cor":"preto"}]}}]
                """;
        var evento = new ConsumerRecord<>("pedidos", 1, 42L, "lote", lote);
        processador.salvar(evento);
        processador.salvar(evento);
        var primeiro = new Pedido("pedidos-1-42-0", Map.of("pedido", Map.of("itens", List.of(
                Map.of("produto", "TV", "quantidade", 2), Map.of("produto", "Sorvete", "sabor", "uva")))));
        var segundo = new Pedido("pedidos-1-42-1", Map.of("pedido", Map.of("itens", List.of(
                Map.of("produto", "Carro", "cor", "preto")))));
        verify(repository, times(2)).save(primeiro);
        verify(repository, times(2)).save(segundo);
        verifyNoMoreInteractions(repository);
    }
}
