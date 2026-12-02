package br.com.ebac.pedidos.order;

import br.com.ebac.pedidos.model.Pedido;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.server.ResponseStatusException;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class PedidoServiceTest {
    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
    private final PedidoRepository repository = mock(PedidoRepository.class);
    private final PedidoService service = new PedidoService(kafka, new ObjectMapper(), repository, "pedidos");

    @Test
    void publicaListaInteiraEmUmEvento() {
        String json = "[{\"pedido\":{\"id\":\"A\"}},{\"pedido\":{\"id\":\"B\"}}]";
        when(kafka.send(eq("pedidos"), anyString(), eq(json))).thenReturn(CompletableFuture.completedFuture(null));
        service.processar(List.of(Map.of("pedido", Map.of("id", "A")), Map.of("pedido", Map.of("id", "B"))));
        verify(kafka).send(eq("pedidos"), anyString(), eq(json));
    }

    @Test
    void rejeitaListaVaziaAntesDePublicar() {
        assertThatThrownBy(() -> service.processar(List.of()))
                .isInstanceOfSatisfying(ResponseStatusException.class,
                        e -> assertThat(e.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST));
        verifyNoInteractions(kafka);
    }

    @Test
    void informaFalhaQuandoBrokerRecusaEnvio() {
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("Broker indisponível")));
        assertThatThrownBy(() -> service.processar(List.of(Map.of("pedido", "A"))))
                .isInstanceOfSatisfying(ResponseStatusException.class,
                        e -> assertThat(e.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));
    }

    @Test
    void consultaPedidosPersistidos() {
        var salvo = new Pedido("1", Map.of("pedido", Map.of("id", "12345")));
        when(repository.findAll()).thenReturn(List.of(salvo));
        assertThat(service.listar()).containsExactly(salvo);
    }
}
