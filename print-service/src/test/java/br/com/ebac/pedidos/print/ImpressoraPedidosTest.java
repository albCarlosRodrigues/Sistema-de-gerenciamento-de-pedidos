package br.com.ebac.pedidos.print;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(OutputCaptureExtension.class)
class ImpressoraPedidosTest {
    @Test
    void imprimeCadaPedidoDoLote(CapturedOutput saida) throws Exception {
        new ImpressoraPedidos(new ObjectMapper()).imprimir("""
                [{"pedido":{"id":"abc"}},{"pedido":{"id":"xyz"}}]
                """);
        assertThat(saida.getOut()).contains(
                "Pedido recebido: {\"pedido\":{\"id\":\"abc\"}}",
                "Pedido recebido: {\"pedido\":{\"id\":\"xyz\"}}");
    }
}
