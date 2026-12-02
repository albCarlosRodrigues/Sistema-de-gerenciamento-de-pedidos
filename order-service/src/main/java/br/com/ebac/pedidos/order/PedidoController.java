package br.com.ebac.pedidos.order;

import br.com.ebac.pedidos.model.Pedido;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/pedidos")
public class PedidoController {
    private final PedidoService service;

    public PedidoController(PedidoService service) {
        this.service = service;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public void processar(@RequestBody List<Map<String, Object>> pedidos) {
        service.processar(pedidos);
    }

    @GetMapping
    public List<Pedido> listar() {
        return service.listar();
    }
}
