# Sistema de gerenciamento de pedidos

Projeto em Java 17 e Spring Boot. A API recebe lotes de pedidos com itens de formatos diferentes. O Kafka distribui cada lote para dois grupos independentes. Um grava os pedidos na coleção `pedidos` do MongoDB e o outro imprime cada pedido no console.

| Serviço | Porta | Responsabilidade |
| --- | --- | --- |
| `order-service` | 8080 | Receber pedidos via POST, publicar no Kafka e consultar o MongoDB via GET |
| `process-service` | 8081 | Consumir no grupo `processa-pedido` e salvar um documento por pedido |
| `print-service` | 8082 | Consumir no grupo `imprime-pedido` e imprimir cada pedido |
 
O módulo `pedido-model` contém o documento Java compartilhado pelos serviços que acessam o MongoDB.

## Como um lote percorre o sistema

1. O cliente envia uma lista JSON para `POST /pedidos`. O Order valida a lista, serializa o conteúdo e publica **uma mensagem Kafka por lote**, mesmo quando o lote contém vários pedidos.
2. O Order aguarda a confirmação do broker e responde com **202 Accepted**, com corpo vazio. Nesse momento, o cliente já pode encerrar a requisição.
3. Os grupos `processa-pedido` e `imprime-pedido` leem a mesma mensagem de forma independente. O Process percorre a lista e grava um documento por pedido. O Print percorre a lista e escreve uma linha por pedido. A impressão pode ocorrer antes ou depois da gravação.
4. Ao receber `GET /pedidos`, o Order consulta a coleção `pedidos` diretamente. A resposta reflete os documentos já gravados no momento da consulta, inclusive os de lotes anteriores.

### Formato de entrada

O corpo do POST deve ser um array JSON com pelo menos um objeto. A API rejeita listas vazias, elementos nulos e objetos vazios. Cada objeto é lido como um `Map<String, Object>`, o que permite combinar listas, objetos aninhados, números e textos. No exemplo da aula, `pedido.id` identifica o pedido do cliente e `pedido.itens` contém os produtos. Os atributos de cada produto podem variar. Valores como `total` são armazenados conforme enviados pelo cliente.

## Executar no IntelliJ IDEA

Você precisa de um JDK 17 ou 21, Kafka e MongoDB em execução e acesso às dependências Maven na primeira importação. O Insomnia ou o Postman serve para enviar as requisições. O MongoDB Compass é opcional e permite conferir a gravação diretamente no banco.

1. Inicie o MongoDB na porta `27017` e o Kafka na porta `9092`. Se o cluster KRaft local já estiver configurado, use os brokers existentes.
2. Abra o `pom.xml` da raiz como projeto Maven, selecione o JDK 17 ou 21 e aguarde a importação dos quatro módulos.
3. Execute `OrderServiceApplication`, `ProcessServiceApplication` e `PrintServiceApplication` em configurações separadas. O primeiro serviço declara o tópico `gerenciamento-pedidos` com duas partições e uma réplica.
4. No navegador, abra `/actuator/health` em cada porta, por exemplo `http://localhost:8080/actuator/health`. Para verificar o processamento completo, faça o envio e a consulta abaixo.

Se usar outras instâncias, ajuste as variáveis de ambiente nas configurações de execução do IntelliJ. Use `KAFKA_BOOTSTRAP_SERVERS` e `KAFKA_TOPIC` nos três serviços. Configure a mesma `MONGODB_URI` no Order e no Process. O padrão é `mongodb://localhost:27017/gerenciamento_pedidos`.

Para aplicar essas configurações, abra **Run → Edit Configurations**, selecione a aplicação e preencha **Environment variables**. Reinicie a aplicação que recebeu a alteração.

| Variável | Valor padrão | Onde configurar |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Nos três serviços. Para vários brokers, separe os endereços por vírgula. |
| `KAFKA_TOPIC` | `gerenciamento-pedidos` | Nos três serviços, com o mesmo valor. |
| `MONGODB_URI` | `mongodb://localhost:27017/gerenciamento_pedidos` | No Order e no Process. A parte final da URI define o banco. |

## Enviar um lote no Insomnia ou Postman

Crie uma requisição **POST** para `http://localhost:8080/pedidos`, selecione o corpo **JSON** e envie:

```json
[
  {
    "pedido": {
      "id": "12345",
      "itens": [
        { "produto": "TV", "quantidade": 5, "valorUnitario": 400, "total": 2000 },
        { "produto": "Carro", "quantidade": 1, "cor": "preto", "valor": 50000 },
        { "produto": "Sorvete", "sabor": "chocolate" }
      ]
    }
  },
  {
    "pedido": {
      "id": "12346",
      "itens": [{ "produto": "Livro", "titulo": "Dom Casmurro" }]
    }
  }
]
```

A resposta **202 Accepted** confirma que o Kafka recebeu o lote. O processamento continua de forma assíncrona. Na janela **Run** do Print, procure duas linhas com `Pedido recebido`, uma para cada pedido.

Crie uma requisição **GET** para `http://localhost:8080/pedidos` e clique em **Send**. Após o Process consumir o lote, a resposta **200 OK** inclui os dois documentos. Cada documento contém um `id` de armazenamento e o campo `pedidos` com o objeto original, incluindo `pedido.id` e todos os itens. A consulta inicial pode retornar `[]` enquanto o consumidor ainda está processando.

O identificador de armazenamento deriva do tópico, da partição, do offset e da posição no lote. Se o consumidor receber novamente o mesmo evento, atualiza os mesmos documentos. Um novo POST gera outro evento.

### Como conferir o resultado

Para o livro do exemplo, um dos elementos da resposta do GET terá a estrutura abaixo. O `id` externo é ilustrativo. O valor real depende da posição do evento no Kafka.

```json
{
  "id": "gerenciamento-pedidos-0-42-1",
  "pedidos": {
    "pedido": {
      "id": "12346",
      "itens": [{ "produto": "Livro", "titulo": "Dom Casmurro" }]
    }
  }
}
```

No console de `PrintServiceApplication`, procure uma linha que contenha `Pedido recebido:` e o número `12346`. Para conferir o mesmo pedido no **MongoDB Compass**, conecte-se à URI usada pelo Process, abra **gerenciamento_pedidos → pedidos → Documents** e aplique o filtro `{ "pedidos.pedido.id": "12346" }`. No documento do MongoDB, o identificador de armazenamento aparece como `_id`.

### Respostas da API

| Requisição | Resultado esperado | Significado |
| --- | --- | --- |
| POST com o lote do exemplo | `202 Accepted` | O broker confirmou a publicação. |
| POST com `[]`, `[null]` ou `[{}]` | `400 Bad Request` | O lote falhou na validação antes de ser publicado. |
| POST com falha na publicação | `503 Service Unavailable` | A API não conseguiu confirmar o envio ao Kafka. |
| GET com a coleção vazia | `200 OK` e `[]` | Ainda não há documentos nessa coleção. |
| GET com pedidos persistidos | `200 OK` e uma lista | Cada elemento representa um documento salvo. |
| GET com falha de acesso ao MongoDB | `503 Service Unavailable` | O Order não conseguiu consultar o banco. |

## Testes

Na janela **Maven** do IntelliJ, abra o projeto raiz e execute **Lifecycle → test**. Os testes unitários cobrem a publicação do lote, a rejeição de listas vazias, a falha do broker, a consulta, a preservação dos campos na reentrega e a impressão individual. Para testar a integração com Kafka e MongoDB reais, use o fluxo de POST, console e GET acima.

| Classe de teste | O que verifica |
| --- | --- |
| `PedidoServiceTest` | Publicação de dois pedidos em uma única mensagem, rejeição da lista vazia, retorno de erro quando o Kafka falha e consulta ao repositório. |
| `ProcessadorPedidosTest` | Preservação de itens com atributos diferentes e reutilização dos identificadores ao processar duas vezes o mesmo registro Kafka. |
| `ImpressoraPedidosTest` | Presença dos dois pedidos do lote na saída do console. |

## Diagnóstico durante a execução

| Sintoma | O que verificar |
| --- | --- |
| O Insomnia informa conexão recusada | Confira se a janela **Run** do Order mostra a aplicação iniciada e se a URL usa a porta `8080`. As portas `8081` e `8082` pertencem aos consumidores. |
| O POST retorna 202, mas o pedido ainda não aparece no GET | Confira o console do Process, a conexão com o MongoDB e se Order e Process apontam para o mesmo banco e tópico. Repita apenas o GET para acompanhar a gravação. |
| O pedido aparece no GET, mas não no console | Abra a janela **Run** do Print e confira o tópico e o grupo `imprime-pedido`. O Print mantém sua própria posição de leitura. |
| Surgem registros com o mesmo número de pedido | Compare os identificadores externos. Dois envios do mesmo JSON geram dois eventos e podem ter o mesmo `pedido.id`. |
| O IntelliJ não reconhece as dependências Spring | Confira o JDK do projeto e use **Reload All Maven Projects** na janela Maven. A primeira importação precisa acessar o repositório de dependências. |
