package br.com.ebac.pedidos.order;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaConfig {
    @Bean
    NewTopic topicoPedidos(@Value("${pedidos.topico}") String nome) {
        return TopicBuilder.name(nome).partitions(2).replicas(1).build();
    }
}
