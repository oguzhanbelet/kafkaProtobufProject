package com.example.kafkaprotobufproject.config;

import com.example.kafkaprotobufproject.dto.Transaction;
import com.example.kafkaprotobufproject.serializer.ProtoDeserializer;
import com.example.kafkaprotobufproject.serializer.ProtoSerializer;
import com.google.protobuf.Message;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;

import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableKafka
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.properties.transaction-group-id}")
    private String transactionGroupId;

    @Value("${spring.kafka.consumer.properties.batch-size}")
    private int batchSize;

    @Value("${spring.kafka.consumer.properties.fetch-wait-ms}")
    private int fetchWaitMs;

    @Value("${spring.kafka.consumer.properties.concurrency}")
    private int concurrency;

    // --- PRODUCER ---
    @Bean
    public ProducerFactory<String, Message> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers); // Değişkeni kullandık
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ProtoSerializer.class);
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, Message> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    // --- TRANSACTION CONSUMER ---
    @Bean
    public ConsumerFactory<String, Transaction> transactionConsumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, transactionGroupId);

        // Sweet Spot ayarları artık Yaml'dan geliyor
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, batchSize);
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, fetchWaitMs);

        return new DefaultKafkaConsumerFactory<>(
                props,
                new StringDeserializer(),
                new ProtoDeserializer<>(Transaction.parser())
        );
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Transaction> transactionContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, Transaction> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(transactionConsumerFactory());
        factory.setBatchListener(true);
        factory.setConcurrency(concurrency); // Yaml'dan geldi
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.BATCH);
        return factory;
    }
}