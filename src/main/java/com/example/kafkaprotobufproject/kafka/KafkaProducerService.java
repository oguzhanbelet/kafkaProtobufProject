package com.example.kafkaprotobufproject.kafka;

import com.example.kafkaprotobufproject.dto.Transaction;
import com.google.protobuf.Message;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;

@Service
public class KafkaProducerService {

    private final KafkaTemplate<String, Message> kafkaTemplate;

    public KafkaProducerService(KafkaTemplate<String, Message> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendTransaction(double amount, String source) {
        Transaction trx = Transaction.newBuilder()
                .setTransactionId(UUID.randomUUID().toString())
                .setAmount(amount)
                .setSourceSystem(source)
                .setTimestamp(System.currentTimeMillis())
                .build();

        kafkaTemplate.send("transaction-topic", trx);
    }
}