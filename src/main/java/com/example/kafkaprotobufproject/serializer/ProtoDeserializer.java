package com.example.kafkaprotobufproject.serializer;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import org.apache.kafka.common.serialization.Deserializer;

public class ProtoDeserializer<T extends Message> implements Deserializer<T> {

    private final Parser<T> parser;

    // Hangi class'a çevireceğimizi bu parser belirleyecek
    public ProtoDeserializer(Parser<T> parser) {
        this.parser = parser;
    }

    @Override
    public T deserialize(String topic, byte[] data) {
        try {
            if (data == null) return null;
            // Byte'ı al, ilgili nesneye çevir (parseFrom işlemini buraya gömdük)
            return parser.parseFrom(data);
        } catch (InvalidProtocolBufferException e) {
            throw new RuntimeException("Protobuf parse edilemedi!", e);
        }
    }
}