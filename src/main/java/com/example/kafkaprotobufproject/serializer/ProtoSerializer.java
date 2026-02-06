package com.example.kafkaprotobufproject.serializer;

import com.google.protobuf.Message;
import org.apache.kafka.common.serialization.Serializer;

public class ProtoSerializer<T extends Message> implements Serializer<T> {

    @Override
    public byte[] serialize(String topic, T data) {
        if (data == null) {
            return null;
        }
        // İşte o sihirli "toByteArray" metodunu burada tek bir kez çağırıyoruz.
        return data.toByteArray();
    }
}