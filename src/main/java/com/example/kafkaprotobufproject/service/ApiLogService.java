package com.example.kafkaprotobufproject.service;

import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class ApiLogService {

    // Senaryo: Veritabanındaki API_LOG tablosuna yazan metot
    public void saveBatchLogs(List<String> logRecords) {
        // Gerçek hayatta burada: logRepository.saveAll(logEntities);
        System.out.println("📝 DB LOG: " + logRecords.size() + " adet işlem logu veritabanına topluca yazıldı.");
    }
}