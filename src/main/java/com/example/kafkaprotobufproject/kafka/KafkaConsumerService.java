package com.example.kafkaprotobufproject.kafka;

import com.example.kafkaprotobufproject.dto.Transaction;
import com.example.kafkaprotobufproject.service.ApiLogService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

@Service
public class KafkaConsumerService {

    private final ApiLogService apiLogService;

    public KafkaConsumerService(ApiLogService apiLogService) {
        this.apiLogService = apiLogService;
    }

    @KafkaListener(
            topics = "${app.topics.transaction}",
            containerFactory = "transactionContainerFactory",
            groupId = "${spring.kafka.consumer.properties.transaction-group-id}"
    )
    public void consumeBatch(List<Transaction> transactions) {
        long startTime = System.currentTimeMillis();
        System.out.println("🔥 BATCH GELDİ! Kayıt Sayısı: " + transactions.size());

        // Veritabanına toplu yazılacak log listesi
        List<String> logBatch = new ArrayList<>();

        // 1. LİSTEYİ DÖN VE İŞLE (Drools Engine Simülasyonu)
        for (Transaction trx : transactions) {

            // --- A. İŞ MANTIĞI (Process) ---
            String resultStatus = "REJECTED";
            if (trx.getAmount() > 100) {
                resultStatus = "PROMO_APPLIED"; // 100 TL üstü kazandı
            }

            // --- B. LOG HAZIRLIĞI (Request & Response) ---
            // Gerçekte burası API_LOG entity'si olur
            String logEntry = String.format(
                    "LogID: %s | Source: %s | Amount: %.2f | Status: %s",
                    trx.getTransactionId(), trx.getSourceSystem(), trx.getAmount(), resultStatus
            );
            logBatch.add(logEntry);
        }

        // 2. TOPLU LOGLAMA (Database Batch Insert)
        // Her işlem için DB'ye gitmek yerine, 500 taneyi tek seferde gömüyoruz.
        apiLogService.saveBatchLogs(logBatch);

        long endTime = System.currentTimeMillis();
        System.out.println("✅ Batch Tamamlandı. Süre: " + (endTime - startTime) + "ms\n");
    }
}