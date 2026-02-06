package com.example.kafkaprotobufproject.kafka;

import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

@Component
public class TestRunner implements CommandLineRunner {

    private final KafkaProducerService producerService;

    public TestRunner(KafkaProducerService producerService) {
        this.producerService = producerService;
    }

    @Override
    public void run(String... args) throws Exception {
        System.out.println("⏳ 3 Saniye sonra yük testi başlıyor...");
        Thread.sleep(3000);

        // SENARYO 1: ANLIK İSTEKLER (Sweet Spot Testi)
        // Az veri gönderiyoruz, sistemin 200ms içinde tepki vermesini bekliyoruz (500'ü beklememeli)
        System.out.println("--- SENARYO 1: Düşük Yoğunluk (Anlık Cevap Testi) ---");
        for (int i = 0; i < 5; i++) {
            producerService.sendTransaction(50 + i, "APP");
            Thread.sleep(100); // Kullanıcılar yavaş yavaş geliyor
        }

        Thread.sleep(2000); // Biraz mola

        // SENARYO 2: YÜKSEK TRAFİK (Batch Testi)
        // Bir anda sisteme yükleniyoruz, sistemin 500'er 500'er yutmasını bekliyoruz.
        System.out.println("--- SENARYO 2: Yüksek Trafik (Batch Performans Testi) ---");
        for (int i = 0; i < 1200; i++) {
            producerService.sendTransaction(150 + i, "WEB");
        }

        System.out.println("🚀 Tüm mesajlar gönderildi!");
    }
}