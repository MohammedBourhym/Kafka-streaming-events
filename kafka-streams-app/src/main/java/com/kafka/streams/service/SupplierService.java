package com.kafka.streams.service;

import com.kafka.streams.model.Event;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Service;

import java.util.Random;
import java.util.UUID;
import java.util.function.Supplier;

@Service
public class SupplierService {

    private final Random random = new Random();
    private final String[] types = {"CLICK", "VIEW", "PURCHASE", "DOWNLOAD"};
    private int eventCount = 0;

    @Bean
    public Supplier<Event> supplyMessage() {
        return () -> {
            eventCount++;
            String type = types[random.nextInt(types.length)];
            double value = random.nextDouble() * 100;
            
            Event event = new Event(
                UUID.randomUUID().toString(),
                type,
                value,
                System.currentTimeMillis()
            );
            
            System.out.println("═══════════════════════════════════════════");
            System.out.println("🏭 SUPPLIER: Generated Event #" + eventCount);
            System.out.println("   Type: " + type);
            System.out.println("   Value: " + String.format("%.2f", value));
            System.out.println("   → Sending to 'events' topic");
            System.out.println("═══════════════════════════════════════════");
            
            return event;
        };
    }
}