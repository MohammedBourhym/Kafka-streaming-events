package com.kafka.streams.service;

import com.kafka.streams.controller.WebController;
import com.kafka.streams.model.Analytics;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Service;

import java.util.function.Consumer;

@Service
public class AnalyticsConsumerService {

    private final WebController webController;

    public AnalyticsConsumerService(WebController webController) {
        this.webController = webController;
    }

    @Bean
    public Consumer<Analytics> consumeAnalytics() {
        return analytics -> {
            System.out.println("═══════════════════════════════════════════");
            System.out.println("📡 WEB CONSUMER: Broadcasting Analytics");
            System.out.println("   Type: " + analytics.getType());
            System.out.println("   Count: " + analytics.getCount());
            System.out.println("   Avg: " + String.format("%.2f", analytics.getAverage()));
            System.out.println("═══════════════════════════════════════════");
            
            webController.sendAnalytics(analytics);
        };
    }
}