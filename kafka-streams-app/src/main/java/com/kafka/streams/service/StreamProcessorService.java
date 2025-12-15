package com.kafka.streams.service;

import com.kafka.streams.model.Analytics;
import com.kafka.streams.model.Event;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.*;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.function.Function;

@Service
public class StreamProcessorService {

    @Bean
    public Function<KStream<String, Event>, KStream<String, Analytics>> processStream() {
        
        // Create explicit Serdes with type information
        JsonSerde<Event> eventSerde = new JsonSerde<>(Event.class);
        JsonSerde<Analytics> analyticsSerde = new JsonSerde<>(Analytics.class);
        
        // CRITICAL: Disable type headers for compatibility
        eventSerde.ignoreTypeHeaders();
        analyticsSerde.ignoreTypeHeaders();
        
        return input -> {
            System.out.println("═══════════════════════════════════════════");
            System.out.println("🎯 STREAM PROCESSOR INITIALIZED");
            System.out.println("═══════════════════════════════════════════");
            
            try {
                return input
                        .peek((key, event) -> {
                            if (event == null) {
                                System.err.println("❌ NULL EVENT RECEIVED!");
                                return;
                            }
                            System.out.println("📥 STREAM: Received Event → Type: " + event.getType() + 
                                ", Value: " + String.format("%.2f", event.getValue()));
                        })
                        .filter((key, event) -> event != null) // Filter out nulls
                        .groupBy(
                                (key, event) -> event.getType(),
                                Grouped.with(Serdes.String(), eventSerde)
                        )
                        .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(10)))
                        .aggregate(
                                () -> {
                                    System.out.println("🔧 Creating new Analytics aggregate");
                                    return new Analytics(null, 0, 0.0, 0.0, 0);
                                },
                                (key, event, analytics) -> {
                                    try {
                                        analytics.setType(event.getType());
                                        analytics.setCount(analytics.getCount() + 1);
                                        analytics.setSum(analytics.getSum() + event.getValue());
                                        analytics.setAverage(analytics.getSum() / analytics.getCount());
                                        analytics.setTimestamp(System.currentTimeMillis());
                                        
                                        System.out.println("📊 AGGREGATING: " + analytics.getType() +
                                                " | Count: " + analytics.getCount() +
                                                " | Sum: " + String.format("%.2f", analytics.getSum()) +
                                                " | Avg: " + String.format("%.2f", analytics.getAverage()));
                                        
                                        return analytics;
                                    } catch (Exception e) {
                                        System.err.println("❌ Aggregation error: " + e.getMessage());
                                        e.printStackTrace();
                                        return analytics;
                                    }
                                },
                                Materialized.with(Serdes.String(), analyticsSerde)
                        )
                        .toStream()
                        .peek((windowedKey, analytics) -> {
                            System.out.println("═══════════════════════════════════════════");
                            System.out.println("✅ ANALYTICS PRODUCED:");
                            System.out.println("   Type: " + analytics.getType());
                            System.out.println("   Count: " + analytics.getCount());
                            System.out.println("   Sum: " + String.format("%.2f", analytics.getSum()));
                            System.out.println("   Avg: " + String.format("%.2f", analytics.getAverage()));
                            System.out.println("═══════════════════════════════════════════");
                        })
                        .map((windowedKey, analytics) -> new KeyValue<>(windowedKey.key(), analytics));
            } catch (Exception e) {
                System.err.println("❌❌❌ FATAL STREAM ERROR: " + e.getMessage());
                e.printStackTrace();
                throw e;
            }
        };
    }
}