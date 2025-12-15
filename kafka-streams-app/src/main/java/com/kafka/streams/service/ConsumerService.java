package com.kafka.streams.service;

import com.kafka.streams.model.Message;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Service;

import java.util.function.Consumer;

@Service
public class ConsumerService {

    @Bean
    public Consumer<Message> consumeMessage() {
        return message -> {
            System.out.println("========================================");
            System.out.println("CONSUMER: Received Message");
            System.out.println("ID: " + message.getId());
            System.out.println("Content: " + message.getContent());
            System.out.println("Timestamp: " + message.getTimestamp());
            System.out.println("========================================");
        };
    }
}
