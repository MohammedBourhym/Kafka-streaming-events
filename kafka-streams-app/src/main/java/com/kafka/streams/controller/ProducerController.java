package com.kafka.streams.controller;

import com.kafka.streams.model.Message;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@RequestMapping("/api")
public class ProducerController {

    private final StreamBridge streamBridge;

    public ProducerController(StreamBridge streamBridge) {
        this.streamBridge = streamBridge;
    }

    @PostMapping("/send")
    public String sendMessage(@RequestBody String content) {
        Message message = new Message(
            UUID.randomUUID().toString(),
            content,
            System.currentTimeMillis()
        );
        
        streamBridge.send("produceMessage-out-0", message);
        return "Message sent: " + message.getId();
    }

    @GetMapping("/send")
    public String sendMessageGet(@RequestParam String content) {
        Message message = new Message(
            UUID.randomUUID().toString(),
            content,
            System.currentTimeMillis()
        );
        
        streamBridge.send("produceMessage-out-0", message);
        return "Message sent: " + message.getId();
    }
}
