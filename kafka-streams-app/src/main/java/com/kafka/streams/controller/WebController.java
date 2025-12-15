package com.kafka.streams.controller;

import com.kafka.streams.model.Analytics;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.concurrent.CopyOnWriteArrayList;

@Controller
public class WebController {

    private final CopyOnWriteArrayList<SseEmitter> emitters = new CopyOnWriteArrayList<>();

    @GetMapping("/")
    public String index() {
        return "index";
    }

    @GetMapping("/analytics/stream")
    public SseEmitter streamAnalytics() {
        SseEmitter emitter = new SseEmitter(Long.MAX_VALUE);
        
        System.out.println("═══════════════════════════════════════════");
        System.out.println("🌐 WEB: New SSE connection established");
        System.out.println("   Total active connections: " + (emitters.size() + 1));
        System.out.println("═══════════════════════════════════════════");
        
        emitters.add(emitter);

        emitter.onCompletion(() -> {
            System.out.println("🌐 WEB: SSE connection closed");
            emitters.remove(emitter);
        });
        
        emitter.onTimeout(() -> {
            System.out.println("🌐 WEB: SSE connection timeout");
            emitters.remove(emitter);
        });
        
        emitter.onError((e) -> {
            System.out.println("🌐 WEB: SSE connection error - " + e.getMessage());
            emitters.remove(emitter);
        });

        // Send initial test message
        try {
            emitter.send(SseEmitter.event()
                .name("test")
                .data("Connection established - waiting for analytics..."));
        } catch (IOException e) {
            System.err.println("Failed to send test message: " + e.getMessage());
        }

        return emitter;
    }

    @GetMapping("/api/emitter-count")
    @ResponseBody
    public String getEmitterCount() {
        return String.valueOf(emitters.size());
    }

    public void sendAnalytics(Analytics analytics) {
        int emitterCount = emitters.size();
        
        System.out.println("═══════════════════════════════════════════");
        System.out.println("📤 WEB: Broadcasting to " + emitterCount + " client(s)");
        
        if (emitterCount == 0) {
            System.out.println("   ⚠️ No active web clients!");
            System.out.println("═══════════════════════════════════════════");
            return;
        }
        
        int successCount = 0;
        int failCount = 0;
        
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event()
                    .data(analytics)
                    .name("analytics"));
                successCount++;
            } catch (Exception e) {
                System.err.println("   ❌ Failed to send: " + e.getMessage());
                emitters.remove(emitter);
                failCount++;
            }
        }
        
        System.out.println("   ✅ Sent to " + successCount + " client(s)");
        if (failCount > 0) {
            System.out.println("   ❌ Failed: " + failCount + " client(s)");
        }
        System.out.println("═══════════════════════════════════════════");
    }
}