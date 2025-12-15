package com.kafka.streams.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class Analytics {
    private String type;
    private long count;
    private double sum;
    private double average;
    private long timestamp;
}
