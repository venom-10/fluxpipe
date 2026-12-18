package io.fluxpipe;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@EnableScheduling
@SpringBootApplication
public class FluxPipe {
    public static void main(String[] args) {
        SpringApplication.run(FluxPipe.class, args);
    }
}
