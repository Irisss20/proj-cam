package com.eduops.beta2;

import com.eduops.beta2.config.Beta2Properties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(Beta2Properties.class)
public class ProjCamApplication {

    static void main(String[] args) {
        SpringApplication.run(ProjCamApplication.class, args);
    }

}
