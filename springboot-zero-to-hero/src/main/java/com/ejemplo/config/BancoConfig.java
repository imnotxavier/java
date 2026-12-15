package com.ejemplo.config;

import java.util.Currency;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

@Configuration
public class BancoConfig {
    @Bean
    @Primary
    public Currency monedaEnPesos() {
        return Currency.getInstance("MXN");
    }

    @Bean
    public Currency monedaEnDolares() {
        return Currency.getInstance("USD");
    }

}
