package com.ejemplo.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.ejemplo.externo.AuditoriaExterna;

@Configuration
public class EjemploBeanConfig {

    // 1. CON @Bean: Spring lo ejecuta automaticamente al arrancar
    //    y guarda el objeto retornado dentro del ApplicationContext.
    @Bean
    public AuditoriaExterna auditoriaConBean() {
        System.out.println("--> [CON @Bean] Spring ejecuto este metodo al arrancar y guardo el objeto en ApplicationContext");
        return new AuditoriaExterna("SUCURSAL-01");
    }

    // 2. SIN @Bean: aunque hace exactamente lo mismo y vive en @Configuration,
    //    para Spring es un metodo comun y corriente: NO lo ejecuta al arrancar
    //    ni registra ningun bean en el ApplicationContext.
    public AuditoriaExterna auditoriaSinBean() {
        System.out.println("--> [SIN @Bean] Este texto NUNCA aparece solo al arrancar");
        return new AuditoriaExterna("SUCURSAL-02");
    }
}
