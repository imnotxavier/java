package com.ejemplo.config;

import java.util.Currency;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

// @Configuration: Marca la clase como fábrica de configuración de beans para el ApplicationContext.
// Uso real: centralizar la creación y parametrización de clientes externos (HTTP, seguridad, divisas, SDKs de terceros).
@Configuration
public class BancoConfig {
    // @Bean: Registra el objeto retornado en el ApplicationContext usando el nombre del método ("monedaEnPesos").
    // Uso real: meter al contenedor clases del JDK o librerías externas (.jar) cuyo código fuente no podemos editar con @Component.
    @Bean
    // @Primary: Marca este bean como opción por defecto cuando hay varios del mismo tipo y el consumidor no indica @Qualifier.
    // Uso real: definir la implementación estándar del sistema (ej. moneda local MXN o base de datos principal).
    @Primary
    public Currency monedaEnPesos() {
        return Currency.getInstance("MXN");
    }

    // @Bean: Registra una segunda instancia de Currency bajo el nombre "monedaEnDolares" (se pide con @Qualifier("monedaEnDolares")).
    @Bean
    public Currency monedaEnDolares() {
        return Currency.getInstance("USD");
    }

}
