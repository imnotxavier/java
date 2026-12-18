package com.ejemplo.repositorios;

import org.springframework.stereotype.Repository;

// @Repository: Estereotipo de acceso a datos; registra el bean (singleton) y habilita traducción de excepciones de persistencia en Spring.
// Uso real: clases o interfaces que consultan y guardan información en bases de datos (SQL/JPA).
@Repository
public class CuentaRepository {
    

    public double consultarSaldo() {
        return 1500.0;
    }
}

