
package com.ejemplo.servicios;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import com.ejemplo.Notificador;
import com.ejemplo.repositorios.CuentaRepository;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import java.util.Currency;

// @Service: Estereotipo de lógica de negocio; registra el bean en el ApplicationContext (singleton por defecto).
// Uso real: casos de uso y reglas del negocio (transferencias, cálculo de comisiones, validaciones de dominio) sin estado de cliente.
@Service
public class CuentaService {

    CuentaRepository repositorio;
    Notificador notificador;
    Currency tipoMoneda;

    CuentaService() {
    }

    /*
     * Si tu clase tiene varios constructores (como ahora en CuentaService.java):
     * no se pone en todos; se pone únicamente en el constructor que quieres que
     * Spring
     * utilice para construir el bean. (Por eso, cuando lo tenías comentado, Spring
     * no sabía cuál preferías,
     * recurrió por defecto al constructor vacío CuentaService() y dejó repositorio
     * en null).
     */

    // @Autowired: Indica a Spring qué constructor usar para inyectar dependencias (obligatorio cuando hay 2 o más constructores).
    // Uso real: recibir colaboradores obligatorios (repositorios, clientes externos) asegurando que el servicio nazca listo para usarse.
    @Autowired
    CuentaService(CuentaRepository repositorio, Notificador notificador,
            // @Qualifier: Elige por nombre exacto qué bean inyectar cuando hay varios del mismo tipo (tiene precedencia sobre @Primary).
            // Uso real: seleccionar una implementación específica (ej. pasarela Stripe vs PayPal, o divisa USD vs MXN).
            @Qualifier("monedaEnDolares") Currency tipoMoneda) {
        this.repositorio = repositorio;
        this.notificador = notificador;
        this.tipoMoneda = tipoMoneda;
        System.out.println("1. Constructor de CuentaService ejecutado al final del constructor @Autowired");
    }

    // @PostConstruct: Se ejecuta una sola vez tras terminar toda la inyección de dependencias (garantiza que ninguna es null).
    // Uso real: verificar configuración obligatoria al arrancar o cargar datos iniciales en memoria.
    @PostConstruct
    void postConstruc() {
        System.out.println("2. @PostConstruct: CuentaService listo con moneda " + tipoMoneda.getCurrencyCode());
    }

    // @PreDestroy: Se ejecuta automáticamente cuando el ApplicationContext se está apagando (solo en beans gestionados como singleton).
    // Uso real: cerrar ordenadamente conexiones abiertas, hilos en segundo plano o archivos antes de apagar el servidor.
    @PreDestroy
    void preDestroy() {
        System.out.println("3. @PreDestroy: Cerrando recursos de CuentaService");
    }

    /*
     * esta forma estaria incorrecta por que ...
     * Esa consulta se intenta hacer al crear CuentaService, antes de ejecutar el
     * cuerpo del constructor
     * En ese momento, el constructor todavía no ha asignado repositorio, así que
     * vale null y se produce un NullPointerException
     * Aunque se inicializara correctamente, guardarías un saldo consultado una sola
     * vez.
     * 
     * 
     * double saldo=repositorio.consultarSaldo();
     * public double calcularSaldo(double deposito) {
     * return saldo + deposito;
     * }
     * 
     * 
     */
    public double calcularSaldoConDeposito(double deposito) {
        /*
         * Dentro de calcularSaldoConDeposito, saldo es una variable local:
         * La consulta ocurre cada vez que llamas al método, después de que el servicio
         * ya se haya construido y recibido su repositorio
         */
        notificador.enviarMensaje("Tipo de moneda actual " + tipoMoneda.getCurrencyCode());
        double saldo = repositorio.consultarSaldo();

        return saldo + deposito;
    }

}
