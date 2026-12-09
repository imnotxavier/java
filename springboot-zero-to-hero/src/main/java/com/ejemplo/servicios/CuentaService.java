
package com.ejemplo.servicios;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.ejemplo.Notificador;
import com.ejemplo.repositorios.CuentaRepository;

@Service
public class CuentaService {

    CuentaRepository repositorio;
    Notificador notificador;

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

    @Autowired
    CuentaService(CuentaRepository repositorio, Notificador notificador) {
        this.repositorio = repositorio;
        this.notificador = notificador;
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
        notificador.enviarMensaje("Saludos desde el notificador ");
        double saldo = repositorio.consultarSaldo();
        return saldo + deposito;
    }

}
