
package com.ejemplo.servicios;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.ejemplo.repositorios.CuentaRepository;

@Service
public class CuentaService {
    CuentaRepository repositorio;
    CuentaService() {
    }

    // @Autowired
    CuentaService( CuentaRepository repositorio){
        this.repositorio=repositorio;
    }
    /*  esta forma estaria incorrecta por que ... 
    Esa consulta se intenta hacer al crear CuentaService, antes de ejecutar el cuerpo del constructor
    En ese momento, el constructor todavía no ha asignado repositorio, así que vale null y se produce un NullPointerException
    Aunque se inicializara correctamente, guardarías un saldo consultado una sola vez.


    double saldo=repositorio.consultarSaldo();
    public double calcularSaldo(double deposito) {
        return saldo + deposito;
    }


    */
    public double calcularSaldoConDeposito(double deposito) {
        /*
        Dentro de calcularSaldoConDeposito, saldo es una variable local:
        La consulta ocurre cada vez que llamas al método, después de que el servicio ya se haya construido y recibido su repositorio
         */
        double saldo = repositorio.consultarSaldo();
        return saldo + deposito;
    }
    
}

