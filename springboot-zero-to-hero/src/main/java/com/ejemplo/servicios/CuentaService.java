
package com.ejemplo.servicios;

import org.springframework.stereotype.Service;

import com.ejemplo.repositorios.CuentaRepository;

@Service
public class CuentaService {
    CuentaRepository repositorio;
    CuentaService( CuentaRepository repositorio){
        this.repositorio=repositorio;
    }
    double saldo=repositorio.consultarSaldo();
    public double calcularSaldo(double saldo, double deposito) {
        return saldo + deposito;
    }
    
}

