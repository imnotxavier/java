package com.ejemplo.externo;

/**
 * Imagina que esta clase viene compilada dentro de una libreria externa (.jar).
 * 1) NO puedes editarla para ponerle @Component.
 * 2) Ademas su constructor exige un texto manual (codigoSucursal),
 *    asi que Spring no sabria crearla por su cuenta sin instrucciones tuyas.
 */
public class AuditoriaExterna {

    private final String codigoSucursal;

    public AuditoriaExterna(String codigoSucursal) {
        this.codigoSucursal = codigoSucursal;
    }

    public String generarSello() {
        return "Auditoria registrada en " + codigoSucursal;
    }
}
