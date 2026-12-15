package com.ejemplo;

import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Component;

@Component
@Scope("prototype")
public class Notificador {
    int contador = 0;

    public void enviarMensaje(String mensaje) {
        contador++;
        System.out.println("Notificación: " + mensaje + "contador " + contador);
    }
}