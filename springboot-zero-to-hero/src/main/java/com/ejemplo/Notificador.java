package com.ejemplo;
import org.springframework.stereotype.Component;
@Component
public class Notificador {
    public void enviarMensaje(String mensaje) {
        System.out.println("Notificación: " + mensaje);
    }
}