package com.ejemplo;

// import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

// @Component: Registra la clase como bean genérico en el ApplicationContext (singleton por defecto).
// Uso real: clases auxiliares/utilidades (ej. notificadores, mapeadores, adaptadores) que no son @Service ni @Repository.
@Component
// @Scope("prototype"): Usa la clase como molde y crea una instancia nueva en cada solicitud al contenedor.
// Uso real: objetos temporales que guardan estado propio por operación (ej. armador de reportes con filtros mutables).
// @Scope("prototype")

public class Notificador {
    int contador = 0;

    public void enviarMensaje(String mensaje) {
        contador++;
        System.out.println("Notificación: " + mensaje + "contador " + contador);
    }

    // @PostConstruct: Spring lo ejecuta una sola vez justo después del constructor y de inyectar dependencias.
    // Uso real: precargar catálogos en caché, validar configuración inicial o preparar clientes internos.
    @PostConstruct
    void postConstruct() {
        System.out.println("--> @PostConstruct de Notificador");
    }

    // @PreDestroy: Spring lo ejecuta justo antes de cerrar el ApplicationContext (solo en singleton; NUNCA en prototype).
    // Uso real: cerrar recursos externos abiertos (conexiones, sockets, archivos, pools de hilos o vaciar buffers).
    @PreDestroy
    void preDestroy() {
        System.out.println("--> @PreDestroy de Notificador");
    }
}