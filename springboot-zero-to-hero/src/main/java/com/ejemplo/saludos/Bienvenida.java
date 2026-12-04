package com.ejemplo.saludos;

import org.springframework.stereotype.Component;

@Component 
public class Bienvenida{
    public String saludo(){
        return "hola desde bienvenida";
    }
}
