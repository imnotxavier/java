package com.ejemplo.mensajes;

import org.springframework.stereotype.Component;

@Component 
public class Despedida {
    public String mensajeDespedida(){
        return "que tengas un buen dia, hasta pronto";
    }
}
