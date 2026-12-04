package com.ejemplo;
import org.springframework.stereotype.Component;

@Component
public class Calculadora {
    public int sumar(int a, int b) {
        return a + b;
    }
}
