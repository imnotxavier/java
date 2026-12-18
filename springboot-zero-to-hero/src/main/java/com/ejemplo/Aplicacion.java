
package com.ejemplo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ApplicationContext;

import com.ejemplo.mensajes.Despedida;
import com.ejemplo.saludos.Bienvenida;
import com.ejemplo.servicios.CuentaService;

// @SpringBootApplication: Combina @Configuration, @EnableAutoConfiguration y @ComponentScan desde com.ejemplo hacia abajo.
// Uso real: clase principal única que arranca todo el contenedor y la auto-configuración del microservicio o monolito.
@SpringBootApplication
public class Aplicacion {

    public static void main(String[] args) {
        ApplicationContext context = SpringApplication.run(Aplicacion.class, args);
        Bienvenida saludo = context.getBean(Bienvenida.class);
        System.out.println(saludo.saludo());

        CuentaService operacionesConSaldo = context.getBean(CuentaService.class);
        System.out.println(operacionesConSaldo.calcularSaldoConDeposito(500.00));
        System.out.println(operacionesConSaldo.calcularSaldoConDeposito(200.00));

        Notificador n1 = context.getBean(Notificador.class);
        n1.enviarMensaje("hola desde notificador n2");

        Notificador n2 = context.getBean(Notificador.class);
        n2.enviarMensaje("hola desde notificador n1");
        System.out.println("n1 == n2: " + (n1 == n2));

        // comprobacion no singleton
        Notificador n3 = new Notificador();
        System.out.println("n1 == n3: " + (n1 == n3));

        Despedida despedida = context.getBean(Despedida.class);
        System.out.println(despedida.mensajeDespedida());

    }
}
/*
 * 
 * //Notificador n1 = context.getBean(Notificador.class);
 * Notificador n2 = context.getBean("notificador", Notificador.class);
 * Object n3 = context.getBean("notificador");
 * //System.out.println("n1 == n2: " + (n1 == n2));
 * //System.out.println("n1 == n3: " + (n1 == n3));
 * //Notificador n1 = context.getBean("notificadorInexistente",
 * Notificador.class);
 * CuentaService servicio = context.getBean(CuentaService.class);
 * 
 * System.out.println("Saldo final: " + servicio.calcularSaldo(1000, 250));
 * 
 * CuentaRepository datosCuentaRepositorio =
 * context.getBean(CuentaRepository.class);
 * System.out.println("Saldo en repositorio : " +
 * datosCuentaRepositorio.consultarSaldo());
 * 
 * Notificador notificador = new Notificador();
 * c
 * SpringApplication.run(Aplicacion.class, args);
 * Notificador n1 = context.getBean(Notificador.class);
 * Notificador n2 = new Notificador();
 * System.out.println("¿Son el mismo objeto? " + (n1 == n2)); //false
 * n1.enviarMensaje("Mensaje desde Spring");
 * n2.enviarMensaje("Mensaje desde Java");
 * Notificador notificador = context.getBean(Notificador.class);
 * System.out.println("¿Son el mismo objeto? " + (n1 == notificador)); //false
 * notificador.enviarMensaje("¡Hola desde Spring!");
 * Calculadora calculadora = context.getBean(Calculadora.class);
 * System.out.println("Resultado: " + calculadora.sumar(5, 3));
 * 
 * String[] nombres = context.getBeanDefinitionNames();
 * for (String nombre : nombres) {
 * System.out.println(nombre);
 * }
 */
