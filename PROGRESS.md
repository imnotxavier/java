# PROGRESS.md — Estado académico y técnico

**Última sincronización con ChatGPT:** 2026-12-04  
**Origen:** conversaciones del proyecto SpringBoot y último resultado de terminal compartido por el usuario.  
**Regla:** lo indicado aquí como académico no sustituye la revisión del código existente.

## Resumen académico

- **Clase 01 — Introducción al ecosistema:** terminada según lo informado por el usuario. No constan aquí todas las evidencias ni una puntuación final detallada; no inventarlas.
- **Clase 02 — IoC y ApplicationContext:** **APROBADA Y CERRADA**, por decisión explícita del usuario tras los checkpoints práctico, conceptual y correctivo.
- **Clase 03 — Dependency Injection:** en curso; subtemas 3.1 y 3.2 aprobados y cerrados; subtema 3.3 (`@Configuration` y `@Bean`) autorizado y en curso.

| Subtema | Estado | Evaluación recuperada |
|---|---|---|
| 2.1 — Inversión de control | Cerrado | 95/100 |
| 2.2 — Beans | Cerrado | 100/100 |
| 2.3 — ApplicationContext | Cerrado | 90/100 |
| 2.4 — Estereotipos y component scanning | Cerrado | 89/100 |
| 3.1 — Inyección por constructor | Cerrado | 85/100 |
| 3.2 — `@Autowired` y resolución automática de dependencias | Cerrado | 88/100 |

- **Checkpoint integrador anterior:** 100/100, registrado previamente; **no equivale** a cierre automático del subtema 2.4 ni de la Clase 02.
- **Diagnóstico de retención (2026-12-04):** 7/7, de carácter diagnóstico, **sin nueva calificación formal**. Reconoce IoC, `ApplicationContext`, `@Component`, `@Service`, `getBean()`, comportamiento singleton y comparación de identidad con `==`.

## Cierre de 2.4 — 2026-12-04

- El usuario implementó `Bienvenida` y `Despedida` como componentes en subpaquetes de `com.ejemplo` y los recuperó con `ApplicationContext.getBean()` en `Aplicacion.java`.
- Informó la ejecución con ambos mensajes. Al situar `Bienvenida` fuera del escaneo observó `NoSuchBeanDefinitionException`; al devolverla al alcance informó que volvió a funcionar.
- Explicó la función de las anotaciones de estereotipo y corrigió una confusión inicial sobre el alcance del escaneo. Según el usuario, los checkpoints conceptual y correctivo fueron aprobados: **89/100**.
- Archivos inspeccionados: `Aplicacion.java`, `saludos/Bienvenida.java` y `mensajes/Despedida.java`. Clase 02 cerrada por autorización expresa del usuario.

## Evidencia técnica más reciente (2026-12-04)

El usuario informó que pudo abrir VS Code conectado a GitHub Codespaces y ejecutar el proyecto. La terminal presentó:

```text
in 2.164 seconds (process running for 4.131)
Saldo final: 1250.0
Saldo en repositorio : 1500.0
```

- Según el contexto previo recuperado, los **1250.0** procedían de un ejemplo que calcula `1000 + 250`, y los **1500.0** de otra consulta que devuelve ese valor fijo. **No presentar la diferencia como error de Spring ni como bug sin inspeccionar el código.**
- Inspección posterior: el proyecto Maven está en `/workspaces/java/springboot-zero-to-hero`; el `pom.xml` declara Java 21 y Spring Boot 4.0.0.
- Maven 3.10.0 usaba Java 25 por defecto; se comprobó Java 21 mediante selección temporal de `JAVA_HOME` y `PATH`. Verificar la terminal activa al reanudar.

## Siguiente objetivo

Continuar la Clase 03, subtema 3.3: `@Configuration` y `@Bean` (abierto / pendiente de implementación práctica por el usuario y checkpoint).

### Traspaso de 3.3 — 2026-12-09

- **Qué se trabajó y funcionó:**
  - Se abordó la motivación arquitectónica de `@Configuration` y `@Bean` (clases externas/JDK donde no es posible colocar `@Component`, construcción manual con parámetros/métodos fábrica, y organización en el subpaquete `com.ejemplo.config`).
  - A petición del usuario se crearon dos archivos comparativos sin alterar el flujo existente: `com/ejemplo/externo/AuditoriaExterna.java` (clase sin anotaciones de Spring con constructor parametrizado) y `com/ejemplo/config/EjemploBeanConfig.java` (`@Configuration` con `auditoriaConBean()` anotado con `@Bean` frente a `auditoriaSinBean()` sin `@Bean`).
  - En ejecución real con Java 21.0.13 y Spring Boot 4.0.0 se comprobó que Spring ejecutó `auditoriaConBean()` durante la inicialización del `ApplicationContext` e ignoró `auditoriaSinBean()`.
  - Se aclararon dudas conceptuales clave sobre el rol real de `@Bean` frente a `main()`, frente a polimorfismo y sobre la separación entre clase proveedora (`@Configuration`) y clase consumidora (`@Service`).
- **Qué falta:** el usuario aún no ha escrito su propia configuración `BancoConfig` con `java.util.Currency` ni la ha inyectado en `CuentaService`. No hay calificación todavía para 3.3 (`abierto`).
- **Primer paso preciso al retomar:**
  1. Crear `src/main/java/com/ejemplo/config/BancoConfig.java` con `@Configuration` y un método `@Bean` que retorne `java.util.Currency.getInstance("MXN")`.
  2. Recibir `Currency` como tercer parámetro en el constructor `@Autowired` de `CuentaService`, asignarlo a un atributo e incluir `getCurrencyCode()` en `notificador.enviarMensaje(...)`.
  3. Ejecutar para verificar la salida con `"MXN"`, probar el fallo al comentar `@Bean`, y realizar el checkpoint de cierre de 3.3.

### Cierre de 3.2 — 2026-12-09

- **Entorno y configuración:** en Windows local se diagnosticó y corrigió una línea vacía al inicio de `pom.xml` que impedía al Language Server de Java importar el proyecto Maven; además, a solicitud del usuario se creó `springboot-zero-to-hero/.gitignore` para excluir `target/`, `.vscode/` y configuraciones locales.
- **Práctica y evidencia observable:**
  1. El usuario activó `@Autowired` sobre `CuentaService(CuentaRepository repositorio)` conservando `CuentaService()`, ejecutó con Java 21.0.13 / Spring Boot 4.0.0 y obtuvo `2000.0` (eliminando el `NullPointerException` previo).
  2. Experimentó accidentalmente `@Autowired` sobre el atributo (`field injection`) y luego colocó `@Autowired` en ambos constructores, observando en consola `BeanCreationException: Invalid autowire-marked constructor ... Found constructor with 'required' Autowired annotation already`.
  3. Implementó de forma totalmente independiente una variación de resolución múltiple en `CuentaService(CuentaRepository repositorio, Notificador notificador)` e invocó `notificador.enviarMensaje(...)` dentro de `calcularSaldoConDeposito`, observando en consola `Notificación: Saludos desde el notificador` seguido de `2000.0`.
- **Archivos inspeccionados/modificados:** `springboot-zero-to-hero/pom.xml`, `springboot-zero-to-hero/.gitignore`, `CuentaService.java`, `Notificador.java`, `CuentaRepository.java` y `Aplicacion.java`.
- **Interpretación y evaluación:** explicó la unicidad del constructor elegido con `@Autowired`, el uso automático del único constructor cuando no hay ambigüedad, la resolución desde `ApplicationContext`, el efecto de retirar `@Component` y el motivo de inyectar en el constructor para asegurar que el objeto nazca listo para funcionar. Se precisó terminología (`constructor` vs. `método`, `atributo` vs. `parámetro`) y la diferencia entre el fallo en ejecución (`NullPointerException` al caer en el constructor vacío) y el fallo al arrancar (`BeanCreationException` con dos `@Autowired`). Checkpoint de 3.2: **88/100, aprobado** sin errores críticos. El usuario autorizó cerrar 3.2 y avanzar a 3.3.

### Traspaso de 3.2 — 2026-12-09

- `CuentaService` tiene dos constructores y `@Autowired` está comentado. La aplicación compiló con Java 21 y arrancó. Al calcular el saldo, el usuario y Codex observaron un `NullPointerException` porque Spring usó el constructor vacío y `repositorio` quedó en `null`.
- Primer paso al retomar: activar `@Autowired` sobre el constructor que recibe `CuentaRepository`, conservar ambos constructores y ejecutar de nuevo. Con un depósito de 500 se espera un resultado de 2000.0. La comparación queda pendiente.

### Avance de 3.1 — 2026-12-09

- El usuario implementó la consulta al repositorio dentro de `calcularSaldoConDeposito` con ayuda de un ejemplo, y la invocó desde `Aplicacion.java`. Informó salidas de 1750.0 y 2000.0 con depósitos de 250 y 500.
- Al comentar `@Repository`, informó un fallo de arranque por la ausencia del bean requerido por el constructor. Restauró la anotación e informó de nuevo el resultado 2000.0.
- Explicó que el `ApplicationContext` proporciona la dependencia y distinguió la creación con `new`, con aclaración sobre el papel de los imports. Archivos revisados: `CuentaService.java`, `CuentaRepository.java` y `Aplicacion.java`.
- Checkpoint de 3.1: **85/100, aprobado**. Distinguió la creación con `new` y explicó cómo el constructor recibe y guarda la dependencia tras aclarar la diferencia con herencia. La implementación del método contó con ayuda y un ejemplo; continuar practicando de forma independiente. El usuario autorizó avanzar a 3.2. La entrada de traspaso anterior conserva el estado histórico de la sesión previa.

### Traspaso de sesión — 2026-12-04

- `CuentaService` y `CuentaRepository` se inspeccionaron: el repositorio devuelve un saldo fijo de 1500.0; el servicio suma valores y todavía no consulta correctamente el repositorio.
- El usuario añadió en `CuentaService` un atributo `repositorio` y un constructor que recibe y asigna `CuentaRepository`. No se ha validado aún su ejecución con esta dependencia.
- Estado actual: `double saldo = repositorio.consultarSaldo();` permanece como inicializador de atributo, antes de que el constructor asigne el repositorio. Es necesario mover la consulta a un método; no se ha observado una ejecución del código actual.
- Se mostró al usuario un ejemplo de método que recibe un depósito, consulta el saldo y devuelve la suma. El usuario desea escribirlo y después rehacerlo sin mirar. Primer paso al volver: revisar que lo haya implementado, luego invocarlo y ejecutarlo; con depósito 250 se espera 1750.0.
- La práctica 3.1 y su checkpoint siguen pendientes; no avanzar a 3.2 ni registrar aprobación por compilación.

## Bitácora de dudas, confusiones resueltas y puntos a reforzar

> Sección solicitada por el usuario (2026-12-09) para conservar trazabilidad pedagógica de las dudas reales y reforzarlas en siguientes sesiones.

1. **Vocabulario exacto de Java y ubicación de anotaciones (`3.2`):**
   - *Confusión detectada:* colocar `@Autowired` accidentalmente sobre el atributo `repositorio` en vez del constructor vacío; llamar *método* al *constructor* y *parámetro* al *atributo/campo*.
   - *Qué reforzar:* distinguir siempre **atributo/campo** (variable de la clase), **constructor** (inicializador con el nombre de la clase y sin tipo de retorno) y **parámetro** (lo que recibe entre paréntesis), verificando qué declaración está inmediatamente debajo de cada anotación.
2. **Múltiples constructores sin `@Autowired` vs. con dos `@Autowired` (`3.2`):**
   - *Confusión detectada:* pensar que en ambos casos Spring falla igual por no saber cuál elegir.
   - *Aclaración clave:* con dos constructores sin `@Autowired` donde uno es vacío, Spring **sí arranca** usando el vacío y deja dependencias en `null` (`NullPointerException` en ejecución). Con dos constructores anotados con `@Autowired`, Spring **aborta el arranque** (`BeanCreationException`).
3. **Diferencia entre conceptos POO de Java (herencia / polimorfismo) y mecanismos IoC de Spring (`3.1` y `3.3`):**
   - *Confusión detectada:* asociar la inyección por constructor con herencia (`3.1`) o preguntar si `@Bean` es polimorfismo / registrar "solo parte de una clase" (`3.3`).
   - *Qué reforzar:* polimorfismo y herencia pertenecen a Java puro (relación entre interfaces/clases); `@Bean` registra en el `ApplicationContext` un **objeto completo** fabricado por un método. Reforzar este contraste en `3.4` (`@Qualifier` / `@Primary`) cuando coexistirán varios beans del mismo tipo o interfaz.
4. **Utilidad real de `@Bean` frente a llamar métodos manualmente en `Aplicacion.java` (`3.3`):**
   - *Confusión detectada:* ver `@Bean` inicialmente solo como una forma de "ejecutar un método automáticamente al inicio en lugar de llamarlo en `main()`".
   - *Explicación que hizo clic:* en aplicaciones reales de Spring Boot casi no se programa lógica en `main()`; quienes trabajan entre sí son los servicios (`@Service`), y Spring necesita tener todos los beans listos en el `ApplicationContext` **antes** de construir esos servicios. `@Bean` sirve para meter objetos externos/configurados al contenedor y que los servicios los reciban inyectados al nacer.
5. **Dónde vive `@Bean` (proveedor) vs. dónde se usa el objeto (consumidor) y `Currency` vs. *concurrency* (`3.3`):**
   - *Confusión detectada:* dudar si `@Bean` debía escribirse dentro de la clase que usará el objeto (`CuentaService`), y confundir `java.util.Currency` (divisa/moneda) con *concurrency* (concurrencia).
   - *Qué reforzar:* separación limpia de responsabilidades: `@Configuration` + `@Bean` (en `config/`) **fabrica y guarda en la bodega** (`ApplicationContext`); `@Service` (en `servicios/`) **no lleva `@Bean`**, solo pide el objeto por constructor.
6. **Sentido del proyecto y conexión entre clases (`3.3`):**
   - *Inquietud:* saber si se están haciendo clases inconexas o un sistema comprensible.
   - *Acuerdo pedagógico:* mantener `CuentaService` → `CuentaRepository` + `Notificador` (+ `BancoConfig`) como micro-sistema bancario coherente durante los fundamentos de Fase 1, rumbo al proyecto integrador formal del `ROADMAP.md` (*Sistema de Gestión de Solicitudes*).
7. **Estándar XML en `pom.xml` e higiene de Git (`3.2`):**
   - *Duda resuelta:* eliminar la línea vacía antes de `<?xml ...?>` corrige un error de sintaxis XML estricto para IDEs sin romper Codespaces; los artefactos compilados (`target/`) y carpetas locales de IDE (`.vscode/`) se excluyen con `.gitignore`.

## Plantilla de actualización al finalizar cada sesión

- **Fecha:**
- **Clase/subtema:**
- **Objetivo práctico:**
- **Archivos realmente inspeccionados/modificados:**
- **Ejecución y evidencia observable:**
- **Qué explicó o implementó independientemente el usuario:**
- **Dificultades o errores detectados:**
- **Evaluación (si corresponde):**
- **Estado:** abierto / aprobado / pendiente de validación
- **Siguiente paso acordado:**

> Actualizar este documento sin reescribir la historia y sin declarar aprobaciones por inferencia.
