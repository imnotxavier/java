# PROGRESS.md — Estado académico y técnico

**Última sincronización con ChatGPT:** 2026-12-04  
**Origen:** conversaciones del proyecto SpringBoot y último resultado de terminal compartido por el usuario.  
**Regla:** lo indicado aquí como académico no sustituye la revisión del código existente.

## Resumen académico

- **Clase 01 — Introducción al ecosistema:** terminada según lo informado por el usuario. No constan aquí todas las evidencias ni una puntuación final detallada; no inventarlas.
- **Clase 02 — IoC y ApplicationContext:** **APROBADA Y CERRADA**, por decisión explícita del usuario tras los checkpoints práctico, conceptual y correctivo.
- **Clase 03 — Dependency Injection:** autorizada; inicio en el subtema 3.1, inyección por constructor.

| Subtema | Estado | Evaluación recuperada |
|---|---|---|
| 2.1 — Inversión de control | Cerrado | 95/100 |
| 2.2 — Beans | Cerrado | 100/100 |
| 2.3 — ApplicationContext | Cerrado | 90/100 |
| 2.4 — Estereotipos y component scanning | Cerrado | 89/100 |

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

Continuar la Clase 03, subtema 3.2: `@Autowired` y resolución automática de dependencias. La evaluación en ChatGPT web está temporalmente indisponible; continuar aquí a petición del usuario.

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
