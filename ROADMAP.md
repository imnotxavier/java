# ROADMAP.md — Spring Boot Zero to Hero (30 días)

**Estado:** temario de referencia acordado en ChatGPT. No agregar temas formales sin petición explícita del usuario.

**Objetivo:** desarrollar, probar, asegurar, ejecutar y explicar un backend Spring Boot profesional, priorizando práctica verificable. Los días marcan la secuencia curricular; no asumir que todos corresponden a días naturales consecutivos ni avanzar sin validación.

**Stack curricular:** Java 21, Spring Boot 4.x, Maven, Spring MVC, PostgreSQL, Spring Data JPA/Hibernate, Spring Security, JUnit/Mockito/MockMvc/Testcontainers, Docker/Compose, Actuator/Micrometer y GitLab CI. El código real y las versiones deben verificarse en el repositorio.

## Fase 1 — Spring Core y fundamentos de Spring Boot (días 01–07)

| Clase | Tema | Alcance |
|---|---|---|
| 01 | Introducción al ecosistema | Spring Framework vs. Boot; estructura de proyecto; Maven; Spring Initializr; `@SpringBootApplication`; standalone y servidor embebido. |
| 02 | IoC y ApplicationContext | Inversión de control; beans; registro de componentes; `@Component`, `@Service`, `@Repository`, `@Controller`; component scanning. |
| 03 | Dependency Injection | Inyección por constructor; `@Autowired`; `@Configuration`; `@Bean`; `@Qualifier`; `@Primary`; resolución de dependencias. |
| 04 | Ciclo de vida y scopes | Singleton/prototype; inicialización/destrucción; configuración externa, properties/YAML y profiles. |
| 05 | Spring Boot internals | Auto-configuración, starters, classpath, configuración condicional, dependency management y arranque. |
| 06 | Spring Web MVC | Flujo HTTP, `DispatcherServlet`, `@RestController`, mapping, parámetros, request body y `ResponseEntity`. |
| 07 | Checkpoint 1 | API REST en memoria, arquitectura Controller → Service y explicación de componentes. |

## Fase 2 — Desarrollo REST y persistencia (días 08–14)

| Clase | Tema | Alcance |
|---|---|---|
| 08 | Diseño REST | Recursos, endpoints, verbos HTTP, códigos, idempotencia, contratos JSON, paginación y versionado conceptual. |
| 09 | DTOs y validación | Request/response DTOs, records, Bean Validation y `@Valid`. |
| 10 | Manejo de errores | Excepciones de negocio; `@RestControllerAdvice`; `@ExceptionHandler`; `ProblemDetail`. |
| 11 | PostgreSQL | DataSource, conexiones, Docker, SQL frente a ORM, Flyway y esquemas. |
| 12 | Spring Data JPA | `@Entity`, `@Id`, `@GeneratedValue`, `JpaRepository` y CRUD. |
| 13 | Persistencia intermedia | Consultas derivadas, `@Query`, paginación, sorting, relaciones, lazy/eager y N+1. |
| 14 | Checkpoint 2 | API CRUD con PostgreSQL, DTOs, validaciones, errores, relaciones y paginación. |

## Fase 3 — Transacciones, testing y seguridad (días 15–21)

| Clase | Tema | Alcance |
|---|---|---|
| 15 | Transacciones | `@Transactional`, commit, rollback, propagación básica y consistencia. |
| 16 | Arquitectura en capas | Controller/Service/Repository, entidades vs DTOs, interfaces y organización por funcionalidad. |
| 17 | Pruebas unitarias | JUnit, Mockito, `@Mock`, `@InjectMocks`, asserts y stubbing. |
| 18 | Pruebas de integración | `@SpringBootTest`, MockMvc, contexto de pruebas y test slices. |
| 19 | Testcontainers | Base de datos de prueba, aislamiento, escenarios negativos y verificación transaccional. |
| 20 | Spring Security I | Filtros, autenticación, autorización, `SecurityFilterChain`, contraseñas, roles, CSRF y sesiones. |
| 21 | Spring Security II + Checkpoint 3 | Stateless, JWT con OAuth2 Resource Server, validación de token, roles y pruebas de acceso. |

## Fase 4 — Producción y arquitectura profesional (días 22–30)

| Clase | Tema | Alcance |
|---|---|---|
| 22 | HTTP saliente | `RestClient`, APIs externas, errores remotos y timeouts. |
| 23 | Configuración profesional | Profiles dev/test/prod, variables, secretos y precedencia de propiedades. |
| 24 | Observabilidad | Actuator, health checks, Micrometer, logging, correlation IDs y tracing conceptual. |
| 25 | Docker | JAR, Dockerfile, Docker Compose con PostgreSQL y reproducibilidad. |
| 26 | CI/CD | Flujo Git, Maven automático, pruebas, calidad básica y GitLab CI. |
| 27 | Rendimiento | Pool de conexiones, consultas lentas, N+1, latencia, throughput y concurrencia. |
| 28 | Asincronía | Eventos, `@Async`, introducción a colas, retries e idempotencia. |
| 29 | Integración final | Refactor, documentación, OpenAPI, revisión de seguridad y pruebas finales. |
| 30 | Evaluación final | Proyecto integral, revisión de código, defensa arquitectónica y entrevista simulada. |

## Proyecto integrador

**Sistema de Gestión de Solicitudes** como monolito modular, construido incrementalmente. Funciones previstas: usuarios y roles, solicitudes, responsables, cambios de estado, filtros/paginación, validación, persistencia y seguridad. Este es el **objetivo a futuro**, no afirmar que el repositorio actual ya lo implementa. No comenzar módulos del proyecto integrador fuera de su clase.

## Evaluación

- Cada subtema: objetivo, práctica, evidencia y verificación de comprensión.
- Checkpoints de fase: clases 07, 14 y 21; final: clase 30.
- Aprobación: **mínimo 80/100 y ningún error crítico**.
- El usuario debe autorizar explícitamente el avance de tema y de clase.

## Fuera del alcance obligatorio de este mes

Spring Cloud avanzado, Kubernetes, service discovery, Kafka avanzado, sagas, WebFlux/Reactor, R2DBC, Spring Batch, Spring AI, AOT/GraalVM avanzado y creación de starters. Se pueden mencionar sin convertirlos en entregables nuevos.
