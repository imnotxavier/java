# PROMPTS.md — Instrucciones para pegar en Codex dentro de VS Code

## A. Primer contacto: reconocimiento sin alterar el proyecto

> Lee `AGENTS.md`, `ROADMAP.md` y `PROGRESS.md` y respeta sus límites. Primero inspecciona de forma **solo lectura** `pwd`, `git status --short`, `pom.xml`, el árbol de `src/` y las clases que participan en los ejemplos de saldos. Confirma versiones reales de Java/Spring Boot y cuáles son los paquetes/clases existentes. Contrasta el comportamiento observado (`Saldo final: 1250.0` y `Saldo en repositorio : 1500.0`) con el código; no asumas que existe un error. Resume lo que encontraste, indica qué se ha acreditado y qué falta. **No modifiques archivos todavía.** A continuación, proponme **un único microejercicio práctico** para el subtema 2.4 sobre component scanning, sin resolverlo por mí. Espera mi respuesta.

## B. Continuar la práctica de 2.4

> Continuemos exclusivamente la Clase 02, subtema 2.4 del `ROADMAP.md`. Dame una consigna que me obligue a escribir un cambio pequeño en el proyecto actual para comprobar que Spring detecta o no un componente según el paquete y la anotación. Primero quiero intentarlo yo; solo dame pistas si las pido. Después revisa mi solución, ayúdame a ejecutarla, explícame el resultado y pregúntame por qué ocurrió. No adelantes Dependency Injection ni REST.

## C. Evaluar y, solo si corresponde, cerrar la clase

> Revisa mi implementación real del subtema 2.4 y plantea un checkpoint práctico de estereotipos y component scanning con un fallo intencional que deba localizar. No me des la solución de antemano. Cuando responda, evalúa evidencias y comprensión con nota 0–100, explicando errores críticos. Solo marca 2.4 y la Clase 02 como aprobados en `PROGRESS.md` si cumplo los criterios (al menos 80/100, sin errores críticos) y te autorizo expresamente a cerrarlos. No avances a Clase 03.

## D. Reanudar desde casa o desde otro Codespace

> Retoma Spring Boot Zero to Hero. Lee `AGENTS.md`, `ROADMAP.md` y `PROGRESS.md`, inspecciona `git status --short` y el estado real del repositorio sin tocar código. Resume en máximo diez líneas qué ejercicio dejamos, qué funciona, qué está pendiente y cuál es el siguiente microejercicio. Conserva mi metodología: yo programo primero, tú me guías, y no avanzas sin autorización.

## E. Cierre de sesión y traspaso

> Antes de terminar, revisa qué evidencias realmente obtuvimos, distingue lo implementado por mí de lo que propusiste tú, y sugiere una actualización **mínima** de `PROGRESS.md` con fecha, archivos, resultados y pendiente exacto. No inventes nota ni aprobación. Pídeme autorización antes de editar el registro. No realices commits ni pushes automáticamente.
