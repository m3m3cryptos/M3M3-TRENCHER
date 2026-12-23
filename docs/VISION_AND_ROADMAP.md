# M3M3 Trencher — Visión y hoja de ruta

Fecha: 2026-11-01. Estado: aprobado por el propietario. Enmienda del 2026-11-04, aprobada por el propietario: el Engineering Office queda retirado como infraestructura de desarrollo activa (su historia completa se conserva en la rama `archive/engineering-office-2026-11-04`) y se eliminan sus referencias. Enmienda del 2026-11-11, aprobada por el propietario: roles actualizados al método de trabajo vigente (Claude App dirige; la implementación la hacen subagentes) y «Estado actual» puesto al día. Este documento es la autoridad sobre fases, requisitos para avanzar y orden de trabajo. Claude lo lee junto con `CLAUDE.md` antes de cualquier tarea.

## Objetivo final

M3M3 Trencher será un sistema **autónomo** que detecta tokens meme nuevos en Solana y Robinhood/EVM, decide si comprar o vender, ejecuta las operaciones y gestiona las posiciones sin intervención humana, con el objetivo de generar beneficio neto después de todos los costes.

La autonomía es la meta, pero se gana por fases. El sistema solo obtiene más permisos (más capital, menos supervisión) cuando la evidencia prospectiva demuestra que se los merece.

## Principio rector

En memecoins, la mayoría de señales que parecen rentables desaparecen al sumar comisiones, slippage, price impact, latencia, MEV y rugs. Por eso:

- Ningún resultado cuenta como "rentabilidad" hasta superar un modelo de ejecución conservador.
- Precisión de etiquetas ≠ calibration readiness ≠ rentabilidad de trading.
- Cada fase tiene criterios de salida escritos **antes** de ver los resultados.
- El paso a dinero real lo decide siempre el propietario, con los datos delante. Ningún agente lo activa por su cuenta.

## Roles

- **Propietario:** autoridad humana final. Decide objetivos, aprueba cada cambio de fase, cada campaña, cada integración en la rama principal, los cambios en el checkout operacional y cualquier uso de capital. Habla solo con Claude App.
- **Director (Claude App):** dirige, planifica y revisa. Propone fases, criterios y arquitectura para que el propietario los apruebe, interpreta la evidencia de las campañas y decide el siguiente paso propuesto. No inicia ni detiene campañas sin autorización explícita del propietario. Lee este documento y `CLAUDE.md` antes de cualquier tarea; si una tarea choca con este documento, se detiene y lo reporta.
- **Subagentes de implementación:** programan por encargo del Director, cada tarea en su propia rama y bajo las mismas reglas, sin autoridad propia sobre fases, criterios ni capital. El Director revisa cada diff antes de proponer su integración.
- **Revisión independiente:** los cambios delicados (fail-closed, determinismo del replay, ciclo de vida de la campaña, almacenamiento) y los resultados científicos tienen una revisión independiente además de la del Director, que no audita en solitario su propio trabajo.
- El detalle operativo (conversaciones, checkouts, acceso al PC, procedimiento de campaña) vive en el método de trabajo del proyecto, fuera del repositorio.

Aprobaciones del propietario:

- La aprobación operativa del propietario en la conversación con Claude App es válida para el trabajo de desarrollo normal. No es una garantía criptográfica de identidad humana.
- Antes de cualquier capacidad de live trading, firma, órdenes o dinero real, de operaciones irreversibles críticas o de un cambio de fase sensible cuando la gobernanza lo exija, tiene que existir una aprobación humana fuerte (Strong Human Approval): un mecanismo separado que ningún agente pueda escribir ni falsificar con las credenciales del propietario.

## Fases

### Fase 1 — Observación y calibración en sombra (actual)

Objetivo: demostrar que el pipeline es estable, determinista y sin fugas temporales, y acumular un corpus prospectivo limpio.

- Escalera: 24h → 48h → 7d → 30d, cada escalón autorizado explícitamente.
- Criterio de salida técnico: checklist de cierre de `CLAUDE.md` (CLOSED, replay MATCH, cero violaciones de identidad/temporales, SQLite íntegro, etc.).
- Límite conocido: nadie produce eventos de wallets ni capital migrations para `data/trenches.db`, así que esas features quedan `MISSING` por construcción. Decisión del propietario (2026-11-11): el alcance del productor de wallet/lineage/migration se estudia durante la 24h y el productor se implementa y valida (smoke + 2h) antes de la 48h.
- Readiness: la reevaluación v2 es la única autoridad (`CALIBRATION_READINESS_AUTHORITY.md`). Las campañas de menos de 30 días son `NOT_READY` por construcción.
- Escalera operativa: smoke → 2h → 24h → 48h → 7d → 30d. La 24h se lanza con `--checkpoint-interval 1800`.
- Cada escalón se revisa también con un replay completo offline después del cierre, además del replay por segmentos que se hace durante la campaña.

### Fase 2 — Validación científica del edge

Objetivo: demostrar, con el corpus de la fase 1, que las decisiones tienen ventaja real.

- Evaluación cronológica y token-disjoint.
- Comparación contra estrategia nula, baseline aleatorio y heurística simple.
- Validador independiente que recalcule una muestra de ledger/outcomes desde evidencia cruda.
- Modelo de costes conservador: fees, slippage, price impact, latencia, MEV, fallos de ejecución.
- Criterios explícitos para descartar una señal.
- Criterio de salida: edge neto positivo y estable tras costes, en datos no vistos y en más de un régimen de mercado.

### Fase 3 — Agentes y modelos de decisión entrenados

Objetivo: usar el corpus para entrenar modelos o agentes que mejoren las decisiones.

- Datasets versionados, point-in-time, con manifiesto (periodo, código, política).
- Todo modelo se evalúa con el mismo protocolo de la fase 2 y debe batir a la versión determinista.
- Los modelos son asesores tipados: nunca anulan un gate determinista de riesgo, y si fallan se conserva el veredicto determinista.
- Nada de LLM en la ruta crítica de baja latencia salvo decisión explícita y medida.
- Un agente es un componente con contrato propio: `agent_id`, `capabilities`, `budget`, `data_access`, `execution_scope`, `risk_scope` y `owner_id` (Blueprint §23). Ningún agente recibe primitivas de firma.
- Los modelos se promueven con la suite de validación y la regla de promoción del Blueprint (etapa 17).

### Fase 4 — Ejecución simulada (paper trading realista)

Objetivo: comprobar la estrategia completa (entrada, gestión, salida) contra el mercado en vivo, sin dinero.

- Motor de ejecución **separado** del motor de riesgo, con su propio diseño y revisión.
- Simulación con precios y liquidez reales, latencia real y supuestos de slippage pesimistas.
- El motor autónomo sigue el diseño de `TRADE_DECISION_AND_AUTONOMY.md`. Sus estados son OBSERVE → WATCH → CANDIDATE → READY → ENTERED → HOLD / REDUCE / TAKE_PROFIT → EXIT, y puede pasar a BLOCKED desde cualquiera de ellos. Usa un único Decision Engine, compartido con el modo manual.
- El kill switch y el emergency stop se prueban en esta fase.
- Criterio de salida: rentabilidad simulada positiva durante un periodo acordado, con drawdown dentro de límites predefinidos.

### Fase 5 — Dinero real, capital mínimo y supervisado

Objetivo: verificar que la ejecución real se comporta como la simulada.

- Wallet dedicada con capital pequeño que el propietario acepta perder entero.
- Gestión de claves aislada del resto del sistema; nunca en el repo ni en `.env` compartidos.
- Límites duros: tamaño por operación, exposición total, pérdida diaria máxima, número de operaciones.
- Kill switch inmediato y parada automática al superar cualquier límite.
- Registro inmutable de cada orden y su resultado.
- Activación solo con aprobación explícita y por escrito del propietario.

### Fase 6 — Autonomía completa

Objetivo: el sistema opera solo, comprando y vendiendo de forma continua.

- Se aumenta capital y se reduce supervisión de forma gradual, solo si la fase 5 confirma el rendimiento.
- Monitorización continua de drift: si el rendimiento real se aleja del esperado, el sistema reduce exposición o se detiene solo.
- Los límites de riesgo y el kill switch nunca se eliminan.

## Requisitos unificados para avanzar

Esta tabla fusiona `MASTER_ARCHITECTURE` §19, `TRADE_DECISION_AND_AUTONOMY` §10 y `FULL_STACK_REUSE_BLUEPRINT_V1` §23 y §43–44. Los umbrales numéricos de cada fila (duración del paper, drawdown máximo, tamaño de muestra) se fijan por escrito al empezar la fase anterior, antes de ver resultados.

| Requisito | Antes de fase 4 (paper) | Antes de fase 5 (dinero real) | Origen |
| --- | --- | --- | --- |
| Datos servibles, versionados y point-in-time | Sí | Sí | TRADE §10 |
| Ingesta fiable: campañas largas cerradas limpias | Sí | Sí | MASTER §19, fase 1 |
| Decision Engine reproducible y replay determinista, incluido el replay completo offline | Sí | Sí | TRADE §10 |
| Persistencia de decisiones y outcomes | Sí | Sí | TRADE §10 |
| Edge neto tras costes, out-of-sample y en más de un régimen | Sí | Sí | Fase 2, TRADE §10 |
| Risk/Safety Policy validada | Sí | Sí | TRADE §10, MASTER §19 |
| Motor de ejecución separado del de riesgo y revisado | Sí | Sí | CLAUDE.md |
| Contrato de agente sin primitivas de firma | Sí | Sí | Blueprint §23 |
| Position engine validado | No | Sí | MASTER §19 |
| Paper trading suficiente durante el periodo acordado | No | Sí | TRADE §10, MASTER §19 |
| Emergency stop y kill switch probados | No | Sí | TRADE §10 |
| Listas "Before autonomous paper" y "Before controlled live" | Sí | Sí | Blueprint §43–44 (pendiente de fusionar punto por punto) |
| Aprobación escrita del propietario | Sí | Sí | Este documento |

## Autoridad documental

- **Este documento** define las fases, los requisitos y el orden. Sustituye a las prioridades P0–P5 y la §19 de `MASTER_ARCHITECTURE`, a las §14–15 de `TRADE_DECISION_AND_AUTONOMY` y, una vez fusionadas, a las listas de requisitos del Blueprint §43–44.
- `TRADE_DECISION_AND_AUTONOMY.md`: diseño objetivo del motor autónomo y del modo manual.
- `FULL_STACK_REUSE_BLUEPRINT_V1.md`: referencia de diseño para agentes y ejecución.
- `AI_EXPLANATION_LAYER_V1.md`: papel de los LLM, que nunca deciden por encima de la frontera determinista.
- `CLAUDE.md`: reglas operativas. `CURRENT_STATE.md`: estado vivo. `CALIBRATION_READINESS_AUTHORITY.md`: veredicto de readiness.
- Canon de producto (`docs/product/`): experiencia de usuario. No define fases de trading.

## Reglas que no cambian en ninguna fase

- GitHub es la fuente de verdad; desarrollo en un clon separado del checkout operativo.
- Determinismo, provenance, point-in-time estricto, fail-closed y `MISSING` honesto.
- Gates deterministas de riesgo primero; los modelos asesoran, no mandan.
- Proveedores externos (GMGN, etc.) son enriquecimiento opcional, nunca dependencia del núcleo.
- Una campaña que falla materialmente es INVALID: se preserva, se corrige aparte y se lanza un ID nuevo.
- Estabilidad y evidencia antes que nuevas features.

## Estado actual

El estado vivo (runs, fechas, decisiones abiertas) está en `docs/CURRENT_STATE.md`, que manda sobre este resumen. A 2026-11-11:

- Fase 1. Escalera: smoke 1h (`calibration-v1-20261110-195649`), primera 2h válida (`calibration-2h-20261110-215921`) y 2h con GMGN (`calibration-2h-gmgn-20261111-061447`), las tres TECHNICAL PASS con replay offline MATCH. Readiness `NOT_READY` por construcción (runs cortas).
- Siguiente escalón: la 24h con GMGN activado, `--duration-seconds 86400 --checkpoint-interval 1800` y campaign-id nuevo.
- Ya resuelto de la lista previa a la 24h: aviso de checkpoint mayor o igual que la duración (`start` lo rechaza), replay por segmentos durante la campaña, replay completo offline tras el cierre y medición de writers, orphans y terminación del manager.
- Decisiones del propietario del 2026-11-11: GMGN activado (plan gratuito), sin RPC de pago por ahora, y productor de wallet/lineage/migration antes de la 48h.
- Features del dashboard congeladas hasta que una 24h pase limpia; solo se arreglan bugs.
- Fase 2 sin documento de diseño todavía: el protocolo de validación del edge (baselines, modelo de costes, validador independiente) se redacta antes de que termine la escalera.
