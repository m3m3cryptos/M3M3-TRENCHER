# M3M3 Trencher — Trade Decision Assistant & Autonomous Engine

> Arquitectura objetivo para el modo de análisis manual por CA, seguimiento de posiciones y operación autónoma. Ambos modos deben compartir el mismo núcleo de decisión, datos, reglas, modelos y controles de riesgo.

---

## 1. Objetivo

M3M3 debe ofrecer dos formas de uso complementarias:

1. **Manual Trade Assistant**: el usuario entrega una dirección de contrato (CA) y M3M3 analiza el token, su contexto y su riesgo para ayudar a decidir si observar, evitar, entrar, mantener, reducir o salir.
2. **Autonomous Engine**: M3M3 descubre oportunidades, las filtra, espera condiciones válidas, abre posiciones cuando las políticas lo permiten y las gestiona hasta la salida.

Ambos modos deben utilizar el mismo **Shared Decision Engine**. Bajo el mismo estado del mercado y la misma evidencia, una CA analizada manualmente y una oportunidad descubierta automáticamente deben producir la misma evaluación base.

M3M3 no debe declarar un token como “seguro”. Debe expresar **riesgo, calidad de datos, evidencia, confianza e invalidaciones**.

---

## 2. Arquitectura general

```text
                           M3M3 TRENCHER
                                │
             ┌──────────────────┴──────────────────┐
             │                                     │
      MANUAL TRADE ASSISTANT                AUTONOMOUS ENGINE
             │                                     │
       User-provided CA                      Discovery / Radar
             │                                     │
             └──────────────────┬──────────────────┘
                                │
                                ▼
                        ANALYSIS PIPELINE
                                │
       ┌────────────────────────┼────────────────────────┐
       │                        │                        │
 Token / Market Intel     Wallet / Dev Intel      Temporal / ML
       │                        │                        │
 Holder Intelligence      Wallet Graph / CME      Momentum / Drift
       │                        │                        │
       └────────────────────────┼────────────────────────┘
                                │
                                ▼
                      SHARED DECISION ENGINE
                                │
                    ┌───────────┼───────────┐
                    │           │           │
                  WATCH       ENTER       REJECT
                    │           │
                    │           ▼
                    │     POSITION ENGINE
                    │           │
                    └───────────┼─────────────────────────┐
                                │                         │
                               HOLD                    REDUCE
                                │                         │
                         TAKE_PROFIT                     EXIT
                                │                         │
                                └──────────┬──────────────┘
                                           │
                                           ▼
                                     OUTCOME ENGINE
```

---

## 3. Manual Trade Assistant

### Entrada mínima

```text
chain
contract_address
```

Opcionalmente:

```text
entry_price
position_size
entry_timestamp
user_note
```

Cuando un token se muestre en logs, CLI, dashboard o informes, el símbolo/nombre debe ir acompañado de la dirección abreviada:

- Solana: `7xK3...9abc`
- EVM/Robinhood: `0xA8...91c2`

### Flujo

```text
CA
 ↓
Identity / Chain Resolution
 ↓
Market + Liquidity
 ↓
Holder Intelligence
 ↓
Dev Reputation
 ↓
Wallet Graph
 ↓
Capital Migration Engine
 ↓
Coordination / Smart Money
 ↓
Security
 ↓
Temporal / Momentum
 ↓
ML
 ↓
Data Quality Gate
 ↓
Risk Engine
 ↓
Shared Decision Engine
```

### Respuesta objetivo

El análisis debe producir, como mínimo:

```text
decision
risk_level
confidence
data_quality
positive_evidence[]
negative_evidence[]
unknown_or_missing_evidence[]
entry_condition
entry_zone_if_supported
invalidation_condition
exit_conditions[]
take_profit_conditions[]
position_monitoring_requirements[]
```

Estados orientativos:

```text
REJECT
WATCH
CANDIDATE
READY
ENTER
```

Las zonas de entrada o salida sólo deben aparecer cuando la evidencia disponible permita justificarlas. No se deben inventar niveles por completar una plantilla.

---

## 4. Position Watch Mode

Cuando el usuario indique que ya tiene una posición, M3M3 debe iniciar seguimiento específico de esa tesis.

### Contexto de posición

```text
chain
contract_address
entry_price
entry_time
position_size
cost_basis
initial_decision_id
initial_signal_snapshot
```

### Señales a vigilar

- liquidez y profundidad
- market structure
- holder concentration
- cambios de holders relevantes
- smart-wallet entries/exits
- dev/team activity
- liquidity removal
- Wallet Graph changes
- coordinated distribution
- Capital Migration Engine
- momentum deterioration
- security changes
- model score changes
- data quality deterioration

### Estados de gestión

```text
HOLD
REDUCE
TAKE_PROFIT
EXIT
EMERGENCY_EXIT
```

Cada cambio debe almacenar **WHY**, evidencia y timestamp.

Ejemplo conceptual:

```text
REDUCE
reason:
- 2 wallets del cluster de entrada empiezan a distribuir
- buy pressure pierde continuidad
- CME detecta migración parcial hacia otro token
confidence: 0.81
```

El sistema no debe depender exclusivamente de precio/stop-loss. Las salidas pueden producirse por deterioro de la tesis on-chain.

---

## 5. Manual-to-Autonomous Handoff

Una CA entregada manualmente debe poder pasar al radar autónomo sin crear otro análisis separado.

```text
MANUAL CA
   ↓
ANALYSIS
   ↓
ADD TO RADAR
   ↓
AUTONOMOUS WATCH
   ↓
ENTRY CONDITIONS MET?
   ├── NO  → continue watching
   └── YES → Risk Gate → Paper/Execution policy
```

La identidad del token y el historial de evidencias deben mantenerse al hacer el handoff.

---

## 6. Autonomous Engine

El modo autónomo amplía el pipeline de análisis con discovery, selección, gestión de exposición y ejecución condicionada.

```text
DISCOVERY
 ↓
CHEAP FILTERS
 ↓
DATA QUALITY
 ↓
ANALYSIS PIPELINE
 ↓
SHARED DECISION ENGINE
 ↓
AUTONOMOUS POLICY
 ↓
PAPER / LIVE EXECUTION
 ↓
POSITION WATCH
 ↓
EXIT
 ↓
OUTCOME / REPLAY
```

### Estados operativos

```text
OBSERVE
WATCH
CANDIDATE
READY
ENTERED
HOLD
REDUCE
TAKE_PROFIT
EXIT
BLOCKED
```

Las transiciones deben ser explícitas, reproducibles y persistidas.

---

## 7. Shared Decision Engine

Este componente es el núcleo común entre manual y autónomo.

Entradas previstas:

```text
Data Quality
Market / Liquidity
Token Intelligence
Holder Intelligence
Wallet Intelligence
Wallet Graph
Dev Reputation
Capital Migration
Coordination
Security
Temporal / Momentum
ML Predictions
Current Position State
Risk Policy
```

Salida conceptual:

```text
Decision
├── action
├── confidence
├── risk_level
├── data_quality
├── score_components
├── positive_evidence[]
├── negative_evidence[]
├── blockers[]
├── unknowns[]
├── entry_conditions[]
├── invalidation_conditions[]
├── exit_conditions[]
├── model_versions
├── rule_versions
└── evidence_ids[]
```

### Regla fundamental

```text
same evidence + same versions + same policy
                    ↓
              same base decision
```

El modo manual y el autónomo no pueden desarrollar cerebros distintos.

---

## 8. Data Quality Gate

El Decision Engine debe consumir el nuevo contrato de datos versionado.

Estados:

```text
ACCEPT
DEGRADED
REJECT
```

Principios:

- UNKNOWN no equivale a cero.
- NOT_APPLICABLE no equivale a UNKNOWN.
- INVALID no puede tratarse como dato normal.
- La confianza debe degradarse cuando la evidencia relevante no esté disponible.
- Una observación REJECT no debe alimentar una decisión de alta confianza.

La calidad de datos debe formar parte de la explicación de la decisión.

---

## 9. Autonomous Safety Policy

Antes de permitir una entrada autónoma, una política separada del modelo debe aplicar límites duros.

```text
max_position_size
max_position_pct
max_total_exposure
max_open_positions
max_loss_per_trade
max_daily_loss
max_consecutive_losses
min_liquidity
max_slippage
min_data_quality
min_decision_confidence
allowed_chains
allowed_market_cap_range
cooldown_after_loss
cooldown_after_emergency_exit
emergency_stop
manual_kill_switch
```

### Principio

```text
MODEL / SIGNAL
      ↓
DECISION
      ↓
AUTONOMOUS SAFETY POLICY
      ↓
EXECUTION
```

El modelo no puede modificar o saltarse los hard limits.

---

## 10. Paper-first progression

El camino a autonomía live debe ser gradual:

```text
SHADOW DATA
 ↓
REPLAY / BACKTEST
 ↓
MANUAL DECISION ASSISTANT
 ↓
PAPER POSITION WATCH
 ↓
AUTONOMOUS PAPER
 ↓
CONTROLLED LIVE
 ↓
BROADER LIVE ONLY AFTER VALIDATION
```

No habilitar ejecución autónoma live hasta disponer de:

- datos servibles y versionados
- Decision Engine reproducible
- Risk/Safety Policy validada
- deterministic replay
- evaluación out-of-sample
- paper trading suficiente
- persistencia de decisiones y outcomes
- emergency stop probado

---

## 11. Explainability y Decision Journal

Toda decisión manual o autónoma debe poder reconstruirse.

Persistir:

```text
decision_id
token_id
position_id optional
timestamp
mode: MANUAL | AUTONOMOUS | PAPER
input_observation_ids[]
data_quality
feature_contract_hash
model_bundle_ids[]
ruleset_version
risk_policy_version
action
confidence
positive_evidence[]
negative_evidence[]
blockers[]
unknowns[]
WHY
```

Esto alimentará:

- deterministic replay
- missed-opportunity analysis
- strategy evaluation
- outcome attribution
- dashboard Activity Log
- mejora posterior de reglas/modelos

---

## 12. Integración con el Command Center

El dashboard debe permitir operar ambos modos.

### Manual

- campo CA / chain
- Analyze
- Add to Radar
- Mark Position Entered
- entry/position context
- decisión actual + WHY
- timeline de cambios

### Autonomous

- estado global ON/OFF/PAPER
- emergency stop
- candidatos activos
- posiciones
- decisiones recientes
- rechazos y motivos
- exposición y límites
- PnL / drawdown
- health/data quality

Un mismo token debe mantener una única ficha y timeline aunque haya entrado inicialmente por modo manual.

---

## 13. Relación con M3M3 Intelligence

Este bloque no reemplaza los motores ya definidos. Es la capa que los convierte en acciones y asistencia útil.

```text
Holder Intelligence ─┐
Wallet Intelligence ─┤
Wallet Graph ─────────┤
Dev Reputation ──────┤
CME ─────────────────┤
Coordination ─────────┤
ML / Temporal ────────┤
Security ─────────────┤
Market ───────────────┘
          │
          ▼
 SHARED DECISION ENGINE
          │
    ┌─────┴─────┐
    ▼           ▼
 MANUAL      AUTONOMOUS
```

---

## 14. Estado actual

> **Sustituido (2026-11-01):** las fases, los requisitos para avanzar y el orden de trabajo los define [`docs/VISION_AND_ROADMAP.md`](../VISION_AND_ROADMAP.md). Esta sección se conserva como contexto histórico.

| Componente | Estado |
|---|---|
| Manual Trade Assistant | 🟢 Requisito arquitectónico definido |
| CA analysis contract | 🟡 Por implementar |
| Position Watch Mode | 🟢 Requisito arquitectónico definido |
| Shared Decision Engine | 🟡 Diseño conceptual |
| Manual-to-Autonomous handoff | 🟢 Requisito arquitectónico definido |
| Autonomous Engine | 🟢 Arquitectura objetivo definida |
| Autonomous Safety Policy | 🟡 Diseño conceptual |
| Autonomous Paper Mode | 🟡 Por implementar |
| Live autonomous execution | 🔴 Bloqueado hasta validación |
| Decision Journal | 🟡 Parcial / por consolidar |
| Command Center integration | 🟡 Arquitectura objetivo |

---

## 15. Prioridad de implementación

> **Sustituido (2026-11-01):** las fases, los requisitos para avanzar y el orden de trabajo los define [`docs/VISION_AND_ROADMAP.md`](../VISION_AND_ROADMAP.md). Esta sección se conserva como contexto histórico.

Este bloque no debe interrumpir la campaña de datos v1 ni el saneamiento del pipeline ML.

Orden recomendado:

1. estabilizar `NormalizedObservation v1` y nueva campaña de datos
2. reconstruir dataset / labels / modelos bajo train-serving parity
3. consolidar Risk + Signal en Shared Decision Engine
4. implementar Manual CA Analysis
5. implementar Position Watch Mode
6. persistir Decision Journal
7. Paper Trading
8. Autonomous Paper Engine
9. evaluar Controlled Live

La autonomía es una consecuencia de un sistema reproducible, no un atajo alrededor de él.
