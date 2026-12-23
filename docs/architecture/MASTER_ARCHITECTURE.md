# M3M3 Trencher
## Master Architecture & Project Status

> **HISTORICAL DESIGN RECORD (2026-11-11).** Written in September 2026 and not updated since §62 (2026-09-22): it does not describe the V6.x decision pipeline, the calibration campaign or the dashboard that exist today. Its status tables (§2, §45) are obsolete and its priorities P0–P5 (§41) are superseded by [`../VISION_AND_ROADMAP.md`](../VISION_AND_ROADMAP.md). Use it only as a catalogue of target-design ideas.
>
> **Navigation note (2026-10-25):** this is a long-lived target/design record and contains historical status tables. For current operational status use [`../CURRENT_STATE.md`](../CURRENT_STATE.md); for current document navigation use [`README.md`](./README.md). The product/client canon is in [`../product/`](../product/README.md).

> Documento maestro para mantener la estructura objetivo, las ideas incorporadas de proyectos externos y el estado actual de desarrollo.
> Estado: **Arquitectura / investigación. No iniciar implementación masiva hasta cerrar diseño de datos y pipelines.**

---

## 1. Objetivo del proyecto

M3M3 Trencher será una plataforma de **market intelligence y trading research on-chain**, inicialmente orientada a memecoins y diseñada para poder trabajar con varias cadenas.

Objetivo principal:

**observar → reconstruir → relacionar → puntuar → detectar patrones → validar históricamente → generar señales → gestionar riesgo → paper trade → eventualmente ejecutar.**

La filosofía del proyecto es que la IA no sustituya a los motores deterministas. Los datos on-chain deben convertirse primero en eventos y features reproducibles. La IA actuará principalmente como capa de interpretación, investigación y apoyo a decisiones.

---

# 2. Estado global

> **Obsoleto (septiembre de 2026).** No refleja el código actual; ver `docs/CURRENT_STATE.md`.

| Área | Estado | Prioridad |
|---|---|---|
| Concepto general | 🟢 Definido | Alta |
| Arquitectura conceptual | 🟢 Bastante definida | Alta |
| Event ingestion | 🟡 Por diseñar | Crítica |
| Raw event store | 🟡 Por diseñar | Crítica |
| Event normalization | 🟡 Por diseñar | Crítica |
| Position engine | 🟡 Diseño conceptual | Alta |
| Token Intelligence | 🟡 Diseño conceptual | Alta |
| Wallet Intelligence | 🟡 Diseño conceptual | Alta |
| Manual Wallet Analysis | 🟢 Requisito arquitectónico | Alta |
| Manual Bubble Map / Graph View | 🟢 Requisito arquitectónico | Media |
| Wallet Graph | 🟢 Concepto definido | Crítica |
| Dev Reputation | 🟢 Concepto definido | Alta |
| Capital Migration Engine | 🟢 Concepto definido | Crítica |
| Coordination Engine | 🟢 Concepto definido | Alta |
| Outcome Engine | 🟢 Concepto definido | Crítica |
| Signal Engine | 🟡 Diseño conceptual | Alta |
| Risk Engine | 🟡 Diseño conceptual | Alta |
| Paper Trading | 🟡 Previsto | Alta |
| Execution | 🔴 No empezar todavía | Baja inicialmente |
| AI/LLM layer | 🟡 Previsto | Media |
| Backtesting | 🟡 Previsto | Crítica |
| Frontend/dashboard | 🔴 No empezar todavía | Media |
| Dataset histórico | 🟡 En investigación | Crítica |
| Dev/Wallet historical graph | 🟢 Requisito arquitectónico | Crítica |

---

# 3. Arquitectura objetivo

```text
                         M3M3 TRENCHER
                              │
                ┌─────────────┴─────────────┐
                │                           │
          DATA SOURCES                 EXTERNAL DATA
                │                           │
       Solana / EVM / RPC             DEX / APIs / Social
                │                           │
                └─────────────┬─────────────┘
                              │
                       01 DATA INGESTION
                              │
                              ▼
                       02 RAW EVENT STORE
                              │
                              ▼
                     03 EVENT NORMALIZER
                              │
                ┌─────────────┼─────────────┐
                │             │             │
                ▼             ▼             ▼
             TRADES        TOKENS        WALLETS
                │             │             │
                └─────────────┼─────────────┘
                              ▼
                       04 POSITION ENGINE
                              │
          ┌───────────────────┼───────────────────┐
          │                   │                   │
          ▼                   ▼                   ▼
   05 TOKEN INTEL       06 WALLET INTEL      07 WALLET GRAPH
          │                   │                   │
          │                   ▼                   │
          │             08 DEV REPUTATION         │
          │                   │                   │
          └───────────────────┼───────────────────┘
                              │
                    09 CAPITAL MIGRATION
                              │
                    10 COORDINATION ENGINE
                              │
                    11 OUTCOME ENGINE
                              │
                              ▼
                       12 SIGNAL ENGINE
                              │
                              ▼
                        13 RISK ENGINE
                              │
                   ┌──────────┴──────────┐
                   ▼                     ▼
             14 PAPER ENGINE       15 EXECUTION
                   │
                   ▼
             16 AI / RESEARCH
                   │
                   ▼
              BACKTESTING
                   │
                   ▼
              FEEDBACK LOOP
```

---

# 4. Principios arquitectónicos

## 4.1 Raw first

Los eventos originales deben conservarse.

```text
RAW EVENT
   ↓
NORMALIZED EVENT
   ↓
DERIVED FEATURES
   ↓
SIGNAL
```

Nunca depender exclusivamente de datos ya agregados.

## 4.2 Deterministic first

Primero:

- blockchain
- eventos
- posiciones
- PnL
- liquidez
- holders
- relaciones
- métricas

Después:

- scoring
- modelos
- LLM

## 4.3 No look-ahead bias

Toda señal debe poder reconstruirse utilizando únicamente la información disponible en el instante de decisión.

## 4.4 Everything replayable

Para cada señal debemos poder contestar:

- qué sabía M3M3
- cuándo lo sabía
- qué datos utilizó
- qué features calculó
- qué reglas se activaron
- qué versión del modelo utilizó
- qué decisión produjo
- qué ocurrió después

## 4.5 Observed ≠ Confirmed ≠ Finalized

Los eventos deben tener estado de confirmación:

```text
OBSERVED
SOFT_CONFIRMED
CONFIRMED
FINALIZED
```

---

# 5. Módulo 01 — Data Ingestion

### Objetivo

Recoger actividad on-chain y fuentes externas.

### Fuentes previstas

- RPC
- WebSocket
- indexers
- DEX APIs
- explorers
- market data
- metadata
- social/narrative data

### Pipeline

```text
BLOCK / EVENT
      ↓
CHEAP FILTER
      ↓
EXPENSIVE DECODER
      ↓
ENRICHMENT
      ↓
RAW STORE
```

### Idea adoptada

Aplicar filtros baratos antes de operaciones costosas como decodificación profunda o recuperación de sender.

### Estado

🟡 Diseño pendiente.

---

# 6. Módulo 02 — Raw Event Store

Debe conservar los datos originales antes de transformarlos.

### TradeEvent conceptual

```text
event_id
timestamp
chain
block_number
tx_hash
log_index
wallet
token
pool
dex
side
token_amount
quote_amount
price
usd_value
market_cap
liquidity
source
confirmation_status
confidence
raw_payload
```

### Objetivo

Poder reconstruir cualquier estado histórico.

### Estado

🟡 Pendiente de definir almacenamiento.

---

# 7. Módulo 03 — Event Normalizer

Convierte distintas fuentes/cadenas en un formato canónico.

```text
RAW SOURCE
   ↓
PARSER
   ↓
NORMALIZER
   ↓
CANONICAL EVENT
```

Debe ocultar diferencias entre:

- Solana
- EVM
- DEX
- launchpads
- proveedores de datos

### Estado

🟡 Pendiente.

---

# 8. Módulo 04 — Trade & Position Engine

## Fill

Cada BUY/SELL es un fill.

## Position

Varios fills se agrupan en una posición.

```text
Position
├── entry_fills[]
├── exit_fills[]
├── cost_basis
├── proceeds
├── realized_pnl
├── unrealized_pnl
├── roi
├── duration
├── max_runup
├── max_drawdown
├── entry_mcap
├── exit_mcap
└── outcome
```

### Métricas

- realized PnL
- unrealized PnL
- ROI
- holding time
- run-up
- drawdown
- average entry
- average exit

### Estado

🟡 Diseño conceptual.

---

# 9. Módulo 05 — Token Intelligence

Cada token tendrá un perfil histórico.

```text
Token
├── identity
├── deployment
├── pools
├── liquidity
├── holders
├── trades
├── price history
├── smart money
├── security
├── deployer
├── related wallets
├── capital flows
├── narrative
├── historical outcome
└── risk
```

## Señales previstas

- fresh token
- fresh pool
- first buyer
- first smart buyer
- liquidity growth
- liquidity collapse
- holder growth
- concentration
- momentum
- sellability
- copycat
- honeypot
- empty pool

### Estado

🟡 Diseño conceptual.

---

# 10. Módulo 06 — Wallet Intelligence

La wallet no será simplemente una dirección.

```text
Wallet
├── address
├── chain
├── first_seen
├── last_seen
├── funding_sources
├── known_handles
├── traded_tokens
├── created_tokens
├── positions
├── performance
├── fingerprint
├── related_wallets
├── clusters
└── reputation
```

## Métricas

- win rate
- loss rate
- average ROI
- median ROI
- profit factor
- median hold
- max drawdown
- early entry rate
- rug exposure
- survival rate
- consistency
- lead alpha

### Estado

🟡 Diseño conceptual.

---

# 11. Módulo 07 — Wallet Graph

## Objetivo

Construir relaciones entre wallets.

### Relaciones

```text
FUNDED_BY
SAME_FUNDER
SAME_SOURCE
CO_TRADES
SYNCED_BUY
SYNCED_SELL
COPYCAT
SAME_DEV
SAME_CLUSTER
CAPITAL_FLOW
TEMPORAL_CORRELATION
SHARED_TOKEN_HISTORY
```

Cada relación debe tener:

```text
strength
confidence
evidence_count
first_seen
last_seen
```

### Ejemplo

```text
Wallet A ──SYNCED_BUY──> Wallet B
Wallet A ──SAME_FUNDER─> Wallet C
Wallet B ──CO_TRADES───> Wallet C
```

### Estado

🟢 Arquitecturalmente definido. Falta implementación.

---

# 12. Módulo 08 — Dev Reputation Engine

## Objetivo

Conservar la historia de creadores/devs y wallets relacionadas.

### Outcomes

```text
RUG
DEAD
FAILED
SURVIVED
SUCCESS
UNKNOWN
```

### Dev profile

```text
tokens_created
rugs
dead
failed
survived
successful
unknown
rug_rate
failure_rate
survival_rate
success_rate
median_ath
median_lifetime
avg_initial_liquidity
avg_dev_hold
historical_return
```

### Importante

El score debe incluir **sample size / confidence**.

Dos trades no deben pesar igual que cientos.

### Estado

🟢 Requisito arquitectónico. Pendiente de implementación.

---

# 13. Módulo 09 — Capital Migration Engine (CME)

## Objetivo

Detectar migraciones de capital entre tokens mediante movimientos coordinados de wallets.

### Patrón

```text
TOKEN A
   ↓
wallets sell
   ↓
capital released
   ↓
short time window
   ↓
same wallets buy
   ↓
TOKEN B
```

### Features

- source token
- destination token
- wallet overlap
- time delta
- capital amount
- transaction count
- cluster overlap
- repeated historical migrations
- confidence

### Ejemplo

```text
CAPITAL MIGRATION

A → B

Wallet overlap: 83%
Time window: 42s
Capital: $125K
Confidence: 96%
```

### Estado

🟢 Concepto definido. Pendiente de diseño técnico.

---

# 14. Módulo 10 — Coordination Engine

Detecta actividad coordinada.

## Tipos

- synced buys
- synced sells
- KOL coordination
- cluster activity
- identical/similar sizing
- temporal correlation
- repeated coordination

### Features

```text
time_delta
size_similarity
price_similarity
funding_similarity
previous_coactivity
sell_similarity
```

### Output

```text
COORDINATION SCORE
CONFIDENCE
EVIDENCE
```

### Importante

Coordinación no significa automáticamente señal positiva.

Puede representar:

- acumulación inteligente
- insiders
- bots
- bundle
- salida coordinada

### Estado

🟢 Concepto definido.

---

# 15. Módulo 11 — Outcome Engine

Este módulo cierra el ciclo.

Cada token/posición termina clasificándose.

```text
RUG
DEAD
FAILED
SURVIVED
SUCCESS
UNKNOWN
```

## Objetivo

Convertir resultados históricos en datos de aprendizaje.

```text
SIGNAL
 ↓
TRADE
 ↓
OUTCOME
 ↓
EVALUATION
 ↓
FEATURE PERFORMANCE
 ↓
MODEL/RULE PERFORMANCE
```

### Estado

🟡 Diseño pendiente.

---

# 16. Módulo 12 — Signal Engine

No será una única señal.

Debe combinar múltiples motores.

```text
Token Intelligence
Wallet Intelligence
Wallet Graph
Dev Reputation
Capital Migration
Coordination
Market Structure
Security
Momentum
Historical Patterns
        ↓
   SIGNAL ENGINE
```

## Ejemplo de score

```text
SIGNAL 87/100

+21 Smart wallet accumulation
+18 Capital migration
+14 Dev reputation
+12 Early entry
+10 Liquidity
+8 Organic holders
-6 Concentration
-4 Copycat risk
-6 Sellability risk
```

## Explainability

Toda señal debe almacenar:

- score
- factores positivos
- factores negativos
- evidencia
- timestamps
- modelo/reglas
- versión

### Estado

🟡 Diseño conceptual.

---

# 17. Módulo 13 — Risk Engine

Nunca:

```text
SIGNAL → EXECUTE
```

Siempre:

```text
SIGNAL
   ↓
RISK GATE
   ↓
EXECUTION
```

### Controles

- maximum order
- maximum daily loss
- max open positions
- cooldown
- minimum liquidity
- minimum quote
- slippage
- stop loss
- take profit
- trailing stop
- max hold
- emergency pause

### Smart risk

Puede reaccionar a:

- dev selling
- liquidity collapse
- smart-wallet exits
- capital migration
- coordination deterioration
- score deterioration

### Estado

🟡 Diseño conceptual.

---

# 18. Módulo 14 — Paper Engine

Debe existir antes del live trading.

```text
SIGNAL
 ↓
PAPER POSITION
 ↓
SIMULATED ENTRY
 ↓
MARKET EVOLUTION
 ↓
SIMULATED EXIT
 ↓
P&L
 ↓
OUTCOME
```

Permite evaluar estrategias sin dinero real.

### Estado

🟡 Previsto.

---

# 19. Módulo 15 — Execution Engine

> **Sustituido (2026-11-01):** las fases, los requisitos para avanzar y el orden de trabajo los define [`docs/VISION_AND_ROADMAP.md`](../VISION_AND_ROADMAP.md). Esta sección se conserva como contexto histórico.

### Estado

🔴 NO PRIORITARIO.

No iniciar hasta que:

1. ingestion sea fiable
2. position engine esté validado
3. signals estén backtesteados
4. risk engine esté validado
5. paper trading demuestre comportamiento razonable

---

# 20. Módulo 16 — AI / Research Engine

La IA tendrá acceso a features y contexto, no sustituirá el ledger on-chain.

## Usos

- análisis narrativo
- análisis de web
- análisis social
- investigación
- explicación de señales
- comparación de patrones
- generación de hipótesis
- análisis post-mortem

## Arquitectura

```text
ON-CHAIN DATA
      ↓
DETERMINISTIC FEATURES
      ↓
SCORING / RISK
      ↓
LLM
```

### Estado

🟡 Previsto.

---

# 21. Backtesting

Elemento crítico.

Cada señal histórica debe poder simularse con la información que existía en aquel momento.

## Requisitos

- timestamp exacto
- snapshot de features
- snapshot de wallet graph
- snapshot de dev reputation
- snapshot de market state
- señal
- decisión
- resultado posterior

## Evitar

```text
future information
look-ahead bias
survivorship bias
data leakage
```

### Estado

🟡 Pendiente de diseño.

---

# 22. Feedback Loop

El sistema debe aprender qué señales funcionan.

```text
SIGNAL
   ↓
POSITION
   ↓
OUTCOME
   ↓
WAS SIGNAL CORRECT?
   ↓
FEATURE ANALYSIS
   ↓
RULE/MODEL PERFORMANCE
   ↓
NEXT ITERATION
```

No significa necesariamente entrenamiento automático.

Primero significa **medición objetiva de qué funciona y qué no**.

---

# 23. Ideas extraídas de RH Trenches / Hoodwatch

## ADOPT

- Live Tape
- Closed Trades
- Trader performance
- First Buyer
- Fresh Pools
- Tokens Being Bought
- Followed Wallets
- Run-up tracking
- Sellability/honeypot checks
- Empty Pool detection
- Copycat detection
- Wallet monitoring

## IMPROVE

- Trader ranking → Wallet Intelligence
- Who Followed Who → Wallet Graph
- Bad Deployer → Dev Reputation
- Synced Buys → Coordination Engine
- Token page → Token Intelligence
- First Buyer → First Smart Buyer / First Organic Buyer
- Run-up → forward-return curves
- Copycat → Token Similarity Engine

## NO COPIAR DIRECTAMENTE

- simple copy trading
- "wallet profitable = good wallet"
- black-box LLM scoring
- signal without explainability
- direct signal → execution

---

# 24. Ideas extraídas de otros repositorios investigados

Se han identificado conceptos útiles:

### Streaming / ingestion

- cheap prefilter antes de operaciones costosas
- recuperación/confirmación del sender
- separación de eventos observados y finalizados

### Trading bot architecture

- market data
- strategy
- risk
- position
- paper/live separation
- persistent event storage
- declarative rules
- global pause
- cooldown
- slippage controls

### Wallet intelligence

- wallet discovery
- profit hunters
- first touch
- KOL coordination
- copy signals
- paper positions

Estas ideas se incorporan como referencias, no como código a copiar.

---

# 25. Data Model conceptual

Entidades principales:

```text
Chain
Block
Transaction
Event
Wallet
WalletRelationship
WalletCluster
Token
TokenDeployment
Pool
Trade
Position
Fill
Dev
DevToken
TokenOutcome
CapitalMigration
CoordinationEvent
Signal
SignalEvidence
RiskDecision
PaperPosition
Execution
ModelVersion
FeatureSnapshot
```

---

# 26. Grafo conceptual

```text
                         DEV
                          │
                    CREATED_TOKEN
                          │
                          ▼
                        TOKEN
                     /    │    \
                    /     │     \
                POOL    TRADES   HOLDERS
                 │        │
                 │        ▼
                 │      WALLET
                 │     /  │  \
                 │    /   │   \
                 │ FUNDS  │   CO_TRADES
                 │  /     │      \
                 ▼ ▼      ▼       ▼
               WALLET ←→ WALLET ←→ CLUSTER
                  │
                  │
            CAPITAL FLOW
                  │
                  ▼
                TOKEN
```

---

# 27. Wallet Fingerprint

Cada wallet puede recibir un perfil comportamental:

```text
ENTRY BEHAVIOR
EXIT BEHAVIOR
HOLDING TIME
POSITION SIZE
DCA BEHAVIOR
REACTION LATENCY
COPY BEHAVIOR
FUNDING PATTERN
TOKEN SELECTION
DEV INTERACTION
CAPITAL MIGRATION
CLUSTER RELATIONSHIPS
```

Esto no debe ser una etiqueta subjetiva. Debe derivarse de métricas observables.

---

# 28. Wallet Score vs Confidence

Separar:

```text
QUALITY SCORE
```

de:

```text
CONFIDENCE SCORE
```

Ejemplo:

```text
Wallet A
Quality: 91
Confidence: 38

Wallet B
Quality: 84
Confidence: 94
```

La primera puede tener resultados excelentes con poca muestra.

La segunda tiene evidencia mucho más sólida.

---

# 29. Token Intelligence Score

El score final podría combinar:

```text
Market Structure
Liquidity
Holder Quality
Smart Money
Wallet Graph
Dev Reputation
Capital Migration
Coordination
Security
Momentum
Historical Pattern
Narrative
```

Pero los componentes deben mantenerse independientes para poder auditar el resultado.

---

# 30. Identidad de tokens y wallets

En logs, interfaces y salidas:

### Solana

```text
7xK3...91c2
```

### EVM

```text
0xA8...91c2
```

El símbolo/nombre nunca debe aparecer sin una dirección abreviada cuando exista riesgo de ambigüedad.

---

# 31. Prioridad de implementación

> **Sustituido (2026-11-01):** las fases, los requisitos para avanzar y el orden de trabajo los define [`docs/VISION_AND_ROADMAP.md`](../VISION_AND_ROADMAP.md). Las prioridades P0–P5 de esta sección y de la §41 se conserva como contexto histórico.

## P0 — Fundación

1. Chain abstraction
2. Raw Event Store
3. Event Normalizer
4. Trade detection
5. Wallet/Token entities
6. Position Engine
7. Historical event replay

## P1 — Inteligencia básica

8. Token Intelligence
9. Wallet Intelligence
10. Outcome Engine
11. Dev Reputation
12. Wallet Graph

## P2 — Inteligencia avanzada

13. Coordination Engine
14. Capital Migration Engine
15. Wallet Fingerprint
16. Token Similarity
17. Lead Alpha
18. Historical pattern engine

## P3 — Decisión

19. Signal Engine
20. Explainability
21. Risk Engine
22. Paper Engine
23. Backtesting

## P4 — IA

24. AI Research
25. Narrative analysis
26. LLM-assisted investigation
27. Model evaluation

## P5 — Live

28. Execution Engine
29. Live risk controls
30. Production monitoring

---

# 32. Lo que NO debemos hacer todavía

❌ Empezar por el dashboard.

❌ Empezar por el LLM.

❌ Empezar por copy trading.

❌ Empezar por ejecución real.

❌ Diseñar scores antes de tener datos históricos.

❌ Guardar únicamente datos agregados.

❌ Mezclar raw events con features.

❌ Permitir look-ahead bias.

---

# 33. Próximo hito real

Antes de escribir el núcleo definitivo debemos producir:

## M3M3 Data Contract v1

Definir exactamente:

```text
EVENT
TRADE
FILL
POSITION
TOKEN
POOL
WALLET
DEV
RELATIONSHIP
CLUSTER
OUTCOME
CAPITAL MIGRATION
COORDINATION
SIGNAL
EVIDENCE
```

Para cada entidad:

- campos
- tipos
- claves
- índices
- relaciones
- timestamps
- estados
- procedencia
- confidence
- lifecycle

Después:

## M3M3 Event Pipeline v1

```text
SOURCE
 ↓
INGEST
 ↓
RAW
 ↓
NORMALIZE
 ↓
STORE
 ↓
DERIVE
 ↓
GRAPH
 ↓
INTELLIGENCE
```

Y solo después empezar la implementación.

---

# 34. Referencias arquitectónicas

### RH Trenches

https://rhtrenches.com/

Ideas principales:
- Live Tape
- Closed Trades
- Traders
- Tokens Being Bought
- Who Followed Who
- Fresh Pools

### Hoodwatch

https://hoodwatch.dev/

Ideas principales:
- deterministic tape
- first buyer
- lead alpha
- synced buys
- copycat
- honeypot
- bad deployer
- empty pool
- token intelligence

### Chainstack Robinhood Chain examples

https://github.com/chainstacklabs/robinhood-chain-sequencer-feed

Ideas principales:
- streaming
- filtering before expensive processing
- sender attribution
- confirmation concerns

### Robinhood trading bot ecosystem

https://github.com/nirholas/robinhood-trading-bot

Ideas principales:
- rules
- paper trading
- risk
- position management
- persistence
- separation of signal/risk/execution

---

# 35. Estado actual resumido

```text
                    M3M3 TRENCHER

DATA FOUNDATION       ███░░  Conceptual
TRADE ENGINE          ██░░░  Conceptual
TOKEN INTELLIGENCE    ██░░░  Conceptual
WALLET INTELLIGENCE   ███░░  Strong concept
WALLET GRAPH          ████░  Architecture defined
DEV REPUTATION        ████░  Architecture defined
CAPITAL MIGRATION     ████░  Architecture defined
COORDINATION          ███░░  Architecture defined
OUTCOME ENGINE        ██░░░  Conceptual
SIGNAL ENGINE         ██░░░  Conceptual
RISK ENGINE           ██░░░  Conceptual
PAPER TRADING         ██░░░  Planned
BACKTESTING           ██░░░  Planned
AI                    █░░░░  Later
EXECUTION             ░░░░░  Deliberately deferred
UI                    ░░░░░  Deliberately deferred
```

## Current project phase

**ARCHITECTURE + RESEARCH**

### Current objective

No construir rápido.

**Construir correctamente el modelo de datos y el event pipeline que permitan que todo lo demás sea posible.**

---

## Decisión arquitectónica principal

> **M3M3 Trencher no será un simple copy-trading bot.**

Será un sistema de inteligencia de mercado que reconstruye actividad on-chain, entiende wallets, tokens, devs, clusters y migraciones de capital, mide sus resultados históricos y convierte esa información en señales auditables y backtesteables.

RH Trenches nos sirve como referencia para la observabilidad.

M3M3 añade memoria histórica, relaciones, reputación, capital flow, outcomes, riesgo y aprendizaje cuantitativo.

---

**Documento: M3M3 Trencher — Master Architecture & Project Status**
**Versión: v1.2**
**Última actualización: septiembre de 2026**

# 36. Capacidades incorporadas del ecosistema Fomo / wallet intelligence

> Esta sección incorpora capacidades detectadas en el ecosistema de herramientas mencionado en el análisis de Fomo. Se incorporan como **requisitos funcionales y arquitectónicos**, no como dependencias ni como código a copiar.

## 36.1 Address / Identity Resolver

M3M3 debe poder resolver y presentar identidades de forma consistente:

```text
address
    ↓
chain detection
    ↓
wallet identity
    ├── known handles
    ├── known profiles
    ├── labels
    ├── aliases
    └── linked wallets
```

Capacidades:

- mostrar direcciones completas cuando sea necesario
- abreviar direcciones en UI/logs según la convención M3M3
- detectar cadena
- asociar aliases/handles
- conservar procedencia y evidencia de cada asociación
- diferenciar `OBSERVED`, `INFERRED` y `CONFIRMED`

Nueva entidad conceptual:

```text
IdentityLink
├── entity_a
├── entity_b
├── relationship_type
├── confidence
├── evidence[]
├── source
├── first_seen
└── last_seen
```

---

## 36.2 Token Risk / Pre-Trade Guard

Token Intelligence debe incorporar una capa de **Token Risk Assessment** independiente del Signal Engine.

```text
TOKEN
  ↓
SECURITY / MARKET CHECKS
  ↓
TOKEN RISK PROFILE
  ↓
RISK FLAGS
```

Checks previstos:

- sellability
- honeypot / sell restriction
- liquidity
- empty pool
- holder concentration
- suspicious deployment
- copycat similarity
- deployer history
- abnormal holder structure
- liquidity collapse risk
- unusual trading behavior

Importante:

```text
RISK SCORE ≠ SIGNAL SCORE
```

Un token puede tener una señal interesante y, simultáneamente, un riesgo inaceptable.

---

## 36.3 Wallet Discovery / Identity Graph

Wallet Intelligence y Wallet Graph deben poder incorporar relaciones descubiertas desde:

- funding sources
- common source wallets
- known handles
- public profiles
- shared token history
- synchronized activity
- repeated behavioral patterns

No se debe asumir identidad por una única coincidencia.

Toda asociación debe conservar:

```text
relationship
confidence
evidence_count
evidence[]
first_seen
last_seen
source
```

---

## 36.4 Holder Intelligence

Token Intelligence debe añadir una vista específica de holders.

```text
TOKEN
  ↓
HOLDERS
  ↓
WALLET CLASSIFICATION
  ├── smart wallet
  ├── trader
  ├── dev
  ├── KOL
  ├── cluster
  ├── bot candidate
  └── unknown
```

Features:

- holder concentration
- top holder share
- smart-money share
- dev-related holdings
- cluster concentration
- holder growth
- holder churn
- first smart buyers
- first organic buyers
- synchronized accumulation
- synchronized distribution

---

## 36.5 Whale Monitor

Añadir un subsistema de seguimiento de wallets de alto impacto.

```text
WATCHLIST
   ↓
WALLET EVENTS
   ↓
POSITION CHANGES
   ↓
ALERTABLE EVENTS
```

Eventos:

- large buy
- large sell
- position opened
- position materially increased
- position materially reduced
- full exit
- new token exposure
- capital migration
- cluster movement

Este módulo alimenta Wallet Intelligence, Capital Migration y Signal Evidence.

---

## 36.6 Trader Performance / Reputation

Wallet Intelligence debe separar claramente:

```text
WALLET QUALITY
        +
STATISTICAL CONFIDENCE
```

Métricas adicionales:

- total trades
- profitable trades
- losing trades
- realized PnL
- ROI
- median ROI
- profit factor
- median holding time
- average position size
- early-entry rate
- exit efficiency
- lead alpha
- max run-up
- max drawdown
- rug exposure
- survival rate
- performance by market-cap bucket
- performance by token age
- performance by strategy pattern

### Lead Alpha

Medir cuánto tiempo y cuánto movimiento precede una wallet al comportamiento posterior del mercado.

Ejemplo conceptual:

```text
Wallet buys
     ↓
Δt
     ↓
Market moves
     ↓
Forward return
```

Esto permite distinguir:

```text
PROFITABLE WALLET
```

de:

```text
INFORMATIVE / LEADING WALLET
```

---

## 36.7 KOL Intelligence

Añadir una capa específica para KOLs y cuentas públicas.

```text
PUBLIC IDENTITY
      ↓
WALLET LINKS
      ↓
TOKEN EXPOSURE
      ↓
TIMING
      ↓
PERFORMANCE
```

Features:

- known KOL wallets
- first exposure
- position changes
- time between public mention and wallet activity
- historical performance after exposure
- repeated token relationships
- linked wallet confidence

Nunca convertir una asociación no confirmada en identidad definitiva.

---

## 36.8 Token Lore / Research Context

AI / Research Engine podrá enriquecer tokens con contexto externo:

```text
TOKEN
 ↓
ON-CHAIN FACTS
 ↓
EXTERNAL RESEARCH
 ↓
NARRATIVE / LORE
 ↓
RESEARCH CONTEXT
```

Debe mantenerse separada de los datos deterministas.

El contexto narrativo:

- no modifica el ledger
- no modifica directamente PnL
- no sustituye Risk Engine
- debe conservar fuentes y timestamp
- debe poder auditarse

---

## 36.9 Activity Feed / Live Tape

Añadir un **Live Tape** como salida operacional del sistema, sin convertirlo todavía en dashboard final.

```text
NORMALIZED EVENTS
      ↓
EVENT STREAM
      ↓
LIVE TAPE
```

Tipos:

- BUY
- SELL
- NEW TOKEN
- NEW POOL
- FIRST BUYER
- SMART BUY
- SMART SELL
- DEV ACTION
- WHALE ACTION
- COORDINATION EVENT
- CAPITAL MIGRATION
- RISK EVENT

El Live Tape consume eventos canónicos. No debe convertirse en otra fuente de verdad.

---

## 36.10 API / Research Access Layer

FomoScope sugiere una necesidad arquitectónica adicional: exponer los datos internos de M3M3 mediante una API estable.

```text
RAW / NORMALIZED DATA
        ↓
DOMAIN SERVICES
        ↓
READ API
        ├── wallets
        ├── tokens
        ├── trades
        ├── positions
        ├── clusters
        ├── migrations
        ├── signals
        └── outcomes
```

Objetivos:

- investigación
- backtesting
- herramientas externas
- agentes AI
- notebooks
- futuras interfaces

La API no debe ser la fuente primaria de datos.

---

# 37. Nuevos componentes arquitectónicos

Con las capacidades anteriores, la arquitectura objetivo queda ampliada:

```text
                         M3M3 TRENCHER
                                │
               ┌────────────────┼────────────────┐
               │                │                │
          ON-CHAIN DATA     EXTERNAL DATA     IDENTITY DATA
               │                │                │
               └────────────────┼────────────────┘
                                ↓
                         DATA INGESTION
                                ↓
                         RAW EVENT STORE
                                ↓
                       EVENT NORMALIZER
                                ↓
                    ┌───────────┼───────────┐
                    ↓           ↓           ↓
                 TRADES      TOKENS      WALLETS
                    │           │           │
                    └───────────┼───────────┘
                                ↓
                       POSITION ENGINE
                                │
        ┌───────────────┬───────┼────────┬──────────────┐
        ↓               ↓       ↓        ↓              ↓
 TOKEN INTEL       WALLET INTEL GRAPH  DEV REP      IDENTITY
        │               │       │        │              │
        │               ├───────┤        │              │
        │               ↓       │        │              │
        │          WHALE MONITOR│        │              │
        │                       │        │              │
        └──────────────┬────────┴────────┘              │
                       ↓                               │
              COORDINATION ENGINE                     │
                       │                               │
                       ↓                               │
             CAPITAL MIGRATION ENGINE                 │
                       │                               │
                       └──────────────┬────────────────┘
                                      ↓
                              OUTCOME ENGINE
                                      ↓
                              SIGNAL ENGINE
                                      ↓
                               RISK ENGINE
                                      ↓
                         ┌────────────┴────────────┐
                         ↓                         ↓
                   PAPER ENGINE              RESEARCH API
                         │                         │
                         ↓                         ↓
                    BACKTESTING              AI / RESEARCH
                         │
                         ↓
                    FEEDBACK LOOP
```

---

# 38. Nueva capa transversal: Evidence Engine

La arquitectura debe incorporar un **Evidence Engine** transversal.

## Objetivo

Permitir que cualquier conclusión importante pueda responder:

```text
¿QUÉ SABEMOS?
¿CUÁNDO LO SUPIMOS?
¿DE DÓNDE SALE?
¿QUÉ EVIDENCIA LO SOPORTA?
¿CON QUÉ CONFIANZA?
```

Aplicable a:

- wallet relationships
- clusters
- dev attribution
- KOL attribution
- coordination
- capital migration
- token risk
- smart-wallet classification
- signals

### Evidence

```text
Evidence
├── evidence_id
├── subject
├── claim
├── evidence_type
├── source
├── observed_at
├── created_at
├── confidence
├── strength
└── raw_reference
```

### Regla

```text
CLAIM
 ↓
EVIDENCE
 ↓
CONFIDENCE
```

Nunca:

```text
CLAIM
 ↓
FACT
```

sin evidencia suficiente.

---

# 39. Nueva entidad: Watchlist

Añadir:

```text
Watchlist
├── watchlist_id
├── owner
├── entity_type
├── entity_id
├── reason
├── priority
├── created_at
├── enabled
└── rules[]
```

Permitirá seguir:

- wallets
- clusters
- tokens
- devs
- KOLs

Y alimentar Whale Monitor, Live Tape y futuras alertas.

---

# 40. Nuevas entidades del Data Model

El Data Model conceptual pasa a incluir:

```text
Chain
Block
Transaction
Event
Wallet
WalletRelationship
WalletCluster
IdentityLink
Identity
Token
TokenDeployment
Pool
Trade
Position
Fill
Dev
DevToken
TokenOutcome
CapitalMigration
CoordinationEvent
Signal
SignalEvidence
Evidence
RiskDecision
TokenRiskProfile
WalletProfile
WalletPerformance
WhaleEvent
KOLProfile
KOLExposure
Watchlist
PaperPosition
Execution
ModelVersion
FeatureSnapshot
ResearchDocument
ResearchSource
```

---

# 41. Cambios en prioridades

> **Sustituido (2026-11-01):** las fases y el orden de trabajo los define `docs/VISION_AND_ROADMAP.md`.

> **Sustituido (2026-11-01):** las fases, los requisitos para avanzar y el orden de trabajo los define [`docs/VISION_AND_ROADMAP.md`](../VISION_AND_ROADMAP.md). Esta sección se conserva como contexto histórico.

## P0 — Fundación

Mantener:

1. Chain abstraction
2. Raw Event Store
3. Event Normalizer
4. Trade detection
5. Wallet/Token entities
6. Position Engine
7. Historical event replay

Añadir:

8. Canonical Identity / Address model
9. Evidence model
10. Provenance model

## P1 — Inteligencia básica

11. Token Intelligence
12. Wallet Intelligence
13. Outcome Engine
14. Dev Reputation
15. Wallet Graph
16. Token Risk Profile
17. Holder Intelligence
18. Wallet Performance

## P2 — Inteligencia avanzada

19. Coordination Engine
20. Capital Migration Engine
21. Wallet Fingerprint
22. Manual Analysis Bubble Map / Graph View
23. Lead Alpha
24. Historical Pattern Engine
25. Token Similarity
26. Whale Monitor
27. KOL Intelligence
28. Identity Graph enrichment

## P3 — Operación / decisión

29. Live Tape
30. Signal Engine
31. Explainability
32. Risk Engine
33. Paper Engine
34. Backtesting
35. Watchlists

## P4 — Investigación

36. Research API
37. AI Research
38. Narrative analysis
39. LLM-assisted investigation
40. Model evaluation

## P5 — Live

41. Execution Engine
42. Live risk controls
43. Production monitoring

---

# 42. Nuevas reglas arquitectónicas

### 42.1 Score ≠ Confidence

Mantener siempre separados:

```text
QUALITY / SIGNAL / RISK SCORE
```

de:

```text
CONFIDENCE
```

### 42.2 Identity ≠ Address

Una dirección es una entidad on-chain.

Una identidad es una hipótesis o asociación que puede agrupar varias direcciones.

### 42.3 Observation ≠ Interpretation

Ejemplo:

```text
OBSERVED:
Wallet A sold Token X.

INTERPRETATION:
Wallet A is migrating capital.

CONFIDENCE:
87%.
```

### 42.4 Evidence debe viajar con la señal

Una señal no debe limitarse a:

```text
SIGNAL = 87
```

Debe poder reconstruirse:

```text
SIGNAL
├── score
├── timestamp
├── feature snapshot
├── positive evidence[]
├── negative evidence[]
├── risk flags[]
├── wallet context
├── token context
├── graph context
├── model/rules version
└── confidence
```

---

# 43. Impacto en el Data Contract v1

El próximo **M3M3 Data Contract v1** debe incorporar explícitamente:

```text
IDENTITY
IDENTITY_LINK
EVIDENCE
TOKEN_RISK_PROFILE
WALLET_PROFILE
WALLET_PERFORMANCE
WHALE_EVENT
KOL_PROFILE
KOL_EXPOSURE
WATCHLIST
RESEARCH_SOURCE
```

Y todas las entidades relevantes deben soportar:

```text
timestamp
source
provenance
confidence
lifecycle
```

cuando corresponda.

---

# 44. Decisión arquitectónica derivada

Las herramientas observadas en el ecosistema Fomo confirman que M3M3 necesita tratar como **primeras clases**:

```text
WALLETS
TOKENS
IDENTITIES
RELATIONSHIPS
POSITIONS
CLUSTERS
EVIDENCE
PERFORMANCE
CAPITAL FLOWS
RISK
```

La arquitectura no debe centrarse en una pantalla de trading.

Debe centrarse en construir un **grafo temporal de actividad y evidencia**, sobre el que después se puedan ejecutar:

```text
INTELLIGENCE
    ↓
PATTERN DETECTION
    ↓
SIGNALS
    ↓
RISK
    ↓
PAPER TRADING
    ↓
BACKTESTING
    ↓
LEARNING
```

---

# 45. Estado actualizado

> **Obsoleto (septiembre de 2026).** No refleja el código actual; ver `docs/CURRENT_STATE.md`.

```text
DATA FOUNDATION       ███░░  Conceptual
TRADE ENGINE          ██░░░  Conceptual
TOKEN INTELLIGENCE    ███░░  Expanded
WALLET INTELLIGENCE   ████░  Strong concept
MANUAL ANALYSIS       ███░░  Architecture defined
MANUAL BUBBLE MAP     ██░░░  Architecture defined
WALLET GRAPH          ████░  Architecture defined
IDENTITY GRAPH        ███░░  Newly incorporated
EVIDENCE ENGINE       ███░░  Newly incorporated
DEV REPUTATION        ████░  Architecture defined
TOKEN RISK            ███░░  Newly incorporated
HOLDER INTELLIGENCE   ███░░  Newly incorporated
WHALE MONITOR         ██░░░  Newly incorporated
KOL INTELLIGENCE      ██░░░  Newly incorporated
CAPITAL MIGRATION     ████░  Architecture defined
COORDINATION          ███░░  Architecture defined
OUTCOME ENGINE        ██░░░  Conceptual
SIGNAL ENGINE         ██░░░  Conceptual
RISK ENGINE           ██░░░  Conceptual
LIVE TAPE             ██░░░  Newly incorporated
PAPER TRADING         ██░░░  Planned
BACKTESTING           ██░░░  Planned
RESEARCH API          ██░░░  Newly incorporated
AI                    █░░░░  Later
EXECUTION             ░░░░░  Deliberately deferred
UI                    ░░░░░  Deliberately deferred
```

## Current phase

**ARCHITECTURE + RESEARCH**

### Immediate next step

Cerrar:

1. **M3M3 Data Contract v1**
2. **M3M3 Evidence / Provenance Contract**
3. **M3M3 Event Pipeline v1**
4. **Wallet Graph / Identity Graph schema**
5. **Token Risk schema**
6. **Historical replay requirements**

Después de eso, comenzar la implementación de la fundación P0.


---

# 46. Manual Analysis Bubble Map / Graph View

M3M3 debe disponer de una visualización de grafo tipo **bubble map** cuando el
usuario abra un análisis manual de un token o de una wallet.

No será una fuente de verdad ni un sistema de scoring. Será una **proyección
visual derivada** de Wallet Graph, Holder Intelligence, Capital Flow y Evidence,
pensada para investigación humana rápida.

## 46.1 Modo TOKEN

Al analizar manualmente un token:

```text
                         TOKEN
                           ●
                  ┌────────┼────────┐
                  │        │        │
               HOLDER   HOLDER   HOLDER
                  ●        ●        ●
                 / \                |
                ●   ●               ●
             related             funded-by
             wallets
```

La vista debe poder representar, cuando exista evidencia:

- holders y concentración
- Top holders y tamaño relativo de posición
- dev / creator y wallets relacionadas
- funding relationships
- transferencias entre holders
- same-source / same-funder
- wallets sincronizadas
- bundler/sniper/fresh/risk tags como atributos, no como identidad
- compras y ventas relevantes
- acumulación / distribución
- clusters observados
- capital flow entre wallets
- wallets que también aparecen en otros tokens
- relaciones históricas del dev
- evidencia y confidence de cada edge

El tamaño de una burbuja podrá representar una métrica seleccionable, por
ejemplo:

```text
holding %
token amount
USD exposure
capital flow
trade count
```

La UI debe indicar explícitamente cuál está usando.

## 46.2 Modo WALLET

Al analizar manualmente una wallet, la wallet seleccionada será el nodo central:

```text
                     TOKEN A
                        ●
                        |
FUNDER ● ─────── ● WALLET ● ─────── ● TOKEN B
                 /       \
                ●         ●
          RELATED WALLET  TOKEN C
```

Debe permitir explorar:

- tokens comprados/vendidos
- posiciones/exposición conocida
- funding sources
- wallets financiadas
- transferencias directas
- co-trading y actividad sincronizada
- shared token history
- capital migrations
- related-wallet evidence
- creator/dev relationships
- KOL/identity links cuando estén respaldados
- performance context
- lineage / downstream flows
- histórico temporal de relaciones

## 46.3 Tipos de nodo

Como mínimo:

```text
WALLET
TOKEN
DEV
CLUSTER
IDENTITY
POOL
```

Un nodo visual nunca debe fusionar automáticamente dos wallets porque parezcan
relacionadas.

## 46.4 Tipos de edge

Ejemplos:

```text
TRANSFER
FUNDED_BY
SAME_FUNDER
SAME_SOURCE
CO_TRADES
SYNCED_BUY
SYNCED_SELL
CAPITAL_FLOW
SHARED_TOKEN_HISTORY
CREATED_TOKEN
RELATED_BY_EVIDENCE
```

Cada edge debe poder abrir su evidencia:

```text
relationship_type
first_seen
last_seen
evidence_count
strength
confidence
source
transactions / evidence refs
```

## 46.5 Interacción

La vista manual deberá soportar progresivamente:

- zoom / pan
- expandir nodo bajo demanda
- limitar profundidad de hops
- filtros por relación
- filtros por importe / holding %
- filtros por confidence
- ventana temporal
- ocultar polvo / relaciones irrelevantes
- selección de métrica de tamaño de burbuja
- selección de token cuando se parte de una wallet
- panel lateral de evidencia
- abrir ficha completa de token o wallet desde un nodo
- distinguir observación factual de inferencia

La carga debe ser incremental. No se debe renderizar un grafo gigantesco por
defecto.

## 46.6 Regla de evidencia

El bubble map **no crea relaciones**.

```text
CANONICAL EVENTS / HOLDER DATA / WALLET GRAPH
                    ↓
               EVIDENCE
                    ↓
             GRAPH PROJECTION
                    ↓
              BUBBLE MAP
```

Nunca:

```text
proximidad visual
      ↓
misma entidad / mismo propietario
```

La posición de las burbujas en pantalla es una decisión de layout, no evidencia.

## 46.7 Uso en análisis manual

El objetivo es que, al ejecutar en el futuro algo equivalente a:

```text
ANALYZE TOKEN 9efY...pump
```

o:

```text
ANALYZE WALLET 8mNX...QRuP
```

M3M3 pueda presentar conjuntamente:

```text
summary
metrics
risk / quality evidence
trades
holders / positions
wallet graph
capital flow
timeline
BUBBLE MAP
WHY / evidence panel
```

Así el mapa forma parte de la **Manual Analysis Workbench**, no del dashboard
general ni del motor de decisión.

## 46.8 Prioridad

Estado: **arquitectura definida, implementación posterior a los datos de
Wallet Graph / Holder Intelligence necesarios para alimentarla**.

No construir el frontend antes de que las relaciones y sus evidencias estén
persistidas de forma fiable.

---

# 46. Nota sobre referencias externas

Las capacidades incorporadas en esta sección proceden del análisis del ecosistema de herramientas mencionado en la conversación y se consideran **referencias funcionales**.

No se convierten automáticamente en dependencias de M3M3.

La regla sigue siendo:

> **estudiar capacidades → abstraer concepto → diseñar nuestro modelo → implementar de forma independiente → validar históricamente.**



---

# 47. Manual Analysis Interfaces

M3M3 debe poder utilizarse no sólo como radar autónomo, sino también como herramienta interactiva de investigación. Se definen dos entradas manuales que reutilizan el mismo núcleo determinista del sistema:

```text
MANUAL TOKEN ANALYSIS
CA + chain
    ↓
Token Intelligence
Holder Intelligence
Wallet Graph
Dev Reputation
Risk
Market Structure
Outcomes / temporal context
    ↓
descriptive research report
```

```text
MANUAL WALLET ANALYSIS
wallet + chain
    ↓
Wallet Activity
Canonical Trades
Trade Sequences
Capital Flows
Market Outcomes
Downstream Token Flow
Wallet Graph
Wallet Fingerprint
    ↓
descriptive wallet intelligence report
```

Y el tercer modo operacional seguirá siendo:

```text
AUTONOMOUS RADAR
discovery + wallet monitoring + CME + coordination
    ↓
signals / research / paper decision
```

Por tanto, M3M3 tendrá tres superficies de uso sobre el mismo core:

1. **Manual Token Analysis**
2. **Manual Wallet Analysis**
3. **Autonomous Radar**

## 47.1 Manual Wallet Intelligence

La entrada conceptual debe ser chain-agnostic:

```text
analyze_wallet(address, chain, optional_window)
```

La interfaz no debe crear un segundo motor de wallet intelligence. Debe consultar y componer los contratos y stores canónicos existentes.

Pipeline objetivo:

```text
WALLET
  ↓
activity / evidence
  ↓
canonical BUY / SELL
  ↓
trade sequences
  ↓
observed capital flow
  ↓
market outcomes
  ↓
downstream transfers
  ↓
recipient wallets
  ↓
downstream canonical SELL / BUY / re-transfer
  ↓
wallet graph + behavioral profile
  ↓
manual report
```

El informe debe poder incluir, cuando exista cobertura suficiente:

- actividad observada y profundidad histórica;
- número de BUY / SELL canónicos y tokens distintos;
- secuencias de trades y rotaciones de capital;
- acumulación / distribución observada por asset;
- outcomes posteriores a las entradas y salidas en horizontes definidos;
- MFE / MAE y threshold hits cuando existan series temporales válidas;
- direct sells;
- downstream transfers;
- downstream canonical sells;
- recipient wallets recurrentes;
- re-transferencias A → B → C;
- mixed inventory / ambiguous attribution;
- holding-time observable cuando pueda demostrarse;
- token-selection fingerprint;
- contrapartes y relaciones recurrentes;
- coverage y confidence separados de cualquier futura quality score.

## 47.2 Regla crítica de downstream behavior

Una wallet no debe describirse como holding, acumulando o teniendo “diamond hands” simplemente porque no exista SELL directo.

Ejemplo:

```text
A BUY 1,000,000 TOKEN

A direct SELL = 0
A transferred downstream = 900,000
downstream canonical SELL = 700,000
```

El análisis manual debe mostrar estas tres vistas por separado.

```text
DIRECT SELL
!=
DOWNSTREAM TRANSFER
!=
DOWNSTREAM SELL
```

Una transferencia tampoco demuestra common ownership entre wallets.

## 47.3 Market outcome y comportamiento

Manual Wallet Analysis debe reutilizar Wallet Trade Outcome Intelligence para estudiar qué hizo el mercado después de una operación observada.

Ejemplo descriptivo:

```text
BUYs evaluables: 22

5m:
+20% reached: 9
+50% reached: 4
+100% reached: 1

30m:
+20% reached: 14
+50% reached: 8
+100% reached: 3
```

Esto describe resultados posteriores del mercado, no PnL real de la wallet.

La interfaz debe respetar:

- no-lookahead;
- missing != zero;
- PENDING != INSUFFICIENT;
- market outcome != wallet PnL;
- market observation != execution price.

## 47.4 Perfil comportamental

Con suficiente muestra, la salida podrá proyectar métricas observables relacionadas con:

```text
ENTRY BEHAVIOR
EXIT BEHAVIOR
HOLDING TIME
REPEAT BUYS
PARTIAL EXITS
TOKEN SELECTION
CAPITAL ROTATION
RECIPIENT PATTERNS
DOWNSTREAM DISTRIBUTION
REACTION LATENCY
DEV / CLUSTER INTERACTION
```

Estas métricas no deben convertirse prematuramente en etiquetas subjetivas.

Un futuro Wallet Quality Score sólo podrá construirse encima de muestra suficiente y manteniendo separado:

```text
QUALITY
!=
CONFIDENCE
!=
COVERAGE
```

## 47.5 Multi-chain boundary

La interfaz superior debe ser independiente de Solana o EVM.

```text
ManualWalletAnalysis
        ↓
Canonical Wallet Intelligence Contracts
        ↓
┌──────────────────────┬──────────────────────┐
│ Solana adapters      │ EVM/Robinhood adapters
└──────────────────────┴──────────────────────┘
```

Regla obligatoria:

> **No chain-specific semantics above the chain adapter boundary.**

Solana será la primera implementación funcional completa. Robinhood/EVM debe poder incorporarse sin reescribir el análisis superior.

## 47.6 Relación con Smart Money y CME

Manual Wallet Analysis es una vista de investigación, no un copy-trading trigger.

Sus datos podrán alimentar más adelante:

```text
Wallet Performance
Wallet Fingerprint
Wallet Graph
Smart Money
Capital Migration Engine
Coordination Engine
Decision Engine
```

Pero la interfaz manual no debe afirmar que una wallet es “smart” sólo por una operación positiva o por una muestra pequeña.

## 47.7 Prioridad

Estado:

**Arquitectura definida / implementación pendiente.**

Orden previsto:

```text
Prospective Wallet Intelligence Campaign
        ↓
recopilar datos reales
        ↓
Manual Wallet Analysis
        ↓
Wallet Performance / Smart Money
        ↓
CME / Coordination
```

La implementación deberá ser principalmente una capa de consulta y composición sobre módulos ya existentes, no una nueva fuente de verdad.

---


---

## 48. Deployment, Web Dashboard & Android

La arquitectura de despliegue y clientes queda definida en:

docs/architecture/DEPLOYMENT_WEB_MOBILE.md

Decisiones aprobadas:

- Dos VMs principales: m3m3-core y m3m3-db.
- PostgreSQL en VM separada como objetivo de producción 24/7.
- SQLite se mantiene para tests, replay, desarrollo y datasets portables.
- La lógica de negocio debe depender de storage/repository contracts, no de SQL específico de PostgreSQL.
- FastAPI será la única frontera de cliente para dashboard y Android.
- Dashboard objetivo: React + Vite + TypeScript.
- Android objetivo: React Native + Expo + TypeScript.
- Acceso remoto inicial mediante VPN privada.
- Cloudflare queda como opción futura intercambiable sin cambios en el core ni recompilación del cliente.
- Los clientes sólo configuran Servidor + Usuario + Password.
- El servidor será configurable y nunca hardcodeado.
- Android almacenará sesiones/tokens mediante secure storage/Keystore; no password en texto plano.
- Android V0.1 será principalmente read-only.
- La aplicación Android tendrá comprobación de actualizaciones, descarga de APK, SHA-256, firma estable y compatibilidad de API.
- PostgreSQL y private keys nunca serán expuestos a Android, dashboard o Internet.
- El worker AI podrá permanecer externo en un equipo con GPU (Ollama).
- Orden inmediato: Prospective Wallet Intelligence → Wallet Performance Profile V1 → API V1 → Dashboard V0.1 + Android V0.1.

Regla de desacoplamiento:

> **Los clientes M3M3 sólo conocen server + auth. La red, el gateway y el despliegue pueden cambiar sin alterar la lógica cliente.**



---

## 49. Future Telegram Trading Assistant

Future optional client surface documented in:

docs/architecture/DEPLOYMENT_WEB_MOBILE.md

Concept:

- manual BUY/SELL from Telegram;
- every trade becomes a canonical Manual Trade Intent;
- M3M3 shows risk, token intelligence and market statistics before confirmation;
- no Telegram command bypasses Preflight/Risk Gate, Quote/Requote, Execution, Fill Reconciliation or Post-buy Watch;
- Telegram never stores seed phrases/private keys;
- optional future FeePolicy remains separate from trading logic;
- default FeePolicy = NONE;
- future chain-specific fee routing may use a Solana program or EVM smart contract behind the same execution interface;
- public/commercial fee activation requires separate legal/security review.

This remains a future surface. Current priorities are unchanged.


---

## 50. Headless Core / Future Tooling Contract

M3M3 must remain **headless and client-agnostic**.

Future surfaces such as Web, Android, Telegram, CLI, external AI agents or other tools must connect through canonical API/intent/event boundaries rather than introducing business logic into clients.

Canonical rule:

> **Tools generate intents and consume events. The core owns intelligence, risk, execution semantics and canonical truth.**

Target:

~~~text
Web / Android / Telegram / CLI / Future Tools
                    │
                    ▼
                 M3M3 API
                    │
             Intents / Commands
                    │
                    ▼
                 M3M3 Core
                    │
        ┌───────────┼───────────┐
        ▼           ▼           ▼
     Storage     Providers      AI
~~~

Execution-capable clients must share one pipeline:

~~~text
Intent
  ↓
Preflight / Risk Gate
  ↓
Quote / Requote
  ↓
Execution
  ↓
Fill Reconciliation
  ↓
Portfolio / Post-buy Watch
~~~

The request source may be Android, Web, Telegram, CLI or an agent. The core path remains identical.

### 50.1 Personal-first, multi-user-safe

Current product posture:

- primary use remains personal;
- a small number of trusted friends/testers may be supported;
- public SaaS, billing, public registration and enterprise administration are not current priorities;
- architecture should avoid hardcoding a single-user assumption.

Use a light user/workspace boundary only where data is private.

Global/shared examples:

- tokens;
- market observations;
- public wallet activity;
- holder intelligence;
- dev reputation;
- wallet graph evidence;
- CME / coordination evidence.

Private/workspace-scoped examples:

- watchlists;
- agents;
- risk preferences;
- AI configuration/credentials;
- execution accounts;
- positions;
- execution history;
- personal settings.

Do not duplicate market truth per user.

### 50.2 Commercial optionality

Commercialization is not a requirement and may never be used.

Architecture should simply avoid blocking optional future models such as:

- local AI;
- BYOK AI;
- optional hosted AI;
- specialized agents;
- optional execution fee.

Default state:

~~~text
commercial_mode = disabled
FeePolicy = NONE
~~~

No commercial machinery should be implemented until a real need exists.

### 50.3 Core Boundary Hardening

Current core is reusable and does not require a rewrite.

Before PostgreSQL and broad client/API expansion, schedule a bounded **Core Boundary Hardening** phase.

Primary targets:

- abstract SQLite-specific stores behind repository/storage contracts;
- keep SQLite for local tests/replay/research;
- add PostgreSQL behind equivalent contracts;
- remove direct SQLite assumptions from higher orchestration where practical;
- define canonical Intent / Command / Event contracts;
- keep user/workspace scope out of global market truth;
- preserve chain-specific behavior behind adapters;
- keep Risk independent of clients and persistence;
- build Execution around the canonical preflight → quote → execution → reconciliation path.

This is a controlled refactor, not a rewrite of Wallet Intelligence, Outcome Engine, lineage semantics, CME or Risk.

Preferred sequence:

~~~text
Prospective Wallet Intelligence
        ↓
Wallet Performance Profile V1
        ↓
Core Boundary Hardening
        ↓
API Contract V1
        ↓
Dashboard Web + Android
        ↓
PostgreSQL / VM migration
~~~

Do not interrupt active prospective collection merely to perform cosmetic architectural refactors.

Full deployment/client details remain in:

docs/architecture/DEPLOYMENT_WEB_MOBILE.md


---

## 51. AI Explanation Layer for Manual Analysis

M3M3 manual analysis will support an optional **AI Explanation Layer** for both wallets and tokens.

Purpose:

> Convert canonical indicators and evidence into a human-readable explanation without replacing deterministic truth.

Architecture:

~~~text
Wallet / Token canonical analysis
            │
            ▼
structured evidence snapshot
            │
            ▼
AI Explanation Layer
            │
            ▼
human-readable explanation
~~~

The feature is user-triggered in manual mode and may later be available from Web, Android, Telegram or CLI through the same M3M3 API.

The explanation layer should support:

- plain-language summary;
- what stands out;
- positive evidence;
- risk evidence;
- uncertainty;
- missing information;
- sample-size caveats;
- evidence references;
- optional SIMPLE / TECHNICAL / FORENSIC presentation modes;
- evidence-grounded follow-up questions.

Mandatory invariants:

- AI explains evidence; it does not create evidence.
- missing != zero.
- PENDING != INSUFFICIENT.
- market outcome != wallet PnL.
- transfer != common ownership.
- ambiguous attribution remains ambiguous.
- QUALITY != CONFIDENCE != COVERAGE.
- no-lookahead remains enforced.
- Risk Engine remains authoritative for deterministic risk gates.
- explanation must not become a shortcut to execution.
- model/provider/prompt version/evidence snapshot must be auditable.
- private model chain-of-thought is not canonical data and is not required for reproducibility.

Provider boundary:

~~~text
AI Explanation Service
   ├── Ollama local
   ├── BYOK provider
   └── optional hosted provider
~~~

Manual analysis remains fully usable with AI unavailable.

Detailed contract:

docs/architecture/AI_EXPLANATION_LAYER_V1.md


---

## 52. Full-Stack Reuse Policy

M3M3 adopts a formal **reuse before reinvention** policy for infrastructure and trading-system mechanics.

The canonical comparative blueprint is:

`docs/architecture/FULL_STACK_REUSE_BLUEPRINT_V1.md`

Supporting research:

- `docs/research/OPEN_SOURCE_TRADING_STACK_AUTOPSY_V1.md`
- `docs/research/DATA_SOURCE_COLLECTION_AUTOPSY_V1.md`
- `docs/research/EXTERNAL_PROJECT_IDEAS.md`

### 52.1 Rule

For every new subsystem:

~~~text
problem
  ↓
review mature external implementations
  ↓
extract invariants / failure lessons / reusable patterns
  ↓
compare with M3M3 contracts
  ↓
adapt smallest valuable component
  ↓
test against M3M3 evidence and replay
~~~

Do not import a large framework merely because one internal component is useful.

### 52.2 Approved external-pattern families

Patterns currently approved for adaptation include:

- FOMO Radar: batched Robinhood RPC acquisition, trade-provenance hardening, quote-asset filtering and chain-balance reconciliation;
- Stampede: distinct-wallet migration weighting, direct/clean/ambiguous transition evidence and alert-outcome journal;
- NERVE: deterministic reflexes, typed node boundaries, SENTINEL-style exit-before-entry simulation, one-send execution and read-only reconciliation;
- Hummingbot/Condor: bounded executor ownership, logical strategy portfolios, book-drift gates and deterministic mechanical execution under LLM reasoning;
- NautilusTrader: execution state machines, persistence-before-transport concepts and startup/continuous reconciliation;
- Freqtrade: lookahead-analysis and warm-up/recursive-analysis validation;
- Jesse: null-baseline significance, Monte Carlo robustness and ML calibration/feature analysis;
- AI Hedge Fund: point-in-time discipline, fail-loud infrastructure and shrink-only deterministic risk;
- CCXT: provider/stream abstractions, state-vs-event stream semantics, credentials outside model context and final-boundary write guards;
- Agent Arena: honest paper fills using depth/fees/staleness plus reproducible strategy comparison;
- Polymarket projects: WebSocket-first + REST reconciliation, anti-chase/jump controls, fill cooldown and execution lifecycle separation;
- CloddsBot: modular strategy registry, circuit-breaker families, capability separation and opportunity/execution boundaries.

### 52.3 Preserve M3M3 domain advantages

External reuse must not replace:

- canonical on-chain evidence;
- missing != zero;
- transfer != trade;
- ambiguous attribution remains ambiguous;
- QUALITY != CONFIDENCE != COVERAGE;
- prospective Wallet Intelligence;
- Holder Intelligence;
- Dev Reputation;
- Wallet Graph;
- Capital Migration Engine;
- downstream lineage;
- source provenance;
- no-lookahead.

### 52.4 Immediate parallel work while prospective collection runs

Without changing the semantics of the active campaign:

~~~text
Gecko Shadow V1
Provider Infrastructure V1
Temporal Integrity Audit V1
Wallet Performance Profile V1
Robinhood Batched Acquisition Experiment
~~~

Later promotion follows the gates defined in the Full-Stack Reuse Blueprint.



---

## 53. Provider Infrastructure V1 — IMPLEMENTED

Provider Infrastructure V1 is implemented as a new reusable boundary under:

`src/m3m3/providers/`

Canonical documentation:

`docs/architecture/PROVIDER_INFRASTRUCTURE_V1.md`

### 53.1 Implemented primitives

- `SingleFlight` concurrent request coalescing;
- `ProviderBudget` with minimum interval and rolling request window;
- `SemanticTTLCache` with FRESH / STALE / EXPIRED / UNKNOWN states;
- explicit stale-while-degraded opt-in;
- `ProviderHealth` counters and p50/p95 latency telemetry;
- `ProviderCapabilityMatrix`;
- typed provider failures;
- bounded `RetryPolicy` contract;
- `ProviderRuntime` composing the above for read-only provider adapters.

### 53.2 Safety boundary

The active GMGN prospective campaign is not migrated to this runtime yet.

Adoption order:

~~~text
Provider Infrastructure V1
        ↓
Gecko Shadow V1
        ↓
shadow validation
        ↓
GMGN parity tests
        ↓
optional GMGN migration
~~~

Retries are intentionally not automatic inside `ProviderRuntime`. Read-only
adapters must opt in explicitly. Future execution/economic actions must never
inherit transparent provider retry semantics.

### 53.3 Next implementation target

`Gecko Shadow V1` is the preferred first real consumer.

It should collect independent NEW / TRENDING / TOP pool evidence into its own
store and must not influence current GMGN decisions until cross-source
prospective comparison demonstrates value.

---

## 54. Gecko Shadow V1 — LIVE VALIDATED

Gecko Shadow V1 is implemented as an isolated read-only source lane.

Implementation:
- src/m3m3/ingestion/gecko/client.py
- src/m3m3/ingestion/gecko/normalizer.py
- src/m3m3/ingestion/gecko/shadow_v1.py
- src/m3m3/storage/gecko_shadow_v1.py

Canonical documentation:
- docs/architecture/GECKO_SHADOW_V1.md

Supported M3M3 chains:
- sol -> Gecko solana
- robinhood -> Gecko robinhood

Views:
- NEW
- TRENDING
- TOP

Safety boundary:
- separate SQLite database;
- separate JSONL log;
- no writes to GMGN/fusion/trade/lineage campaign tables;
- no candidate promotion;
- no execution effects;
- missing remains missing;
- source failures remain typed failures.

Gecko is the first live-source consumer of Provider Infrastructure V1.

State remains VALIDATION PENDING until offline tests and one explicit live one-cycle check pass.

After validation, the next research deliverable is GMGN vs Gecko Comparison V1: discovery lead, unique candidates, source disagreement, freshness and later outcome coverage.

### 54.1 First validation snapshot — 2026-09-20

- dedicated tests: 10/10 passed;
- full repository suite: 1042/1042 passed;
- first live cycle: 100 observations;
- Solana NEW/TRENDING/TOP: 20/20/20;
- Robinhood NEW/TRENDING/TOP: 20/20/0;
- unique pools: 97;
- unique base tokens: 89;
- price coverage: 100%;
- reserve coverage: 94%;
- market-cap coverage: 38%;
- 1h/24h volume coverage: 100%.

The initial Robinhood TOP miss was traced to an upstream RATE_LIMITED response. After hardening to 5 local requests per rolling 60 seconds and 12.5-second spacing, a second live validation completed all six source views with zero errors. Continuous isolated Gecko shadow collection is permitted. No effect on the active GMGN prospective campaign.


### 54.2 Gecko rate-limit hardening

The first live cycle proved an upstream RATE_LIMITED response on the sixth
standard read, robinhood/top_pools.

Gecko Shadow defaults are therefore hardened to 5 local requests per rolling
60 seconds and 12.5 seconds between requests. This change is isolated to the
Gecko shadow lane. The second one-cycle validation completed all six views without source errors.


### 54.3 Gecko live validation complete

Second live validation:

- 6/6 source views completed;
- 120 observations persisted;
- 0 errors;
- 0 rate limits;
- cumulative observations: 220;
- unique pools: 154;
- unique base tokens: 138.

Gecko Shadow V1 may now run continuously as an isolated source lane. It remains
shadow-only and cannot influence candidate promotion, risk, execution, or GMGN
prospective outcomes until GMGN vs Gecko Comparison V1 is implemented and
reviewed.


---

## 55. Runtime portability policy

M3M3 adopts a Python-first, shell-neutral runtime policy.

Canonical operational entry points must be exposed as portable Python modules or
CLI commands, for example:

~~~text
python -m m3m3.<package>.<module> <command>
~~~

Policy:

- do not add PowerShell wrappers or `.ps1` operational scripts;
- avoid platform-specific shell logic when the same behavior can live in Python;
- keep Windows usable during the current development phase through the same
  Python CLI used on Linux;
- when M3M3 migrates to Linux, long-running processes should be supervised by
  systemd rather than duplicated shell wrappers;
- deployment/service definitions may launch Python entry points, but must not
  become a second source of business logic;
- canonical behavior, validation, scheduling semantics and safety rules remain
  inside `src/m3m3/`.

The previous `scripts/windows/` PowerShell wrappers were removed on
2026-09-20 as part of this portability cleanup.


---

## 56. GMGN vs Gecko Comparison V1 — VALIDATED

Canonical implementation:

- `src/m3m3/evaluation/source_comparison_v1.py`
- `tests/unit/test_source_comparison_v1.py`
- `docs/architecture/GMGN_GECKO_COMPARISON_V1.md`

Purpose:

~~~text
GMGN shadow evidence ─────┐
                          ├→ read-only source comparison
Gecko shadow evidence ────┘
                               ↓
                     overlap / unique coverage
                     prospective first-seen
                     market disagreement
~~~

V1 is deliberately read-only. Both SQLite inputs are opened in query-only
mode, and no comparison result can promote candidates or affect execution.

Because GMGN collection predates Gecko collection, first-seen analysis uses a
shared observation window and a prospective overlap cohort. Historical
head-start evidence is not treated as a fair source-latency comparison.

Market disagreement compares price, liquidity, market cap and 1h/24h volume
only across temporally close observations. Missing values remain missing.

Candidate-outcome linkage is explicitly deferred until sufficient prospective
cross-source overlap has accumulated.


### 56.1 First real source-comparison findings

The first common-window GMGN-vs-Gecko report showed 55 overlapping tokens from
Gecko NEW, while Gecko TOP and TRENDING had zero GMGN overlap in that initial
window. The apparent GMGN first-seen lead was cadence-biased because Gecko NEW
was being revisited substantially less often.

Actions adopted:

- continuous Gecko now queries NEW on every cycle for both chains;
- TRENDING and TOP alternate as slower context lanes;
- expected NEW revisit cadence is approximately 67.5 seconds;
- one-shot validation still checks all six views;
- liquidity comparison is marked SEMANTICS_UNVERIFIED until GMGN liquidity and
  Gecko reserve units/scope are proven equivalent;
- raw liquidity disagreement remains diagnostic only and cannot drive source
  ranking or fusion.


### 56.2 Validation complete

GMGN vs Gecko Comparison V1 passed its corrected regression suite after adding
schema-compatible feature provenance handling. The component is validated for
read-only research use and remains non-authoritative for source selection,
fusion, risk or execution.


---

## 57. Runtime Control V1 — VALIDATED

Canonical implementation:

- `src/m3m3/runtime/control.py`
- `tests/unit/test_runtime_control_v1.py`
- `docs/architecture/RUNTIME_CONTROL_V1.md`

Purpose:

~~~text
OS process table
      ↓
portable psutil census
      ↓
known M3M3 module classification
      ↓
supervisor/worker ownership
      ↓
duplicate + orphan + missing-service diagnostics
      ↓
human status / JSON / doctor exit code
~~~

Expected healthy topology is six known Python processes:

- one GMGN Shadow supervisor;
- three workers owned by that supervisor;
- one Wallet Intelligence process;
- one Gecko Shadow process.

V1 is intentionally read-only. It cannot start, stop, restart or kill
processes. Lifecycle control is deferred until process discovery and topology
classification are validated on the active Windows runtime and later mapped to
systemd on Linux.


### 57.1 Runtime Control live validation complete

The active Windows runtime was observed with exactly six known M3M3 Python
processes: one GMGN supervisor, its three owned workers, one Wallet Intelligence
process and one Gecko Shadow process. Runtime Control reported
`healthy_topology=true` and no warnings.

The next operational layer is a portable top-level supervisor so the three
top-level services can be launched and supervised from a single foreground
entry point before the project migrates to systemd.


---

## 58. Runtime Supervisor V1 — LIVE VALIDATED

Canonical implementation:

- `src/m3m3/runtime/supervisor.py`
- `tests/unit/test_runtime_supervisor_v1.py`
- `docs/architecture/RUNTIME_SUPERVISOR_V1.md`

Purpose:

~~~text
single foreground command
        ↓
Runtime Supervisor
  ├─ GMGN Shadow Supervisor
  │    ├─ Trenches
  │    ├─ Enrichment
  │    └─ Fusion
  ├─ Wallet Intelligence
  └─ Gecko Shadow
~~~

The default service commands reproduce the currently active prospective
research profile.

Startup is fail-closed when any existing known M3M3 runtime process is found.
This protects the active campaign from duplicate writers during migration.

Wallet Intelligence and Gecko now support cooperative stop files so all
top-level services can close SQLite state normally. The master supervisor never
uses a force-kill fallback in V1.

Runtime Control supports both the current six-process legacy topology and the
future seven-process master-managed topology. Once the master is active, all
three top-level children must be owned by it.

No live transition is permitted until the new supervisor and cooperative-stop
tests pass.


### 58.1 Offline validation complete

Runtime Supervisor V1 passed its targeted tests and the full repository suite
(1074 passed). Its preflight correctly rejected the active six-process legacy
runtime instead of launching duplicate writers. Runtime Control continued to
report that legacy runtime as healthy with zero warnings.

Live validation is intentionally deferred until a controlled handoff from the
legacy manually launched processes to the new master-managed topology.


### 58.2 Live validation complete

The active Windows runtime was successfully handed over to Runtime Supervisor
V1.

Runtime Control observed seven known M3M3 Python processes:

- one Runtime Supervisor;
- one GMGN Shadow Supervisor;
- one Wallet Intelligence process;
- one Gecko Shadow process;
- three GMGN workers owned by the GMGN Shadow Supervisor.

The managed topology reported `healthy_topology=true` and `warnings=none`.

The project can now operate its active research runtime from a single master
foreground process instead of manually managed terminal windows.


---

## 59. Wallet Performance Profile V1 — LIVE DATA VALIDATED / REPLAY HARDENING TEST VALIDATED

Canonical implementation:

- `src/m3m3/events/wallet_performance_profile_v1.py`
- `src/m3m3/wallet_intelligence/performance_profile_v1.py`
- `tests/unit/test_wallet_performance_profile_v1.py`
- `docs/architecture/WALLET_PERFORMANCE_PROFILE_V1.md`

Purpose:

~~~text
canonical wallet trades
        +
canonical fused market prices
        ↓
existing deterministic outcome evaluator
        ↓
maturity gate
        ↓
wallet + horizon descriptive aggregation
        ↓
performance / coverage / sample size / concentration
~~~

Default horizons are 300, 600 and 1800 seconds.

V1 explicitly separates pending from insufficient observations and defines
directional post-trade return as BUY=market return and SELL=-market return.
This is not realized wallet PnL.

No Wallet Quality Score is implemented. Sample readiness and evidence
concentration are exposed first so quality and confidence can be designed
later without conflating small-sample luck with robust performance.

The evaluator opens trade and fused-shadow databases read-only and has no
signal, risk or execution side effects.

A dedicated Codex audit task is stored at:

- `docs/historical/pre-claude/CODEX_WALLET_PERFORMANCE_PROFILE_V1_TASK.md` (historical)

Live-data conclusions are forbidden until targeted and full regression tests
pass.


### 59.1 Live-data validation complete

Wallet Performance Profile V1 passed 10 targeted tests and the full repository
suite at 1084 tests.

A read-only live campaign evaluation succeeded across 845 canonical wallet
trades from 7 wallets and 219 unique chain/asset targets.

Close-evaluable outcomes were 168 at 300 seconds, 168 at 600 seconds and 164 at
1800 seconds. Only one wallet currently has at least 50 close-evaluable
outcomes and none has at least 100.

This is sufficient for descriptive wallet-performance research but not yet for
robust global Wallet Quality Score calibration. Quality, confidence, coverage
and sample depth remain separate concepts.


---

## 60. Wallet Outcome Coverage Diagnostic V1 — LIVE DIAGNOSTIC VALIDATED

Canonical implementation:

- `src/m3m3/wallet_intelligence/coverage_diagnostic_v1.py`
- `tests/unit/test_wallet_coverage_diagnostic_v1.py`
- `docs/architecture/WALLET_OUTCOME_COVERAGE_DIAGNOSTIC_V1.md`

Purpose:

~~~text
mature canonical trade
        +
fused price timeline
        +
targeted-watch provenance
        ↓
why evaluable / why insufficient
~~~

The first live Wallet Performance baseline showed 677 insufficient outcomes out
of 845 matured 300-second trade/horizon pairs. This diagnostic is designed to
identify the evidence bottleneck before acquisition policy is changed.

It distinguishes watch registration, provider-attempt success, pre-trade anchor
coverage, forward observations and horizon-close coverage.

During implementation, Wallet Performance Profile V1 was also hardened so
historical `--now-utc` evaluations exclude future price observations. This
prevents future-data leakage in replay/backtesting.

Both the new diagnostic and the replay hardening require regression validation
before any market-watch or prewatch policy change is made.


---

## 61. Prewatch Coverage Experiment V2 — LIVE ACTIVATED / OUTCOME VALIDATION PENDING

The first live Coverage Diagnostic V1 baseline isolated the dominant observed
wallet-outcome bottleneck: all 768 insufficient mature 300s outcomes lacked a
valid pre-trade anchor.

The runtime profile now changes one acquisition variable only:

~~~text
--prewatch-limit 1 -> 5
~~~

Prewatch lookback/duration, watch cadence, active-watch capacity and provider
attempt budget remain unchanged.

Coverage Diagnostic V1 also supports `--trade-since-utc` so the post-change
cohort can be evaluated separately from the historical baseline.

Canonical experiment documentation:

- `docs/architecture/PREWATCH_COVERAGE_EXPERIMENT_V2.md`

No source-ranking, wallet-quality, risk or execution behavior is affected.


### 61.1 Live activation checkpoint

Prewatch Coverage Experiment V2 is live from:

~~~text
2026-09-21T05:26:48Z
~~~

The Wallet Intelligence process command confirmed `--prewatch-limit 5` and
the ordinary Runtime Control census reported the managed seven-process topology
healthy with no warnings.

A separate runtime-control hardening was added after the supervisor's own
`status --json` process was observed being counted as a transient duplicate
runtime supervisor. Administrative/diagnostic subcommands are now excluded
from the long-lived runtime census. Regression validation is pending.


### 61.2 Runtime census hardening validated

The diagnostic-process filtering added to Runtime Control passed 10 targeted
tests and the complete repository suite at 1095 tests.

A live supervisor status census reported one runtime supervisor, seven known
runtime processes, healthy topology and no warnings. Prewatch Coverage
Experiment V2 remains live from 2026-09-21T05:26:48Z with prewatch limit 5.

Outcome validation for V2 remains pending until enough post-cutoff trades have
matured.


### 61.3 Mature V2 coverage checkpoint

At 354 scoped V2 trades, 345 had matured at 300 seconds. Coverage was 40.57%
(140/345), compared with 26.99% in the V1 baseline. The observed improvement is
+13.58 percentage points, about +50.3% relative.

The share of 300-second matured outcomes blocked by NO_ANCHOR fell from about
73.0% in V1 to 58.55% in V2.

This is recorded as a live improvement, not yet as causal proof of the prewatch
limit change.

Coverage Diagnostic V1 is being hardened to trace the actual provider capture
time and shadow-to-fusion evidence path, and to compare outcome coverage with
versus without a prewatch trigger before the trade. Runtime parameters remain
frozen during this attribution work.


---

## 62. Prewatch Timing Experiment V3 — LIVE ACTIVATED / OUTCOME VALIDATION PENDING

V2 improved overall 300-second evaluable coverage to 42.01%, but its
within-cohort attribution did not show a prewatch advantage at the current
sample size.

The evidence trace showed the actual timing defect:

~~~text
34 successful attempt timestamps inside anchor window
 3 actual shadow captures inside anchor window
 3 valid shadow price values
 3 fused price selections
 3 valid pre-trade anchors
~~~

The downstream shadow/fusion path worked for all actual timely captures.

V3 therefore changes one orchestration variable: execute the existing bounded
targeted-market acquisition pass immediately after prewatch registration and
before expensive wallet/lineage RPC polling.

Provider attempt limits, prewatch limit, cadence, duration, active-watch
capacity, provider pacing, fusion policy and outcome semantics remain unchanged.

New canonical trades discovered during the wallet scan are acquired on the next
campaign cycle. No second provider pass is added.

Canonical documentation:

- `docs/architecture/PREWATCH_TIMING_EXPERIMENT_V3.md`

Live activation must wait for targeted and full regression validation.


### 62.1 Regression validation complete

The V3 acquisition-ordering change passed the targeted wallet-campaign tests,
Coverage Diagnostic V1 tests, and the full repository regression suite.

The next step is a controlled managed-runtime restart and a fresh V3 cutoff.
No tuning parameters should be changed during that activation.


### 62.2 V3 live activation checkpoint

Prewatch Timing Experiment V3 is live from:

~~~text
2026-09-21T17:46:54.423599Z
~~~

The managed runtime started with seven known processes, healthy topology and no
warnings. Wallet Intelligence retained prewatch limit 5 and all prior market
watch limits/cadence. No runtime tuning parameter changed at activation.

V3 attribution must use a fresh post-cutoff cohort only.


### 62.3 V3 runtime continuity confirmed

A subsequent live supervisor status showed the same Wallet Intelligence process
(PID 63864, created 2026-09-21T17:46:54.423599Z), seven known runtime
processes, healthy topology, no warnings and no recent errors.

The V3 cutoff is unchanged and the prospective cohort remains clean.


### 62.4 Early V3 outcome signal

At the first V3 outcome checkpoint, 55 trades had matured at 300 seconds.

~~~text
overall coverage:                   32.72% (18/55)
with prewatch before trade:        100.00% (9/9)
without prewatch before trade:      19.56% (9/46)
~~~

At 600 seconds the same nine prewatched trades remained 9/9 evaluable, while
the non-prewatch group was 9/41 evaluable.

All current 300s and 600s insufficient outcomes were in the no-prewatch group.
This is recorded as a strong early signal for the V3 timing change, not as final
causal validation because the prewatch subgroup remains small.

The next visible bottleneck is prewatch reach: only 9/55 matured 300-second
trades had prewatch provenance before the trade. Runtime parameters remain
unchanged while more V3 evidence accumulates.


### 62.5 Discovery reach diagnostic correction

The first live discovery-reach output was invalid because Shadow discovery rows
were keyed by raw address while canonical trades were keyed by
`TOKEN:<address>`. The diagnostic has been corrected and must be revalidated
before drawing selector-versus-source reach conclusions.

The same checkpoint increased the 300-second prewatch cohort to 11 matured
trades, with 9 evaluable (81.81%). Two prewatched misses are now separately
instrumented for registration-age and timely acquisition/capture analysis.


### 62.6 V3 discovery reach and prewatch freshness checkpoint

At the corrected 300-second V3 checkpoint, 231 trades were mature.

~~~text
overall evaluable:                 32/231 = 13.85%
historical prewatch provenance:    12/28  = 42.85%
without prewatch provenance:       20/203 = 9.85%

GMGN discovered in prior 300s:     46/231 = 19.91%
not discovered in prior 300s:     185/231 = 80.09%

of discovered eventual targets:
  prewatched:                      16/46 = 34.78%
  not prewatched:                  30/46 = 65.22%
~~~

The current evidence identifies both a source-discovery reach bottleneck and a
selector/rotation reach bottleneck, with source discovery larger in absolute
volume.

Sixteen of 28 historical-prewatch trades were insufficient. Fifteen had their
latest prewatch registration older than the 120-second anchor window. The
diagnostic is being hardened to separate historical provenance, configured
prewatch-duration recency, scheduler due timing, actual attempt timing, and
post-trade servicing of pre-trade due ticks.

No runtime tuning change is authorized from this checkpoint alone.


### 62.7 Targeted-watch scheduler pressure observed

The V3 due/attempt trace found direct scheduler-lateness evidence.

For 16 insufficient trades with prewatch provenance at the 300-second horizon,
eight had a targeted-watch tick scheduled inside the valid pre-trade anchor
window and all eight were serviced only after the trade. None produced a
successful attempt or shadow capture inside the anchor window.

The targeted scheduler currently applies deterministic lane fairness. With both
canonical and pretrade backlog present and a 10-attempt cycle budget, pretrade
receives roughly one third of the slots and canonical work receives the
remainder, with oldest-due ordering inside lanes.

This is now a candidate architectural bottleneck. No lane-ratio or call-budget
change is authorized until live consecutive-cycle queue pressure is measured.


### 62.8 Overnight V3 evidence and queue diagnostic

The overnight V3 cohort reached 328 mature 300-second trades.

~~~text
overall evaluable:                  58/328 = 17.68%
historical prewatch provenance:     14/31  = 45.16%
without prewatch provenance:        44/297 = 14.81%

GMGN discovered in previous 300s:   51/328 = 15.55%
of discovered, prewatch provenance: 17/51  = 33.33%
~~~

Historical prewatch provenance is explicitly not treated as causal. The
configured-duration split was 2/18 evaluable for recently registered prewatch
versus 12/13 for historical-only provenance, showing that trigger history alone
does not identify the source of a valid anchor.

Among 17 insufficient prewatch-linked trades, nine had a scheduled due tick
inside the 120-second anchor window and all nine were serviced only after the
trade. This reinforces targeted-watch scheduler pressure as a separate
bottleneck from discovery reach.

`Market Watch Queue Diagnostic V1` has been added as a read-only Python
diagnostic to measure current due backlog, selected/deferred work, oldest due age
by lane, and recent due-to-attempt lag without parsing runtime logs.

Runtime tuning remains frozen pending queue-diagnostic validation.


### 62.9 Prewatch Scheduler Experiment V4

Status: IMPLEMENTED / TEST VALIDATION PENDING / LIVE NOT ACTIVATED.

The live V3 queue snapshot showed 23 due watches against a 10-attempt cycle
budget: 14 pretrade and 9 canonical. The fixed V3 split selected 3 pretrade and
7 canonical, deferring 11 pretrade versus 2 canonical. Oldest due age was 231
seconds for pretrade and 103 seconds for canonical.

V4 replaces the fixed 7/3 lane allocation with deterministic deadline-adaptive
selection:

1. reserve one oldest-due item from each nonempty lane;
2. allocate all remaining cycle slots to the globally oldest due work.

This preserves anti-starvation and the existing total call budget while
allowing lane allocation to follow measured temporal debt.

Queue Diagnostic V1 is also hardened to report success-only and
SKIPPED_EXPIRED due-lag summaries separately, so historical expiry cleanup does
not contaminate provider-servicing latency comparisons.

No live activation occurs until targeted and full regression suites pass.


### 62.10 V4 offline validation complete

Prewatch Scheduler Experiment V4 passed its targeted and full regression suites:

~~~text
targeted market watch suite:       22 passed
queue diagnostic suite:             3 passed
full repository suite:           1112 passed
~~~

Status is now IMPLEMENTED / TEST VALIDATED / LIVE NOT ACTIVATED.

A controlled managed-runtime restart is required for live activation because
the current Wallet Intelligence process predates the V4 scheduler code.


### 62.11 Scheduler reuse blueprint and read-only follow-up diagnostics

External architecture review converges on four reusable patterns:

- NautilusTrader: queue-depth/dispatch-latency pressure states with hysteresis;
- Hummingbot: explicit shared provider-capacity throttling;
- Stampede: keep the latency-sensitive hot path separate from slower context and
  persistence work, and measure queue wait/lag;
- CloddsBot: explicit freshness/latency budgets and rejection of stale evidence.

M3M3 keeps its own implementation and semantics.

Queue Pressure Model V1 is now implemented as a deterministic diagnostic-only
NORMAL / PRESSURE / CRITICAL state machine. It is surfaced by Queue Diagnostic
V1 but does not alter the live scheduler.

A second read-only diagnostic now audits GMGN Trenches discovery-price semantics
against the next token/info price. This is motivated by an existing architecture
fact: Trenches observations already normalize price_usd and Fusion V1 already
allows price_usd from Trenches, but continuous fusion materialization currently
uses token/info-only anchors.

No fusion/source behavior changes are authorized until this diagnostic is test
and live validated.


### 62.12 GMGN discovery-price evidence is chain-specific

The first 300-second retrospective Trenches-versus-token/info price comparison
showed materially different behavior by chain.

Robinhood matched observations had median absolute difference 0 bps and p95
199 bps; 94.36% were within 1% of the subsequent token/info price.

Solana matched observations had median difference 152 bps but p95 105,747 bps,
with multiple several-orders-of-magnitude outliers. Solana therefore remains
blocked from any discovery-price anchor experiment.

The initial match-rate field is observation-level and is not unique-token
coverage. The diagnostic is hardened to report unique-token matching and raw
source-path/schema provenance before any fusion policy change is considered.

Runtime V4 remains the only pending behavior experiment; the price-semantics
work remains read-only.


### 62.13 Solana GMGN token/info decimal-scale hypothesis

Raw provenance inspection showed that the large Solana Trenches-versus-token/info
price discrepancies are not explained by mixed schemas or source paths.

Worst cases consistently use Solana token decimals of 6 and show Trenches prices
near 1e-4 versus token/info prices near 1e-10. Discovery-side market cap and
total supply are internally consistent with the Trenches price in the inspected
samples.

A read-only diagnostic now measures the hypothesis:

~~~text
corrected_reference = token_info_price * 10^decimals
~~~

and separately measures discovery price against discovery
`market_cap / total_supply`.

No production normalization change is active. The hypothesis must first reduce
discrepancy systematically across the live Solana cohort.


### 62.14 Global GMGN decimal scaling rejected

The live full-cohort hypothesis test rejects applying
`token_info_price * 10^decimals` globally.

For both Robinhood and Solana, the scaled cohort produced p50 and p95 absolute
difference of 10,000 bps and zero observations within 10%, while the existing
raw interpretation remained superior for the majority of pairs.

The canonical GMGN token/info normalizer therefore remains unchanged.

Separately, Trenches discovery price is strongly self-consistent with
`market_cap / total_supply` in the matched cohort, including Solana
(p50=0 bps, p95=0 bps). The remaining Solana outliers are treated as
conditional source-consistency anomalies.

A read-only classifier now measures how often decimal scaling actually improves
or rescues an anomalous pair and groups those cases by decimals and launchpad
context. No live behavior changes are coupled to this investigation.


### 62.15 Trenches discovery-anchor decision deferred

Independent Gecko validation shows that GMGN Trenches price has a strong central
agreement signal but an unacceptable disagreement tail for unconditional
canonical anchoring.

Robinhood:
- 147 paired tokens;
- median symmetric price delta 1.02%;
- p95 56.66%;
- 32 pairs above 10%;
- 9 pairs above 50%.

Solana:
- 12,549 paired tokens;
- median 0.58%;
- p95 120.91%;
- 3,944 pairs above 10%.

Therefore no Fusion/materialization behavior is changed. Trenches remains useful
as early evidence, but a future discovery-anchor experiment requires an explicit
quality gate or corroboration mechanism.

Scheduler V4 remains the next live behavior experiment.


### 62.16 Prewatch Scheduler V4 live activation checkpoint

Prewatch Scheduler Experiment V4 is live from the exact Wallet Intelligence
process creation timestamp:

~~~text
START_V4 = 2026-09-22T16:41:09.513915Z
wallet-intelligence PID = 75208
runtime-supervisor PID = 74680
~~~

Runtime Control observed seven known processes, healthy topology and no warnings.

The live Wallet Intelligence command retained the previous experiment parameters:
10-second campaign poll, 60-second market cadence, 2100-second market duration,
60 active-watch cap, 10 attempts per cycle, 2.0-second market-provider minimum
interval, prewatch limit 5, 300-second prewatch lookback and 300-second prewatch
duration.

The causal variable at activation is therefore scheduler selection:
V3 fixed lane allocation versus V4 anti-starvation plus globally oldest-due
allocation. Fusion/source behavior remains unchanged.

All V4 outcome and queue comparisons must use the fresh START_V4 cutoff.


### 62.17 Early V4 queue mechanism signal

About 25 minutes after START_V4, the live queue had six active watches, no due work, no deferred work and NORMAL pretrade pressure.

Five successful post-restart pretrade attempts had due-lag p50/p95/max of 0 seconds and zero attempts above 120 seconds.

The same trailing diagnostic window also contained 24 SKIPPED_EXPIRED cleanup rows with roughly 39,000 seconds of lag. Those correspond to historical expired watches serviced at startup and must not be used as V4 scheduler-latency evidence.

Queue Diagnostic V1 is hardened with an exact `--attempt-since-utc` cutoff so post-V4 servicing measurements can begin after the one-time startup cleanup batch at:

~~~text
2026-09-22T16:41:11Z
~~~

START_V4 remains 2026-09-22T16:41:09.513915Z for trade/outcome attribution. The later servicing cutoff is diagnostic-only. The early snapshot is encouraging but not conclusive because current load was lower than the V3 pressure snapshot. More loaded V4 queue observations are required before causal scheduler conclusions.

### 62.18 Long Wallet Intelligence cycle starves market scheduler

Post-V4 runtime evidence showed a deeper orchestration bottleneck.

The restarted Wallet Intelligence process completed the startup market pass but did not finish its first campaign cycle for more than thirty minutes. No later targeted-market attempts were recorded, `campaign_state.json` remained at the previous stopped checkpoint, and the wallet runtime log emitted no completed cycle.

The cause is architectural: `poll-seconds=10` is applied only after the complete wallet/RPC/lineage cycle returns. A high-activity Solana wallet may require many bounded RPC calls, so market acquisition can be starved for much longer than its 60-second cadence.

V4 remains implemented but its isolated live attribution is inconclusive because the selector lacked repeated service opportunities.

### 62.19 Market Heartbeat Experiment V5

V5 keeps Wallet Intelligence single-threaded and avoids a second SQLite writer.

`CycleCachedRpcV1` now supports a progress callback invoked around RPC calls. Wallet Intelligence uses it to run the existing targeted-market cycle whenever the market heartbeat interval has elapsed.

At the current 60-second market cadence the heartbeat interval is 15 seconds.

No scheduler quota, market call budget, provider pacing, prewatch limit, fusion policy or outcome rule is changed. V5 supplies service opportunities; V4 still decides which due watches receive the available slots.

Status: IMPLEMENTED / TEST VALIDATION PENDING / LIVE NOT ACTIVATED.
