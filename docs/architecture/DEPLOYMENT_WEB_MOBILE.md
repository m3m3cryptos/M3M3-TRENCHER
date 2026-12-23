# M3M3 Trencher
## Deployment, Web Dashboard & Android Architecture

> Estado: **arquitectura objetivo aprobada**. Este documento fija las decisiones de infraestructura, acceso remoto, API, dashboard web y aplicación Android. La implementación se hará por fases y no debe adelantar la lógica de trading antes de que los contratos canónicos estén estabilizados.

---

## 1. Principio rector

Los clientes de M3M3 no deben conocer cómo está desplegado el core.

~~~text
CLIENT
  │
  │ server + credentials
  ▼
M3M3 API
  │
  ▼
M3M3 CORE
  │
  ▼
CANONICAL STORAGE
~~~

La aplicación Android y el dashboard web sólo conocerán:

~~~text
Servidor
Usuario
Password
~~~

El campo Servidor será una URL configurable. Nunca debe estar hardcodeada en la aplicación.

Ejemplos válidos:

~~~text
https://192.0.2.20:8443
https://m3m3.internal
https://m3m3.example.net
~~~

Cambiar de VPN a Cloudflare, Tailscale, reverse proxy o cualquier otro gateway no debe requerir recompilar la app.

---

## 2. Arquitectura objetivo en máquinas virtuales

La topología inicial recomendada es **dos VMs principales**, evitando tanto una VM monolítica como una fragmentación prematura en muchas micro-VMs.

~~~text
                          HOST
                            │
          ┌─────────────────┼─────────────────┐
          │                 │                 │
          ▼                 ▼                 ▼
     VM m3m3-core       VM m3m3-db      LXC/VM m3m3-infra
     Ubuntu/Linux       PostgreSQL      opcional
          │                 │           monitoring / gateway
          │                 ▲
          └─────────────────┘
                 private LAN

          ┌───────────────────────────────────┐
          │ external AI worker               │
          │ GPU workstation                  │
          │ Ollama / local inference         │
          └───────────────────────────────────┘
~~~

### VM m3m3-core

Responsabilidades previstas:

- scanners y chain adapters;
- Solana / Robinhood ingestion;
- Wallet Intelligence;
- Capital Migration Engine;
- Holder Intelligence;
- Dev Reputation / Wallet Graph;
- Fusion;
- Signal Engine;
- Risk Engine;
- Shadow / Paper Engine;
- Execution Engine cuando sea habilitado;
- FastAPI;
- WebSocket/event delivery;
- background workers.

La separación entre módulos seguirá siendo lógica y por procesos aunque compartan la misma VM.

### VM m3m3-db

Responsabilidad única principal:

- PostgreSQL canónico de producción.

Datos previstos:

- raw/canonical market observations;
- tokens;
- wallet activity;
- canonical trades;
- transfers;
- lineages;
- targeted market watches;
- outcomes;
- wallet profiles;
- holder intelligence;
- dev reputation;
- CME events;
- decisions;
- executions;
- audit/event ledger.

### LXC/VM m3m3-infra opcional

Podrá alojar monitoring, Grafana/Prometheus/Zabbix, reverse proxy, VPN helper/gateway si fuese necesario y otros servicios auxiliares sin lógica de trading.

No es requisito para la primera migración.

---

## 3. Base de datos: SQLite y PostgreSQL

SQLite seguirá siendo válido para:

~~~text
tests
local development
replay
fixtures
bounded experiments
portable forensic datasets
~~~

PostgreSQL será el objetivo para producción 24/7.

Regla obligatoria:

> **La lógica de negocio no debe depender directamente de SQL específico del motor.**

La capa deseada es:

~~~text
DOMAIN LOGIC
    │
    ▼
Repository / Storage contract
    │
 ┌──┴──────────┐
 ▼             ▼
SQLite      PostgreSQL
tests       production
~~~

Los módulos deben operar contra contratos de storage y no repartir SQL PostgreSQL por el core.

### Migración prevista

~~~text
1. estabilizar schema/contracts
2. implementar backend PostgreSQL
3. ejecutar tests de paridad SQLite/PostgreSQL
4. migrar una copia de las bases existentes
5. auditar counts, identities, provenance y relaciones
6. dual-run temporal
7. promover PostgreSQL a canonical production store
~~~

No se hará una migración Big Bang.

---

## 4. Seguridad y aislamiento de PostgreSQL

PostgreSQL no será un endpoint de cliente.

~~~text
Android     ──X──► PostgreSQL
Dashboard   ──X──► PostgreSQL
Internet    ──X──► PostgreSQL

M3M3 Core   ─────► PostgreSQL
Admin LAN   ─────► PostgreSQL   # opcional y restringido
~~~

Firewall esperado:

- m3m3-core -> m3m3-db:5432 permitido;
- administración desde red privada opcional;
- cualquier acceso público bloqueado.

Las private keys y material de firma permanecen en infraestructura controlada. Nunca se distribuyen a la app móvil ni al dashboard.

---

## 5. M3M3 API

FastAPI será la frontera única para clientes.

~~~text
M3M3 Core / Stores
        │
        ▼
      FastAPI
      REST
   + WebSocket
        │
   ┌────┴─────┐
   ▼          ▼
Web        Android
~~~

La API debe:

- consumir contratos canónicos;
- no duplicar lógica de trading;
- exponer health/status;
- exponer estado de módulos;
- exponer tokens, wallets, outcomes, alerts y Decision Journal;
- mantener versionado de API;
- soportar autenticación;
- soportar eventos en tiempo real.

Endpoint de identidad/compatibilidad conceptual:

~~~json
{
  "server": "M3M3 Trencher",
  "api_version": "v1",
  "environment": "production"
}
~~~

El cliente debe verificar que está hablando con un servidor compatible antes de asumir funcionalidad.

---

## 6. Acceso remoto

### Opción principal inicial: VPN

M3M3 utilizará inicialmente una VPN privada para el acceso desde Android.

~~~text
Android
  │
  │ VPN
  ▼
private network
  │
  ▼
M3M3 API
~~~

Ventajas:

- API no expuesta públicamente;
- no dependencia de cuotas o condiciones externas;
- control directo de la red;
- reutiliza infraestructura existente.

El firewall de FastAPI debe permitir únicamente redes autorizadas, por ejemplo LAN + subred VPN.

### Cloudflare

Cloudflare Tunnel/Access queda como **opción intercambiable futura**, no como requisito del core.

La app no sabrá si la URL configurada llega mediante VPN, Cloudflare, Tailscale, reverse proxy u otro gateway.

Cambiar el mecanismo de acceso sólo modifica Servidor.

---

## 7. Dashboard web

### Stack objetivo

~~~text
FastAPI
   │
REST + WebSocket
   │
React + Vite + TypeScript
   │
Browser
~~~

No se prioriza Streamlit como interfaz final.

### Filosofía

El dashboard será un centro de mando, no una segunda implementación del core.

Primera versión:

- read-only;
- system health;
- chain/provider health;
- active watches;
- prewatch;
- trades;
- outcomes;
- Wallet Intelligence;
- live Activity Log;
- agent/module states;
- WHY / Decision Journal.

Evolución posterior:

- CME;
- Holder Intelligence;
- Dev Reputation;
- wallet graph;
- token drill-down;
- risk;
- shadow/paper;
- execution controls sólo cuando el Execution Engine esté separado, probado y gated.

### Orden de implementación actualizado

~~~text
Prospective data campaign
      ↓
Wallet Performance Profile V1
      ↓
M3M3 API V1
      ↓
Dashboard Web V0.1
      ↓
Android V0.1
      ↓
progressive intelligence panels
~~~

Web y Android podrán desarrollarse en paralelo una vez exista una API estable.

---

## 8. Aplicación Android

### Stack objetivo

**React Native + Expo + TypeScript**, compartiendo tipos/cliente API cuando sea práctico con el dashboard web.

### Login inicial

La pantalla de conexión solicitará:

~~~text
Servidor
Usuario
Password
~~~

No debe asumir una IP, dominio, VPN o proveedor concreto.

### Sesión

Flujo objetivo:

~~~text
server + user + password
        ↓
POST /api/v1/auth/login
        ↓
access token + refresh token
        ↓
Android secure storage / Keystore
~~~

Reglas:

- no guardar password en texto plano;
- usar tokens de sesión;
- almacenar secretos de dispositivo mediante Android Keystore/secure storage;
- permitir bloqueo local por biometría/PIN cuando resulte conveniente.

### Pantallas V0.1

- Home / system status;
- Live Activity;
- Tokens;
- Wallets;
- Alerts;
- System / modules;
- Connection / account settings;
- Updates.

La V0.1 será principalmente **read-only**.

Acciones sensibles como pause trading, kill switch, disable token o execution approval se añadirán más adelante y requerirán autenticación reforzada y confirmación explícita.

---

## 9. Actualizaciones Android

La aplicación debe incluir comprobación de actualizaciones desde su primera arquitectura.

No dependerá obligatoriamente de Google Play.

Flujo:

~~~text
Android app
    │
    ▼
configured server
/api/v1/mobile/android/update
    │
    ▼
version metadata
    │
    ├─ up to date
    └─ update available
          │
          ▼
      download APK
          │
          ▼
      verify SHA-256
          │
          ▼
      Android verifies app signature
          │
          ▼
      user confirms installation
~~~

Respuesta conceptual:

~~~json
{
  "version": "0.4.3",
  "version_code": 43,
  "minimum_version": 38,
  "mandatory": false,
  "apk_url": "/downloads/m3m3-0.4.3.apk",
  "sha256": "...",
  "release_notes": "..."
}
~~~

### Reglas de actualización

- todas las APK deben firmarse siempre con la misma clave de release;
- verificar SHA-256 antes de invocar el instalador;
- Android conserva la verificación de firma del paquete;
- no intentar saltarse la confirmación de instalación del sistema;
- soportar updates opcionales y obligatorias;
- comprobar compatibilidad de versión de API;
- permitir check automático;
- permitir descarga automática configurable;
- permitir preferencia Wi-Fi only;
- incluir acción manual Check for updates.

La URL de actualización deriva del Servidor configurado. Por tanto, pasar de VPN a Cloudflare no requiere una APK nueva.

---

## 10. Notificaciones móviles

Dos canales posibles:

### Tiempo real dentro de VPN

~~~text
FastAPI
   ↓
WebSocket
   ↓
Android
~~~

### Push futuro

Firebase Cloud Messaging u otro canal push podrá utilizarse únicamente como salida de notificaciones.

No debe requerir publicar PostgreSQL ni el API core directamente a Internet.

Ejemplos:

- smart-wallet buy;
- CME stampede;
- risk alert;
- outcome available;
- execution/risk state change.

---

## 11. Estructura objetivo del repositorio

La estructura exacta se adoptará cuando empiece la implementación del cliente, pero el objetivo lógico es:

~~~text
m3m3-trencher/
│
├── src/m3m3/              # core Python
├── apps/
│   ├── api/               # FastAPI integration/application layer
│   ├── dashboard/         # React/Vite/TypeScript
│   └── mobile/            # React Native/Expo/TypeScript
│
└── packages/
    ├── api-client/        # optional shared TS client
    ├── schemas/           # optional generated/shared API schemas
    └── ui/                # only genuinely reusable UI primitives
~~~

No se moverá el core existente sólo para satisfacer esta estructura. La reorganización se hará cuando aporte valor real.

---

## 12. AI worker

La IA local no necesita residir en el host de virtualización.

Arquitectura prevista:

~~~text
m3m3-core
    │
    │ private API/LAN
    ▼
AI worker
GPU workstation
Ollama
~~~

M3M3 debe seguir funcionando con reflejos/reglas deterministas aunque el worker AI no esté disponible.

---

## 13. Reglas arquitectónicas obligatorias

1. **Clientes desacoplados del despliegue.** Sólo conocen server + auth.
2. **PostgreSQL privado.** Nunca expuesto a Android, web o Internet.
3. **FastAPI es la frontera de cliente.**
4. **No business logic en frontend.**
5. **Private keys sólo server-side.**
6. **VPN primero; Cloudflare opcional e intercambiable.**
7. **SQLite sigue siendo válido para test/replay.**
8. **PostgreSQL objetivo de producción mediante storage contracts.**
9. **Android V0.1 read-only por defecto.**
10. **Actualizaciones APK verificadas y firmadas.**
11. **API versionada y con compatibility check.**
12. **Dashboard y Android reutilizan el mismo backend y contratos.**
13. **No chain-specific semantics por encima de los adapters canónicos.**
14. **Execution permanece separado de Risk y de los clientes.**

---

## 14. Estado

| Componente | Estado |
|---|---|
| VM topology | Arquitectura definida |
| Separate PostgreSQL VM | Decisión aprobada |
| SQLite dev/replay | Mantener |
| PostgreSQL production backend | Pendiente |
| FastAPI | Pendiente |
| Dashboard React | Pendiente |
| Android React Native | Pendiente |
| VPN access | Opción principal aprobada |
| Cloudflare access | Opción futura |
| Android server/user/password config | Requisito aprobado |
| Secure session/Keystore | Requisito aprobado |
| Android self-update | Requisito aprobado |
| Mobile push alerts | Futuro |
| External AI worker | Arquitectura prevista |

---

## 15. Próximo punto de entrada

No implementar esta infraestructura antes de tiempo.

Secuencia inmediata:

~~~text
Prospective Wallet Intelligence
        ↓
Wallet Performance Profile V1
        ↓
API contract V1
        ↓
Dashboard V0.1 + Android V0.1
        ↓
PostgreSQL / VM production migration when justified
~~~

La infraestructura debe crecer alrededor del core estable, no obligar al core a adaptarse prematuramente a la interfaz.


---

## 16. Future Telegram Trading Assistant

M3M3 may later expose a **Telegram manual trading assistant**. This is a future product surface, not a current implementation priority.

The Telegram bot must remain a client of the canonical M3M3 API and must not contain duplicated trading logic.

~~~text
Telegram User
     │
     ▼
Telegram Bot
     │
     ▼
M3M3 API
     │
     ▼
Manual Trade Intent
     │
     ▼
Preflight / Risk Gate
     │
     ├── token intelligence
     ├── liquidity / slippage
     ├── holder concentration
     ├── dev reputation
     ├── wallet intelligence
     ├── CME / coordination
     ├── security / sellability
     └── current market state
     │
     ▼
Human confirmation
     │
     ▼
Execution Engine
     │
     ▼
Chain Adapter / Fee Router
     │
     ▼
Swap
     │
     ▼
Fill Reconciliation + Post-buy Watch
~~~

### Manual-first behavior

The Telegram bot is initially a **manual execution interface**.

When the user requests a BUY or SELL, M3M3 should first return a concise pre-trade report with:

- token identity and abbreviated contract address;
- current price / market cap / liquidity;
- expected slippage and price impact;
- holder concentration and holder-risk features when available;
- dev reputation/history;
- smart-wallet / wallet-intelligence context;
- CME / coordination activity;
- security/sellability checks;
- existing user exposure;
- deterministic Risk Engine result;
- clear WHY / warnings.

The user then explicitly confirms or cancels the trade.

The bot must use the same canonical pipeline as every other execution surface:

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

No direct Telegram command may bypass the Risk Engine or Execution Engine.

### Security

Telegram must never be treated as a secure key vault.

Rules:

- no private keys in Telegram messages;
- no private keys stored in bot chat state;
- no raw seed phrases;
- execution credentials remain server-side or use a future non-custodial signing architecture;
- sensitive actions require explicit confirmation;
- kill switch and exposure limits remain enforced server-side;
- user/session identity is mapped to the canonical M3M3 user/workspace model.

### Optional future execution fee

If M3M3 ever becomes a public or semi-public service, execution may support an optional protocol fee.

The fee policy must remain separate from trading logic:

~~~text
Execution Intent
      │
      ▼
Execution Engine
      │
      ▼
FeePolicy
  ├── NONE
  ├── FIXED
  └── PERCENTAGE
      │
      ▼
Chain-specific Fee Router
~~~

Current/default policy:

~~~text
FeePolicy = NONE
~~~

A future fee router could be implemented as:

- Solana program for Solana execution;
- EVM smart contract for Robinhood/EVM execution;
- another chain-specific adapter behind the same canonical interface.

The Telegram bot itself must not calculate or retain fees. Fee calculation and accounting belong to the server-side execution domain.

Any public/commercial activation of execution fees must require separate legal, security and smart-contract review before release.

### Product position

This future surface is intentionally distinct from the Android app and dashboard:

~~~text
Dashboard      → command center / research
Android        → mobile monitoring / alerts / controlled actions
Telegram Bot   → fast manual trade interface + M3M3 intelligence/risk context
~~~

All three surfaces consume the same M3M3 API and canonical intelligence.


---

## 17. Headless Core and Future Tooling Boundary

M3M3 must remain a **headless core**. The core must not know whether a request comes from Android, Web, Telegram, CLI, another AI agent or a future tool.

~~~text
                 CLIENTS / TOOLS
       ┌──────────┬──────────┬──────────┬──────────┐
       │          │          │          │          │
    Android      Web      Telegram      CLI      Future
       │          │          │          │          │
       └──────────┴──────────┴────┬─────┴──────────┘
                                  │
                             M3M3 API
                                  │
                          Intents / Commands
                                  │
                                  ▼
                              M3M3 CORE
                                  │
             ┌────────────────────┼────────────────────┐
             ▼                    ▼                    ▼
          Storage              Providers             AI
       SQLite/Postgres       RPC/GMGN/etc.         adapters
~~~

Architectural rule:

> **Tools generate intents and consume events. The core owns business logic, risk, intelligence and execution semantics.**

No client may implement its own canonical trading, risk or wallet-intelligence logic.

### Canonical intents

Future tools should converge on shared contracts instead of tool-specific business logic.

Conceptual example:

~~~text
ManualTradeIntent
├── user_id
├── workspace_id
├── chain
├── token
├── side
├── amount
├── requested_at
└── source
~~~

Possible sources:

~~~text
ANDROID
WEB
TELEGRAM
CLI
AI_AGENT
OTHER
~~~

Every execution-capable intent must enter the same canonical pipeline:

~~~text
Intent
  ↓
Preflight
  ↓
Risk Gate
  ↓
Quote / Requote
  ↓
Execution
  ↓
Fill Reconciliation
  ↓
Portfolio / Post-buy Watch
~~~

The source changes. The core path does not.

### Event consumption

Clients may consume the same canonical event/state surfaces:

- system health;
- token intelligence;
- wallet profiles;
- market outcomes;
- CME events;
- positions;
- risk decisions;
- alerts;
- Decision Journal;
- execution/fill status.

This should support WebSocket/event-stream delivery plus REST queries without creating frontend-specific truth.

---

## 18. Personal-first, Multi-user-safe

M3M3 remains primarily a personal system.

Expected near-term usage:

~~~text
Primary user
+
small number of trusted friends/testers
~~~

The project must **not** spend current engineering time building a public SaaS platform, billing system, public registration, organization management or enterprise RBAC.

However, contracts should avoid assuming that only one human can ever exist.

Recommended conceptual boundary:

~~~text
User
 └── Workspace
      ├── Agents
      ├── Watchlists
      ├── Risk Profile
      ├── Execution Accounts
      ├── AI Provider
      └── Preferences
~~~

Initially this can resolve to a single personal workspace.

### Global vs private data

Do not duplicate market truth per user.

~~~text
GLOBAL / SHARED
├── tokens
├── market observations
├── public wallet activity
├── holder intelligence
├── dev reputation
├── wallet graph evidence
└── CME / coordination evidence

PRIVATE / WORKSPACE-SCOPED
├── watchlists
├── agent configuration
├── AI credentials/configuration
├── risk preferences
├── execution accounts
├── positions
├── execution history
└── personal settings
~~~

This boundary allows limited multi-user access later without turning the current project into a SaaS implementation.

### Registration policy

If trusted friends are ever added before a public product exists, prefer:

~~~text
public_registration = false
~~~

Accounts can be provisioned administratively.

---

## 19. Future commercial optionality without SaaS-first design

Commercial use is **not a current goal** and may never be activated.

The architecture should merely avoid blocking these future options:

- free personal/community use;
- local AI via Ollama;
- BYOK AI providers;
- optional hosted AI;
- optional execution fee;
- optional paid specialized agents.

Monetization must remain outside core market-intelligence semantics.

~~~text
Core Intelligence
      │
      ▼
Execution / AI Service Boundary
      │
      ▼
Optional Policy
├── NONE
├── hosted AI usage
├── subscription
└── execution fee
~~~

Default:

~~~text
commercial_mode = disabled
FeePolicy = NONE
~~~

No billing, fee routing or commercial account machinery should be implemented until a real need exists.

---

## 20. Core Boundary Hardening before API/PostgreSQL

Current architecture is reusable and does **not** require a core rewrite.

The main technical debt to resolve before production PostgreSQL and broad client APIs is storage coupling.

Current reality includes SQLite-specific repositories and some campaign-level direct SQLite access. This is acceptable for the current prospective research phase.

Before PostgreSQL/API expansion, perform a bounded architecture phase:

~~~text
CORE BOUNDARY HARDENING
~~~

Goals:

1. define storage/repository protocols around canonical domain needs;
2. keep SQLite implementations for tests, replay and local research;
3. add PostgreSQL implementations behind the same contracts;
4. remove direct sqlite3/sqlite_master assumptions from orchestration where practical;
5. define canonical Intent / Command / Event contracts;
6. define user/workspace scoping only where data is actually private;
7. keep chain-specific behavior behind chain adapters;
8. keep Risk independent from clients and persistence;
9. create Execution contracts directly around the canonical preflight → quote → execution → reconciliation pipeline.

Target:

~~~text
Domain / Intelligence
        │
        ▼
Canonical Ports
   ┌────┼────┬───────────┐
   ▼    ▼    ▼           ▼
SQLite PG  RPC/API    AI adapters
~~~

This is a controlled refactor, not a redesign of Wallet Intelligence, Outcome semantics, lineage semantics, CME or Risk.

### Timing rule

Do not interrupt live prospective collection merely to perform cosmetic abstraction work.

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
Dashboard + Android
        ↓
PostgreSQL / VM migration
~~~

The real campaign data should inform the final repository boundaries rather than designing them blindly.
