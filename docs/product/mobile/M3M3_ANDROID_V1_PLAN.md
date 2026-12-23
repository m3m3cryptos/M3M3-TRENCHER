# M3M3 Android — Plan v1

Estado: **aprobado por el Owner (2026-11-12)**. Es el plan de entrega de la
primera versión de la app Android. No cambia el canon de producto
(`M3M3_ANDROID_PRODUCT_SPEC.md`, `M3M3_CLIENT_API_ARCHITECTURE.md`,
`docs/architecture/DEPLOYMENT_WEB_MOBILE.md`); registra qué parte de ese canon
entra en la v1 y las desviaciones aprobadas.

## 1. Punto de partida (verificado en el repo)

- El dashboard (`src/m3m3/dashboard/server.py`) usa `http.server` de la
  librería estándar; no hay FastAPI.
- Rutas GET actuales: `runs, status, tokens, tokens/{id}, decisions, providers,
  readiness, outcomes, activity, analytics, engines, coverage, logs, settings,
  boards`. Todas aceptan `run_id`, validado contra el índice de runs.
- Bind por defecto `127.0.0.1` con rechazo de Host no-loopback. Con
  `--host 0.0.0.0` no hay autenticación ni TLS, y se sirve todo, incluidos el
  Command Center estático, `logs`, `settings` y `boards`. Por eso **el móvil no
  debe conectarse al dashboard**.
- No existen todavía: `capabilities`, `instance_id`, autenticación, lista
  blanca de rutas para el móvil, rate limit, auditoría de accesos ni cursor en
  `activity`.

## 2. Decisiones del Owner

| # | Decisión |
|---|---|
| D1 | La red (VPN, firewall perimetral, exposición) la gestiona el Owner. La app solo pide `Servidor` (IP o host y puerto). La API no implementa listas de subredes. |
| D2 | Autenticación con **usuario y contraseña** (`POST /api/v1/auth/login`), como en DEPLOYMENT. Sin registro público: usuarios creados por CLI en el PC. |
| D3 | v1 **sin certificado autofirmado**. HTTP por defecto. El login tiene un interruptor **"Usar SSL (HTTPS)"** para activarlo más adelante sin cambiar la app. |
| D4 | Compilación con **GitHub Actions** (sin EAS, sin toolchain Android en el PC). |
| D5 | Se **adelanta Android** frente al orden de DEPLOYMENT (§7, §15, §20). La v1 solo lee el read model existente, no depende de Core Boundary Hardening. |
| D6 | La app usa **el diseño del dashboard web adaptado al móvil**, con componentes nativos (no WebView). |
| D7 | Tecnología: **React Native + Expo + TypeScript** (canon). |

## 3. Desviaciones aprobadas respecto al canon

1. **TLS opcional en v1** (la spec lo exige). Sin SSL, credenciales y tokens
   viajan en claro; el Owner lo acepta porque la red la controla él (VPN y
   firewall). El servidor deja preparado TLS por configuración.
2. **Sin verificación de huella de certificado** en v1 (va ligada a TLS). Sí se
   verifica el `instance_id`.
3. **Login usuario/contraseña** en lugar de emparejamiento por QR/código.
4. **Orden de entrega** adelantado (D5).

## 4. Alcance v1

Solo lectura, una instancia, usuarios provisionados por CLI.

### Pantallas

| Pantalla | Contenido | Fuente |
|---|---|---|
| Conexión | Servidor, usuario, contraseña, interruptor SSL; muestra `instance_id` | `capabilities`, `auth/login` |
| Inicio | Run seleccionado y su estado (`LIVE/CLOSED/HISTORICAL/UNKNOWN`), pulso, readiness, salud de providers | `runs`, `status`, `readiness`, `providers` |
| Actividad | Feed de eventos con filtros por tipo y enlace al token | `activity` |
| Tokens | Lista del run y detalle: identidad, decisión, riesgo, WHY, tarjetas por componente, procedencia | `tokens`, `tokens/{id}` |
| Ajustes | Servidor e `instance_id`, versión de API y app, tema, cerrar sesión, estado `READ_ONLY` | `capabilities` |

`MISSING`, `PARTIAL`, `DEGRADED` y `PENDING` se muestran siempre y nunca se
convierten en cero.

### Fuera de la v1

Watchlist, Alerts, notificaciones push, compartir con M3M3, Token Lab, QR,
autoactualización de APK, Cloudflare, modo AUTO, Wallets, biometría, caché
persistente offline y cualquier acción que no sea de lectura.

## 5. Backend: `m3m3-mobile-api`

Proceso **separado** del dashboard, en `src/m3m3/mobile_api/`, con la misma
línea técnica (librería estándar, sin dependencias nuevas). Reutiliza
`DashboardReadModelV1`; no duplica lógica de dominio.

### Rutas

| Ruta | Auth | Notas |
|---|---|---|
| `GET /api/v1/capabilities` | No | `server`, `api_version`, `instance_id`, `tls`, capacidades (`READ_ONLY`/`UNAVAILABLE`/`DISABLED`). Sin datos de runs. |
| `POST /api/v1/auth/login` | No | `{username, password}` → `access_token` (15 min) + `refresh_token` (30 días) |
| `POST /api/v1/auth/refresh` | Refresh | Rota el refresh token |
| `POST /api/v1/auth/logout` | Bearer | Revoca la sesión |
| `GET /api/v1/runs` | Bearer | |
| `GET /api/v1/status` | Bearer | `run_id` |
| `GET /api/v1/readiness` | Bearer | `run_id` |
| `GET /api/v1/providers` | Bearer | `run_id` |
| `GET /api/v1/activity` | Bearer | `run_id`, `limit` acotado |
| `GET /api/v1/tokens` | Bearer | `run_id`, `limit` acotado |
| `GET /api/v1/tokens/{id}` | Bearer | `run_id` |

Cualquier otra ruta o método → 404/405. Sin assets estáticos, `logs`,
`settings`, `boards`, `analytics`, `engines` ni `coverage`.

### Seguridad de aplicación

- Contraseñas con `hashlib.scrypt` y sal por usuario; comparación en tiempo
  constante.
- Tokens opacos aleatorios; el servidor guarda solo su hash. Revocables.
- Login: máximo 5 fallos por usuario+IP en 15 min, después bloqueo de 15 min.
- Límite general por sesión y tamaño máximo de cuerpo (4 KB).
- Auditoría en JSONL: login correcto/fallido, refresh, logout, revocación,
  rechazos. Nunca contraseñas, tokens ni cabeceras de autorización.
- Las respuestas no incluyen rutas locales del sistema de archivos ni secretos.
- `instance_id` estable, generado una vez y guardado en local.
- Usuarios, sesiones, `instance_id` y auditoría se guardan fuera de git, junto
  al estado local existente.

### Operación

- `--host` y `--port` configurables (por defecto `127.0.0.1:8766`); el Owner
  decide el bind y la exposición.
- `--tls-cert` / `--tls-key` opcionales; sin ellos sirve HTTP.
- CLI: `user add`, `user passwd`, `user disable`, `sessions list`,
  `sessions revoke`.
- Se arranca en una ventana visible; nunca en segundo plano oculto.
- Solo lee: no afecta a campañas en marcha.

## 6. App: `apps/mobile/`

- Expo + TypeScript, compilable con `expo prebuild` + Gradle (sin servicios de
  Expo en la nube).
- Navegación inferior: Inicio · Actividad · Tokens · Ajustes.
- `refresh_token` en `expo-secure-store` (Android Keystore). La contraseña
  nunca se guarda.
- Máquina de estados de conexión: `UNCONFIGURED → VERIFYING_INSTANCE →
  AUTHENTICATING → ONLINE`, y desde `ONLINE`: `DEGRADED · OFFLINE ·
  SESSION_EXPIRED · INSTANCE_MISMATCH · INCOMPATIBLE`.
- Si el `instance_id` cambia respecto al guardado, la app bloquea y pide
  confirmación explícita (fail-closed).
- HTTP sin cifrar habilitado en la configuración de red de la app solo porque
  D3 lo permite; con el interruptor SSL activo se exige HTTPS con validación
  estándar de Android.
- Refresco cada 10 s solo en primer plano y solo si el run es `LIVE`; en el
  resto, refresco manual.
- Caché solo en memoria. Al perder conexión se muestra `OFFLINE` con la hora
  del último dato; nunca se presenta como actual.
- El run seleccionado viaja en cada petición; cambiar de run cancela las
  peticiones en curso y limpia el estado.
- Ninguna llamada de escritura salvo `auth/*`.

### Diseño (D6)

- Mismos tokens de color que `src/m3m3/dashboard/static/styles.css` (temas
  oscuro y claro, colores de estado y de componente), copiados a un tema de la
  app.
- Test de paridad: falla si los colores de la app y de la web divergen.
- Adaptación móvil: una columna, navegación inferior, tamaños de letra
  legibles y escalables (el dashboard usa 6–8 px), objetivos táctiles
  adecuados.
- El grafo orbital del detalle de token se convierte en lista de tarjetas por
  componente con sus colores.
- Tipografía monoespaciada libre incluida en la app (p. ej. JetBrains Mono,
  licencia OFL), en lugar de Cascadia Code.
- Movimiento reducido respetado; lectores de pantalla con etiquetas.

## 7. Compilación y distribución

- Workflow de GitHub Actions disparado por tags `android-v*`.
- `expo prebuild` + `gradlew assembleRelease` en runner Ubuntu.
- Clave de firma generada una sola vez, guardada como secreto del repo y con
  copia de seguridad fuera de GitHub custodiada por el Owner. Siempre la misma
  clave.
- La APK firmada se adjunta a la release del tag.
- `versionCode` y `versionName` derivados del tag; el commit se muestra en
  Ajustes.
- Instalación manual (sideload) en el móvil del Owner.

## 8. Entregables y criterio de hecho

Cada entregable sigue el flujo de `claude/metodo-de-trabajo.md`: rama propia
implementada por un subagente Sonnet en la nube, revisión del diff con Opus
(y auditoría independiente en A1, que es de seguridad), tests en Windows y
fast-forward a `experiment/data-repository-prep` desde una conversación
`[M3M3 · Bxx]` con aprobación del Owner, y CI en verde. Sin PR ni commits de
merge. Mientras corra una campaña, en Windows solo tests focalizados; la suite
completa, tras el cierre.

| # | Entregable | Hecho cuando |
|---|---|---|
| A0 | Este plan | Integrado en `experiment/data-repository-prep` con las decisiones D1–D7 |
| A1 | `m3m3-mobile-api` | Tests: ruta fuera de lista → 404; método no permitido → 405; sin token, token caducado o revocado → 401; login bloqueado tras 5 fallos; refresh rota y el anterior deja de valer; `run_id` inválido → 400 y desconocido → 404; ninguna respuesta contiene rutas locales, contraseñas ni tokens de otros; la auditoría no contiene secretos; arranque con fixture y con un run real en Windows |
| A2 | Arranque operativo | El Owner arranca la API en ventana visible, crea su usuario por CLI y desde el móvil con su VPN obtiene `capabilities` y hace login |
| A3 | App base | Proyecto Expo en `apps/mobile/`; pantalla de Conexión; almacén seguro; máquina de estados con tests; `instance_id` distinto bloquea; interruptor SSL funcional |
| A4 | Pantallas | Inicio, Actividad, Tokens (lista y detalle) y Ajustes funcionando contra fixture y run real; estados `MISSING/PENDING/OFFLINE` visibles; test de paridad de colores en verde; un test confirma que no hay llamadas de escritura salvo `auth/*` |
| A5 | Build | Un tag `android-v0.1.0` genera la APK firmada en GitHub Actions; se instala en el móvil del Owner y Ajustes muestra versión y commit |

## 9. Riesgos y comprobaciones pendientes

- Los payloads del read model podrían contener rutas locales: A1 debe
  detectarlo y filtrarlas en la API móvil, sin tocar el dashboard.
- Leer el read model mientras corre una campaña: el dashboard ya lo hace;
  A1 lo verifica con un run `LIVE`.
- Sin SSL, cualquiera en la misma red sin cifrar podría ver credenciales:
  responsabilidad de red del Owner (D1, D3).
- Pérdida de la clave de firma: impide actualizar la app instalada sin
  desinstalarla.

## 10. Reparto de trabajo

- La conversación `[M3M3 · Android]` planifica, lanza subagentes Sonnet en la
  nube, revisa con Opus y sube las ramas de tarea a GitHub. **No toca el PC.**
- Las pruebas en Windows, la integración (fast-forward) y el borrado de ramas
  se hacen siempre en una conversación `[M3M3 · Bxx]`.
- A1, A3, A4 y el workflow de A5: subagentes Sonnet; A1 pasa además por el
  Auditor.
- A2 y la custodia de la clave de A5: el Owner, guiado desde una Bxx.
- Nada se toca en el checkout operacional; Android no lo necesita.
