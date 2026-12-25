<p align="center">
  <a href="README.md">English</a> · <a href="README.es.md">Español</a>
</p>

![M3M3 Trencher · Trading autónomo de memecoins con IA](docs/design/readme/trencher.es.svg)

<p align="center">
  <a href="START.es.md"><strong>Probar la demo</strong></a> &nbsp; · &nbsp;
  <a href="https://github.com/m3m3cryptos/M3M3-TRENCHER/releases">Descargar la app Android</a> &nbsp; · &nbsp;
  <a href="docs/analysis/reports/README.md">Informes</a> &nbsp; · &nbsp;
  <a href="docs/README.md">Documentación</a> &nbsp; · &nbsp;
  <a href="docs/VISION_AND_ROADMAP.md">Hoja de ruta</a> &nbsp; · &nbsp;
  <a href="LICENSE">AGPL-3.0-only</a>
</p>

# M3M3 Trencher · Trading autónomo de memecoins

Estamos construyendo un sistema de código abierto que pueda **detectar nuevas memecoins, decidir cuándo comprar o vender y gestionar cada posición de forma autónoma**. El objetivo es ganar dinero de forma sostenida, después de pagar todos los costes de operar y dentro de unos límites de riesgo definidos de antemano.

Empezamos por Solana. Queremos que Trencher pueda seguir a miles de candidatos, descartar los que no cumplen los requisitos y concentrar recursos en las posiciones que necesitan atención. La decisión más importante puede ser quedarse fuera.

> **Fase 1 de 6 · Modo sombra.** Hoy Trencher observa el mercado, registra decisiones simuladas y comprueba qué ocurrió después. No firma transacciones ni utiliza dinero real. Todavía no hemos demostrado rentabilidad.

## Qué queremos conseguir

- **Rentabilidad neta.** Medir cuánto quedaría realmente al cerrar una posición, descontando comisiones, deslizamiento, impacto en el precio y costes de ejecución fallida.
- **Autonomía con límites.** Gestionar entradas, exposición, reducciones y salidas. Si se supera el límite de pérdidas o cambia el comportamiento del mercado, el sistema deberá reducir el riesgo o detenerse.
- **IA que mejore las decisiones.** Entrenar modelos con datos recogidos por Trencher y compararlos con las reglas actuales sobre tokens que nunca hayan visto. Un modelo solo se incorporará si mejora los resultados sin saltarse los controles de riesgo.
- **Una arquitectura que pueda crecer.** Separar la captura de datos, las señales, el riesgo y la ejecución para poder sustituir un proveedor, probar otro modelo o ampliar la capacidad sin rehacer todo el sistema. Elegiremos las tecnologías por su precisión, latencia, fiabilidad y coste en pruebas comparables.

## Cómo funciona hoy

Cuando aparece un token, Trencher recoge datos de los proveedores y de la cadena. Conserva la fuente y el momento en que recibió cada dato. El motor combina las señales disponibles y propone una decisión. Un control de riesgo independiente puede aplazarla o bloquearla.

Trencher guarda la decisión y sus motivos en un registro que permite reproducirla sin conexión. Después observa el token a los **5, 10, 30 y 60 minutos**. Así podemos estudiar tanto los candidatos que eligió como los que dejó pasar.

## Hoja de ruta

| Fase | Objetivo | Qué necesitamos demostrar |
| :--- | :--- | :--- |
| **01 · Actual** | Observación y calibración | Reproducir decisiones con los datos disponibles en su momento y completar campañas de hasta 30 días con cierres verificables. |
| **02** | Validar la estrategia | Comprobar en distintos mercados si la estrategia, tras costes, supera a quedarse fuera, elegir al azar y aplicar una regla sencilla. |
| **03** | Entrenar modelos y agentes de IA | Mejorar las decisiones del motor actual en datos nuevos. Si un modelo falla, siguen vigentes las reglas de riesgo. |
| **04** | Simular operaciones completas | Probar entradas, gestión y salidas con precios y liquidez reales, latencia y condiciones de ejecución adversas. Ensayar la parada de emergencia. |
| **05** | Operar con capital mínimo y supervisión | Con autorización expresa, comparar las ejecuciones reales con las simuladas y comprobar los límites de exposición y pérdida diaria. |
| **06** | Alcanzar la autonomía | Operar de forma continua, detectar deterioros y reducir exposición o detenerse. Los límites de riesgo se mantienen. |

Cada fase tiene criterios de salida. Si una estrategia deja de ser rentable al incluir los costes, se descarta o se revisa. **Ningún modelo puede activar por sí solo el uso de dinero real.**

[Visión y hoja de ruta completa](docs/VISION_AND_ROADMAP.md) · [Estado actual](docs/CURRENT_STATE.md)

## El laboratorio de Trencher

Aquí ponemos a prueba las estrategias antes de darles más autonomía. Una pregunta sencilla revela un problema frecuente en las simulaciones. **¿Qué sabíamos realmente a las 10:00?**

Una actualización de liquidez lleva la hora **09:59**, pero llega a las **10:03**. Usarla para decidir a las **10:00** daría a la estrategia una ventaja imposible en directo. Por eso conservamos tanto la hora del evento como la de recepción.

### Una campaña real de observación

En una campaña de 24 horas en Solana reprodujimos cada decisión a partir de las evidencias guardadas. Una comprobación adicional de los candidatos descartados agotó el tiempo asignado. Era obligatoria, así que el verificador global devolvió `ERROR`.

| Comprobación · 14–15 dic 2026 | Resultado |
| :--- | ---: |
| Decisiones de Solana reproducidas sin conexión | **11.546 / 11.546** |
| Resultados conocidos entre los admitidos | 99,74–99,89 % |
| Cobertura de precios utilizables | 93,10–95,25 % |

Los rangos cubren 5, 10, 30 y 60 minutos. Solo a 5 minutos se alcanzó el objetivo del 95 % de cobertura de precios. Si falta el precio de salida, queda como desconocido. Ninguno de estos porcentajes mide ganancias.

[**Leer el informe completo →**](docs/analysis/reports/2026-12-15-close-24h-solana-220149.md) · [Limitaciones actuales](docs/CURRENT_STATE.md)

## Explora el panel

Empieza por **FIX**, el candidato ficticio de la captura. Hay datos de mercado, liquidez y seguridad. Faltan los de migración y procedencia. Sigue las líneas hasta el centro para ver cómo pueden coexistir una decisión de observar (**WATCH**) y un bloqueo por riesgo (**BLOCK**).

<p align="center">
  <a href="docs/design/readme/dashboard.webp"><img src="docs/design/readme/dashboard.webp" width="690" alt="Panel con el token ficticio FIX, órbita de decisión, señales y registro de eventos"></a>
  <br><sub>Datos de prueba · Pulsa para ampliar la captura</sub>
</p>

## Prueba la demo en tu equipo

Usa Python 3.12 de 64 bits y Git. El instalador necesita conexión para descargar paquetes. La demo usa datos de prueba y funciona sin cartera, claves de proveedores ni una campaña activa.

```sh
git clone https://github.com/m3m3cryptos/M3M3-TRENCHER.git
cd M3M3-TRENCHER
```

### Windows · PowerShell 7

```powershell
.\install.ps1
.\.venv\Scripts\Activate.ps1
```

### Linux · Bash

```bash
chmod +x install.sh
./install.sh
source .venv/bin/activate
```

### Ambos sistemas · Misma terminal

```sh
python scripts/check_install.py
python -m m3m3.dashboard.server --mode fixture --host 127.0.0.1 --port 8765
```

Busca dos líneas con `PASS` en la comprobación. Abre [**http://127.0.0.1:8765/**](http://127.0.0.1:8765/) y deja abierta esta terminal. El panel no tiene inicio de sesión. Mantenlo en la dirección local indicada y páralo con `Ctrl+C`.

<details>
<summary><strong>Conectar Android · API de solo lectura</strong></summary>

En una segunda terminal entra en la raíz del repositorio y activa el mismo entorno. Crea el usuario de demostración una sola vez. Introduce una contraseña exclusiva cuando se solicite.

```sh
python -m m3m3.mobile_api.cli user add demo
python -m m3m3.mobile_api.cli serve --mode fixture --host 127.0.0.1 --port 8766
```

Comprueba las [capacidades de la API](http://127.0.0.1:8766/api/v1/capabilities). Descarga la app firmada desde [Releases](https://github.com/m3m3cryptos/M3M3-TRENCHER/releases): `m3m3-android-X.Y.Z.apk` para un móvil o `m3m3-android-X.Y.Z-emulator.apk` para un emulador en un PC. La [guía de instalación](START.es.md#5-móvil-o-emulador--terminal-c) explica cómo comprobar el archivo, instalarlo y conectarlo a tu PC.

</details>

## Dónde seguir investigando

- **Investigación** · [Archivo de campañas](docs/analysis/reports/README.md) · [Hoja de ruta](docs/VISION_AND_ROADMAP.md)
- **Código** · [Motor Python](src/m3m3/) · [Android](apps/mobile/) · [Tests](tests/)
- **Instalación** · [Paso a paso](START.es.md) · [Referencia técnica](INSTALL.md) · [Seguridad](SECURITY.md)
- **Seguir el proyecto** · [X @m3m3cryptos](https://x.com/m3m3cryptos)

---

Software original · [AGPL-3.0-only](LICENSE) · El software y los datos de terceros conservan sus propias condiciones.
