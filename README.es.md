<p align="center">
  <a href="README.md">English</a> · <a href="README.es.md">Español</a>
</p>

![M3M3 TRENCHER — Modo sombra en Solana. Un evento de las 09:59 llega a las 10:03, después de la decisión de las 10:00.](docs/design/readme/trencher.es.svg)

<p align="center">
  <a href="START.es.md"><strong>Probar la demo</strong></a> &nbsp; · &nbsp;
  <a href="docs/analysis/reports/README.md">Informes</a> &nbsp; · &nbsp;
  <a href="docs/README.md">Documentación</a> &nbsp; · &nbsp;
  <a href="CONTRIBUTING.md">Contribuir</a> &nbsp; · &nbsp;
  <a href="LICENSE">AGPL-3.0-only</a>
</p>

# ¿Qué sabíamos realmente a las 10:00?

Una actualización de liquidez lleva la hora **09:59**. La recibimos a las **10:03**. Si ordenamos los datos por la hora del evento, podríamos usarla al simular una decisión de las **10:00**. En directo habríamos tenido que decidir sin ella.

**M3M3 Trencher** es un laboratorio de código abierto para investigar memecoins en Solana. Guarda las evidencias disponibles en cada decisión, sigue la evolución del token y permite reproducir la decisión sin conexión.

> **Solo modo sombra.** Todas las decisiones son simuladas. Trencher no firma transacciones ni envía órdenes. La rentabilidad sigue sin demostrarse.

## 11.546 decisiones coincidieron. ¿Por qué no se certificó la campaña?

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

Comprueba las [capacidades de la API](http://127.0.0.1:8766/api/v1/capabilities). El cliente Android se compila aparte. Sigue la [guía de USB y TLS](START.es.md) para conectar el móvil.

</details>

## Dónde seguir investigando

- **Investigación** · [Archivo de campañas](docs/analysis/reports/README.md) · [Hoja de ruta](docs/VISION_AND_ROADMAP.md)
- **Código** · [Motor Python](src/m3m3/) · [Android](apps/mobile/) · [Tests](tests/)
- **Instalación** · [Paso a paso](START.es.md) · [Referencia técnica](INSTALL.md) · [Seguridad](SECURITY.md)
- **Seguir el proyecto** · [X @m3m3cryptos](https://x.com/m3m3cryptos)

**¿Quieres contribuir?** Una buena primera prueba es una actualización de liquidez tardía. Si retrasas su llegada hasta después de la decisión, ¿puedes comprobar que queda fuera de la reproducción? Incluye un ejemplo mínimo y la decisión esperada en tu [pull request](CONTRIBUTING.md).

---

Software original · [AGPL-3.0-only](LICENSE) · El software y los datos de terceros conservan sus propias condiciones.
