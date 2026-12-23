# Instalación y uso de M3M3 Trencher

[English](START.md) · [Portada](README.es.md) · [Referencia técnica](INSTALL.md)

La demo funciona sin claves de proveedores, cartera ni campañas. Usa datos de prueba. El panel web y la API para Android se ejecutan como procesos independientes. El instalador prepara Python y SQLite. La aplicación Android se compila aparte.

## 1. Preparar el equipo

Usa Python 3.12 de 64 bits, Git y PowerShell 7 en Windows o Bash en Linux. Necesitas acceso a los paquetes de Python. La vía recomendada es clonar el repositorio.

```sh
git clone https://github.com/m3m3cryptos/M3M3-TRENCHER.git
cd M3M3-TRENCHER
```

Si has descargado el ZIP, descomprímelo en una carpeta nueva y vacía, fuera de cualquier otro repositorio, y entra en la que contiene pyproject.toml. La demo funciona tal cual. Las campañas registran la versión exacta del código con la que se ejecutan, así que necesitan un commit de Git. Crea uno local **antes** de instalar o de añadir claves. La primera orden debe fallar con «not a git repository». Si muestra una ruta, mueve la carpeta a otro sitio. Revisa la lista de archivos antes del commit.

Ese commit identifica tu copia, no la versión original, así que anota junto a tus resultados la versión y el SHA-256 del ZIP. Antes de cada campaña, `git status --short` no debe mostrar nada. Haz commit de tus cambios para que cada campaña apunte al código que usó.

```sh
git rev-parse --show-toplevel
git init
git add -A
git status --short
git -c user.name=local -c user.email=local@example.invalid commit -m "Local copy of release ZIP"
```

### Windows · PowerShell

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

Si falta Python 3.12, el instalador intenta instalarlo con el gestor del sistema donde está disponible. Si prefieres evitar cambios de sistema, instala antes Python 3.12 con venv y pip. Para incluir pytest, usa `./install.ps1 -Dev` o `./install.sh --dev`. Las pruebas HTTPS requieren OpenSSL 3.

**Cada terminal nueva** debe estar en la raíz y activar el entorno con la segunda línea de Windows o la tercera de Linux. También puedes sustituir `python` por `.\.venv\Scripts\python.exe` o `./.venv/bin/python` sin activar el entorno.

## 2. Comprobar la instalación

```sh
python -m pip check
python -m m3m3.install_preflight
python scripts/check_install.py
```

Busca PASS en el diagnóstico y dos líneas PASS en la prueba local. Esta última abre puertos temporales de bucle local, crea una cuenta desechable y comprueba el panel, el inicio de sesión, la lectura autenticada y el cierre de sesión. El instalador conserva .env y valida data/trenches.db. No borres una base existente para resolver un error.

## 3. Panel web · terminal A

```sh
python -m m3m3.dashboard.server --mode fixture --host 127.0.0.1 --port 8765
```

Abre [el panel](http://127.0.0.1:8765/) y comprueba [su estado](http://127.0.0.1:8765/api/v1/status). Déjalo abierto. El panel carece de autenticación y permite ajustes locales. Mantenlo en 127.0.0.1.

## 4. API para Android · terminal B

Crea el usuario una sola vez. Introduce una contraseña exclusiva de 12 a 256 caracteres cuando se solicite y repítela. Se guarda el estado local en `config/local/mobile_api/`. No lo compartas.

```sh
python -m m3m3.mobile_api.cli user add demo
python -m m3m3.mobile_api.cli user list
python -m m3m3.mobile_api.cli serve --mode fixture --host 127.0.0.1 --port 8766
```

Abre [capacidades de la API](http://127.0.0.1:8766/api/v1/capabilities) en el PC. Debe devolver JSON. En el puerto 8766, /api/v1/runs requiere autenticación y devuelve 401 sin sesión. La app inicia sesión en /api/v1/auth/login.

## 5. Conectar Android por USB · terminal C

Si ya tienes instalada la app, pasa al bloque de conexión USB. Para compilarla usa Node.js 22.13+ de la rama 22, npm, JDK 17 y Android Studio con SDK y Platform Tools. Configura ANDROID_HOME y añade adb al PATH. Conecta un móvil arm64 con depuración USB y autoriza tu PC. El cliente usa módulos nativos. Usa una compilación de desarrollo en lugar de Expo Go.

```sh
adb devices
cd apps/mobile
npm ci
npm run typecheck
npm run android
```

Cuando Expo inicie Metro deja esa terminal abierta. En otra terminal del PC, con un único dispositivo autorizado, ejecuta el bloque de conexión USB.

```sh
adb reverse tcp:8766 tcp:8766
adb reverse --list
```

En la app escribe **127.0.0.1:8766** en Servidor, sin http:// ni rutas. Desactiva SSL solo para esta prueba local por USB. Usa el usuario **demo** y tu contraseña. El reenvío permite que el móvil llegue al PC sin abrir puertos en la red. Si Metro usa el puerto 8081 y no conecta, prueba `adb reverse tcp:8081 tcp:8081`.

Para una red privada, vuelve a la terminal B, en la **raíz del repositorio** (no en apps/mobile) y con el entorno activado. Para el servidor de prueba con Ctrl+C. Los usuarios se guardan en `config/local/mobile_api/` dentro de la carpeta desde la que lanzas la orden, así que desde otra carpeta tu usuario no existiría. Usa una dirección concreta del servidor y TLS con un certificado válido para su nombre y de confianza para Android. Guarda la clave del certificado fuera del repositorio. Sustituye los valores de ejemplo. En la app escribe el nombre que cubre el certificado y activa SSL. Limita el acceso en el cortafuegos. No expongas el panel ni reenvíes puertos desde Internet.

```sh
python -m m3m3.mobile_api.cli serve --mode fixture --host 192.0.2.10 --port 8766 --tls-cert server.crt --tls-key server.key
```

## 6. Leer campañas existentes

Detén cada demo con Ctrl+C. Sustituye RUN_ID por el identificador de una campaña existente en esta raíz. Ejecuta cada línea en su propia terminal. Sin --run-id se usa la selección predeterminada. Un clon nuevo no contiene campañas privadas. Estas órdenes no arrancan una campaña.

```sh
python -m m3m3.dashboard.server --mode real --repository-root . --run-id RUN_ID --host 127.0.0.1 --port 8765
python -m m3m3.mobile_api.cli serve --mode real --repository-root . --run-id RUN_ID --host 127.0.0.1 --port 8766
```

## 7. Administración y diagnóstico

Consulta los comandos disponibles. Cambia la contraseña solo cuando sea necesario. Esto revoca las sesiones del usuario.

```sh
python -m m3m3.mobile_api.cli --help
python -m m3m3.mobile_api.cli sessions list
python -m m3m3.campaign.prospective_calibration_campaign_v1 --help
```

Para cambiar la contraseña ejecuta `python -m m3m3.mobile_api.cli user passwd demo`. Para terminar pulsa Ctrl+C en los servidores y Metro. Retira el túnel con `adb reverse --remove tcp:8766` y desactiva la depuración USB si ya no la necesitas.

- **Módulo ausente**. Comprueba `python -m pip --version` y la ruta de .venv.
- **pip sin paquetes**. Revisa el acceso al índice y la versión de Python. En Windows usa una carpeta corta.
- **Puerto ocupado**. Cambia --port y actualiza la URL, el cliente y el túnel.
- **Datos vacíos**. Comprueba el modo de cada servidor y el origen de la campaña.
- **Android**. Consulta [compilación](apps/mobile/README.md) y [firma y distribución](apps/mobile/RELEASE.md).

## 8. Ejemplo opcional de observación de Solana

Este bloque **sí consulta proveedores externos y escribe evidencias locales**. Antes de ejecutarlo, revisa [la configuración](INSTALL.md#local-configuration), las cuotas y el espacio disponible. No hace falta para la demo. Usa un identificador nuevo en cada campaña y el mismo identificador en sus consultas. Este ejemplo dura una hora más el tiempo de cierre y desactiva GMGN.

```sh
python -m m3m3.campaign.prospective_calibration_campaign_v1 start --campaign-id sample-sol-001 --chains solana --duration-seconds 3600 --checkpoint-interval 900 --gmgn-mode disabled --foreground
```

En otra terminal, consulta el estado. Ejecuta la última orden solo si necesitas detener la campaña antes de tiempo.

```sh
python -m m3m3.campaign.prospective_calibration_campaign_v1 status --campaign-id sample-sol-001
```

```sh
python -m m3m3.campaign.prospective_calibration_campaign_v1 stop --campaign-id sample-sol-001
```
