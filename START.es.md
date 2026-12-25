# Instalación y uso de M3M3 Trencher

[English](START.md) · [Portada](README.es.md) · [Referencia técnica](INSTALL.md)

La demo funciona sin claves de proveedores, cartera ni campañas. Usa datos de prueba. El panel web y la API para Android se ejecutan como procesos independientes. El instalador prepara Python y SQLite. La app Android es una [descarga aparte](#5-móvil-o-emulador--terminal-c).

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

## 5. Móvil o emulador · terminal C

Si ya tienes instalada la app, pasa a [Conectar la app](#conectar-la-app).

### Instalar la app publicada

Necesitas Android 7 o posterior. Abre [Releases](https://github.com/m3m3cryptos/M3M3-TRENCHER/releases), elige la versión `android-v` más reciente y descarga un APK y su archivo `.sha256`.

| Archivo | Dónde se usa |
| :--- | :--- |
| `m3m3-android-X.Y.Z.apk` | Móviles ARM de 64 bits y emuladores en ordenadores ARM |
| `m3m3-android-X.Y.Z-emulator.apk` | Emuladores en un PC con Windows o Linux (x86_64) |

Calcula el SHA-256 del APK y compáralo con el del archivo `.sha256`. Si no coinciden, borra el APK y descárgalo de nuevo.

- PowerShell: `Get-FileHash .\m3m3-android-X.Y.Z.apk -Algorithm SHA256`
- Linux: `sha256sum m3m3-android-X.Y.Z.apk`

En un móvil, abre el APK y permite la instalación cuando Android lo pida. En un emulador, arrastra el archivo a su ventana. Con adb sirve `adb install -r ARCHIVO.apk` en los dos casos. Para conectar con este PC por USB también necesitas adb, incluido en Android SDK Platform Tools.

Las versiones nuevas se instalan encima de la anterior. La app se conecta solo a tu propio servidor, así que sigue con [Conectar la app](#conectar-la-app).

### Compilarla tú mismo

Es opcional. Usa Node.js 22.13+ de la rama 22, npm, JDK 17 y Android Studio con SDK y Platform Tools. Configura ANDROID_HOME y añade adb al PATH. En Windows, clona el repositorio en una ruta corta, por ejemplo C:\dev\trencher.

**Elige el destino.** La app se compila para un solo tipo de procesador cada vez.

- **Móvil (arm64)**. Activa la depuración USB, conéctalo y autoriza tu PC. No hace falta ninguna variable.
- **Emulador en un PC con Windows o Linux (x86_64)**. En Android Studio abre Device Manager, crea un dispositivo con una imagen x86_64 de Android 14 y arráncalo. Después define la variable en la terminal C.
  - PowerShell: `$env:M3M3_ABIS = "x86_64"`
  - Linux: `export M3M3_ABIS=x86_64`
- **Emulador en un ordenador ARM**. Usa arm64, como un móvil. No hace falta ninguna variable.

Compila e instala. La primera compilación puede tardar más de media hora. En Windows escribe `.\gradlew.bat` en lugar de `./gradlew`.

```sh
adb devices
cd apps/mobile
npm ci
npx expo prebuild --platform android --clean
cd android
./gradlew assembleRelease
adb install -r app/build/outputs/apk/release/app-release.apk
```

Este APK lleva una clave de depuración y solo sirve para tus pruebas. Aparece como M3M3 DEV y se instala junto a la app publicada. Si Android responde INSTALL_FAILED_NO_MATCHING_ABIS, se compiló para el otro destino: revisa la variable y repite desde `npx expo prebuild`.

### Conectar la app

En un móvil, activa la depuración USB, conéctalo y autoriza tu PC. Con un único dispositivo conectado, reenvía el puerto. Funciona igual en un móvil y en un emulador.

```sh
adb reverse tcp:8766 tcp:8766
adb reverse --list
```

En la app escribe **127.0.0.1:8766** en Servidor, sin http:// ni rutas. Desactiva SSL solo para esta prueba local. Usa el usuario **demo** y tu contraseña. El reenvío permite que el móvil llegue al PC sin abrir puertos en la red.

Para una red privada, vuelve a la terminal B, en la **raíz del repositorio** (no en apps/mobile) y con el entorno activado. Para el servidor de prueba con Ctrl+C. Los usuarios se guardan en `config/local/mobile_api/` dentro de la carpeta desde la que lanzas la orden, así que desde otra carpeta tu usuario no existiría. Usa una dirección concreta del servidor y TLS con un certificado válido para su nombre y de confianza para Android. Guarda la clave del certificado fuera del repositorio. Sustituye los valores de ejemplo. En la app escribe el nombre que cubre el certificado y activa SSL. Limita el acceso en el cortafuegos. No expongas el panel ni reenvíes puertos desde Internet.

```sh
python -m m3m3.mobile_api.cli serve --mode fixture --host 192.0.2.10 --port 8766 --tls-cert server.crt --tls-key server.key
```

## 6. Leer campañas existentes

Detén cada demo con Ctrl+C. Sustituye RUN_ID por el identificador de una campaña existente en esta raíz. Un clon nuevo no contiene campañas privadas. Esto no arranca una campaña.

El panel y la API Android funcionan siempre juntos, sobre la misma raíz y la misma campaña, para que la app muestre lo mismo que el panel. Arráncalos con el lanzador en una sola terminal. Rechaza puertos ocupados, comprueba que los dos responden y para los dos si uno falla o se cierra. Ctrl+C o cerrar su ventana para los dos. `--state-dir` (ruta absoluta, nunca dentro de `data/`) guarda los usuarios, las sesiones y los APK publicados de la API; usa el mismo `--state-dir` en cada orden de `mobile_api.cli`.

```sh
python -m m3m3.mobile_api.launcher_v1 --repository-root . --run-id RUN_ID --state-dir "$PWD/config/local/mobile_api" --api-host 127.0.0.1
```

En Windows usa `--state-dir "$PWD\config\local\mobile_api"`. Añade `--tls-cert`/`--tls-key` para servir la API con TLS en una red privada.

## 7. Administración y diagnóstico

Consulta los comandos disponibles. Cambia la contraseña solo cuando sea necesario. Esto revoca las sesiones del usuario.

```sh
python -m m3m3.mobile_api.cli --help
python -m m3m3.mobile_api.cli sessions list
python -m m3m3.campaign.prospective_calibration_campaign_v1 --help
```

Para cambiar la contraseña ejecuta `python -m m3m3.mobile_api.cli user passwd demo`. Para terminar pulsa Ctrl+C en los servidores. Retira el túnel con `adb reverse --remove tcp:8766` y desactiva la depuración USB si ya no la necesitas.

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
