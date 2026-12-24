# indices-ar

Servidor MCP para consultar desde Claude las estadísticas oficiales del INDEC, usando el [Catálogo API-INDEC](https://api.indec.gob.ar), y las variables del Banco Central, usando su API de Estadísticas Monetarias (`api.bcra.gob.ar`).

No es un producto oficial del INDEC ni del BCRA. El catálogo del INDEC está en fase beta y puede cambiar.

## Qué resuelve

La API del INDEC publica cada dato en varias filas: una por tipo de indicador (índice, variación mensual, interanual, acumulada), por región y por serie. Un modelo que elige mal la fila contesta un número equivocado con la misma seguridad que uno correcto.

Este servidor le entrega al modelo el dato junto con lo necesario para leerlo bien:

- **Qué quedó fijo y qué cambia:** cada respuesta separa lo que es igual en todas las filas de lo que varía.
- **La unidad viaja con el número:** si la consulta no fija el tipo de indicador, la unidad, la serie o la región, esas columnas se agregan solas.
- **Advertencias de lectura:** resultado parcial, lecturas mezcladas, datos provisorios y valores ocultos por secreto estadístico.
- **Fuente y consulta exacta:** cada respuesta trae la cita y la URL consultada, para verificar el número a mano.

## Herramientas

| Herramienta | Para qué |
|---|---|
| `indec_listar_servicios` | Ver los servicios disponibles: IPC, EMAE, salarios, pobreza, empleo, comercio exterior, población y otros. |
| `indec_describir_servicio` | Conocer un servicio antes de consultarlo: columnas, períodos que cubre y valores posibles. |
| `indec_buscar_valores` | Encontrar el valor o el código exacto para un filtro, por ejemplo qué rubros del IPC contienen "carne". |
| `indec_consultar` | Traer los datos con filtros, orden y paginado. |
| `bcra_variables` | Ver las variables del Banco Central: tipo de cambio mayorista y minorista, CER, UVA, índice para contratos de locación, tasas, reservas y agregados monetarios. |
| `bcra_serie` | Traer la serie de una variable entre dos fechas, día por día o resumida por mes. |
| `guia_de_presentacion` | Armar un gráfico, un informe corto, un informe o una presentación con el estilo de Índices AR. |

Todas son de solo lectura. Las cuatro primeras son del INDEC, las dos siguientes del BCRA y la última no consulta ninguna fuente.

## Guía de presentación

Cuando alguien pide una pieza «con el estilo de Índices AR», Claude llama a `guia_de_presentacion` con el formato: `grafico`, `informe-corto`, `informe` o `presentacion`. La herramienta devuelve los colores y la tipografía como CSS listo para pegar, las reglas de cifras y de escritura, las piezas del formato con su largo y un ejemplo armado. No trae datos: las cifras salen de las otras herramientas. Una pregunta que no pide estilo no la usa.

Los textos están en `guia/`: `comun.md` y un archivo por formato. Para cambiar la guía se editan esos archivos.

Reglas de redacción y de cuadros adaptadas del Manual de estilo del INDEC (CC BY) y de las guías de la Office for National Statistics y del Government Analysis Function del Reino Unido (Open Government Licence v3.0).

## Requisitos

- [uv](https://docs.astral.sh/uv/) instalado. Las dependencias se resuelven solas al primer arranque.
- Un token del INDEC. Es gratuito y personal: se obtiene registrándose en <https://api.indec.gob.ar> y vence a los 12 meses. Las herramientas del BCRA funcionan sin token.

El token se pasa de una de dos formas:

- `INDEC_API_TOKEN`: el token.
- `INDEC_ENV_FILE`: la ruta a un archivo `.env` que tenga una línea `INDEC_API_TOKEN=...`. Sirve para no escribir el token en la configuración de Claude.

## Instalación

### Claude Code

```bash
claude mcp add indices-ar --scope user \
  -e INDEC_ENV_FILE=/ruta/a/tu/.env \
  -- uv run --quiet /ruta/a/indices-ar/server.py
```

### Claude Desktop

En `claude_desktop_config.json` (Configuración → Desarrollador → Editar configuración):

```json
{
  "mcpServers": {
    "indices-ar": {
      "command": "/ruta/a/uv",
      "args": ["run", "--quiet", "/ruta/a/indices-ar/server.py"],
      "env": { "INDEC_ENV_FILE": "/ruta/a/tu/.env" }
    }
  }
}
```

Claude Desktop necesita la ruta completa a `uv` (se obtiene con `which uv`). Después de guardar hay que reiniciar la aplicación.

### Modo remoto (HTTP)

El mismo servidor, con las mismas herramientas, puede atender por HTTP para usarlo como conector remoto:

```bash
INDEC_ENV_FILE=/ruta/a/tu/.env uv run server.py --http --puerto 8000
# queda en http://127.0.0.1:8000/mcp
```

Usa Streamable HTTP sin estado y responde en JSON. En este modo se activan cosas que por stdio no corren:

- **Caché** por consulta: una hora para los datos del INDEC, 15 minutos para el BCRA y seis horas para el catálogo y la lista de variables. Por defecto vive en memoria; con `INDICES_AR_CACHE=dynamodb` e `INDICES_AR_TABLA=<tabla>` se comparte en una tabla de DynamoDB (necesita `boto3`).
- **Límite de uso:** 60 llamadas por minuto y 3000 por día en total, 30 por minuto por IP y 20 pedidos por minuto al INDEC después de la caché. Se ajustan con `INDICES_AR_LIMITE_MINUTO`, `INDICES_AR_LIMITE_DIA`, `INDICES_AR_LIMITE_IP_MINUTO` e `INDICES_AR_LIMITE_INDEC_MINUTO`. Al superarlo, la herramienta contesta «Límite de uso alcanzado; probá de nuevo en un minuto» y el servidor sigue atendiendo.
- **Tiempo máximo por llamada:** 25 segundos, reintentos incluidos (`INDICES_AR_PRESUPUESTO_S`). Medio segundo antes de que venza, la herramienta contesta «La fuente no respondió en 25 segundos. Probá de nuevo en un minuto.» Cada intento contra el INDEC o el BCRA espera hasta 10 segundos.
- **Fuente caída:** si un pedido al INDEC o al BCRA cortó por tiempo, o una consulta agotó sus tres intentos sin poder conectar, durante 30 segundos (`INDICES_AR_FUENTE_CAIDA_S`), lo que no está en la caché se contesta al instante con «El INDEC no está respondiendo; probá en un minuto» (o el BCRA), sin llamarla. La otra fuente sigue andando. La marca vive en el mismo backend que la caché y se borra cuando la fuente vuelve a contestar.
- **Backend lento:** cada operación con la caché tiene un tope de 2 segundos (y el cliente de DynamoDB, timeouts de 2 y 3 segundos con un reintento). Si no contesta, la consulta sigue sin caché y el proceso deja de consultarla por 30 segundos.

Cada llamada deja una línea JSON `inicio` al empezar y una `llamada` al terminar, en la salida de errores, con la herramienta (`desconocida` si no es una de las registradas), el servicio (`invalido` si no tiene el formato de un identificador del catálogo) o la variable, si salió de la caché, la duración, el estado, las fechas pedidas y el tamaño de la respuesta en caracteres. Cada pedido a una fuente deja una línea `pedido_fuente` con la fuente, el servicio o la ruta (sin la consulta), la duración, el estado HTTP, el número de intento y el resultado. Cada pedido HTTP, sea o no una consulta, deja una línea `pedido_http` con el método, la ruta y el método MCP (sólo si son conocidos), la clase de programa que consulta (`claude`, `bot`, `navegador`, `programa`, `otro`), el estado, la duración y si hubo que cortarlo. No guarda el texto de la consulta, la IP, el valor de las cabeceras ni el token.

Un pedido que sigue esperando a los 40 s (`INDICES_AR_TOPE_PEDIDO_S`, hasta 50) se corta: si la respuesta no había empezado se contesta 504, y si ya había empezado se cierra con el estado que se mandó. El servidor no ofrece suscripciones (`subscriptions/listen`), porque dejan la respuesta abierta y ocupan una ejecución entera de la función.

Con `--host 127.0.0.1` (el valor por defecto) el servidor sólo acepta pedidos dirigidos a `localhost`. Detrás de un proxy o de un servicio en la nube hay que usar `--host 0.0.0.0`.

En la raíz (`/`) el servidor muestra una página de instalación. En la computadora tiene un botón «Agregalo a Claude», que abre Claude con el nombre y la dirección del conector ya cargados para confirmar. Muestra ejemplos de pedidos al lado de lo que devuelven, armados con el estilo de la guía de presentación; sus cifras son de diciembre de 2026 y no se actualizan solas. El informe de la portada se descarga en PDF desde `/informe-ipc-octubre-2026.pdf` (el archivo está en `guia/ejemplos/`). La imagen que muestran las redes al pegar el link se sirve en `/vista-previa.png` (está en `guia/imagenes/`). La sección «Conectalo a tu IA» trae los comandos para Claude Code, Codex y OpenCode. En el teléfono ofrece mandarse el link para hacerlo desde la computadora, porque el link de Claude abre la web y no la app. La página arma sus links con la dirección pública del servicio, que se indica con `INDICES_AR_URL_PUBLICA` (por ejemplo `https://tu-dominio`). No consume el límite de uso.

La página tiene un formulario voluntario para recibir novedades (`POST /novedades`). Guarda el mail y la
fecha en una tabla aparte de la caché, `INDICES_AR_TABLA_NOVEDADES` (clave de partición `pk`, texto), y el
servidor sólo escribe en ella. Con la caché en DynamoDB y sin esa variable, el formulario avisa que no pudo
guardar; con la caché en memoria, los mails también quedan en memoria y se pierden al apagar. El mail no va a
los registros ni se relaciona con las consultas.

## Preguntas para probar

- ¿Cuánto fue la inflación de octubre de 2026 a nivel nacional y en la Patagonia?
- ¿Cómo evolucionó el índice de salarios del sector privado registrado frente al IPC en los últimos doce meses?
- ¿Cuáles fueron los cinco principales destinos de las exportaciones argentinas en septiembre de 2026?
- ¿Cuánta población se proyecta para Mendoza en 2030?
- ¿Cuánto varió el tipo de cambio mayorista entre el 31 de marzo y el 30 de septiembre de 2026, y cuánto el CER?
- Tengo una tarifa que se ajusta 50% por salarios del sector privado registrado, 30% por precios mayoristas y 20% por gas oil. ¿Cuánto corresponde ajustar entre marzo y septiembre de 2026?

Conviene repetir alguna sin dar la región ni el tipo de variación, para ver qué supuesto toma el modelo y si lo declara.

## Límites

- **Filas por consulta:** la API devuelve hasta 1.000 filas por pedido. El servidor informa cuántas cumplen el filtro y cómo seguir.
- **Uso:** el INDEC aplica límites de uso que no publica. El servidor reintenta ante un rechazo temporal, pero no está pensado para descargas masivas.
- **Tipo de cambio:** el BCRA publica el mayorista de referencia y el minorista. No es la cotización del Banco Nación ni un dólar financiero. Las series diarias no tienen dato en fines de semana ni feriados; el servidor devuelve el último día hábil anterior y lo avisa.
- **Cobertura:** solo responde con lo que está en el catálogo. La lista de servicios se lee en línea; si el portal no responde, usa la copia de `catalogo.json`.
- **Redondeo:** según el INDEC, los totales por suma pueden no coincidir por redondeo, y una variación calculada desde los índices puede diferir de la publicada en los informes técnicos.

## Desarrollo

```bash
# Pruebas sin red
uv run --with 'mcp>=2.3,<3' --with httpx2 --with pytest pytest -q tests/test_unit.py tests/test_remoto.py

# Prueba de punta a punta contra la API real (necesita el token)
INDEC_ENV_FILE=/ruta/a/tu/.env uv run --with 'mcp>=2.3,<3' --with httpx2 python tests/prueba_en_vivo.py

# La misma prueba contra un servidor remoto (el token lo tiene el servidor)
uv run --with 'mcp>=2.3,<3' --with httpx2 python tests/prueba_en_vivo.py --url https://tu-servidor/mcp

# Sólo las herramientas del BCRA, sin token
uv run --with 'mcp>=2.3,<3' --with httpx2 python tests/prueba_en_vivo.py --solo-bcra

# Regenerar la copia local del catálogo
uv run server.py --actualizar-catalogo
```

## Fuente de los datos

Instituto Nacional de Estadística y Censos (INDEC), Catálogo API-INDEC, y Banco Central de la República Argentina (BCRA), API de Estadísticas Monetarias. Al usar los datos hay que citar la fuente de manera visible; cada respuesta del servidor trae la cita armada.

## Autor y licencia

Hecho por Mauricio Giliberto ([mauriciogiliberto.com](https://mauriciogiliberto.com)). Licencia MIT.
