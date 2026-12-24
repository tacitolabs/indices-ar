"""Modo remoto de indices-ar: caché, límite de uso y registros.

Sólo se activa con `server.py --http`. Por stdio el servidor no importa este módulo y se
comporta como siempre.

- Caché por URL pedida (sin el token, que viaja en una cabecera): INDEC 1 h, BCRA 15 min,
  catálogo del INDEC y listado de variables del BCRA 6 h.
- Límites: global por minuto y por día, por IP por minuto, y pedidos al INDEC por minuto
  después de la caché. Al superarlos la herramienta devuelve un error legible y el servicio
  sigue respondiendo.
- Backend intercambiable: memoria (un solo proceso) o DynamoDB (compartido entre los
  contenedores de Lambda). Se elige con INDICES_AR_CACHE=memoria|dynamodb.
- Presupuesto: cada llamada a una herramienta tiene un tiempo máximo, reintentos incluidos
  (INDICES_AR_PRESUPUESTO_S, 25 s). Al vencer se cancela lo que esté en curso y se devuelve un
  error legible, antes de que Lambda corte la ejecución.
- Fuente caída: si el INDEC o el BCRA cortaron por tiempo o no se pudo conectar en los últimos
  INDICES_AR_FUENTE_CAIDA_S segundos (30), lo que no está en la caché se responde al instante
  con un aviso, sin llamarla. La marca vive en el mismo backend: vale para todos los contenedores.
- Registros: líneas JSON a stderr. Por llamada a una herramienta, "inicio" al empezar y
  "llamada" al terminar; por pedido HTTP a una fuente, "pedido_fuente". La llamada anota también
  las fechas pedidas y el tamaño de la respuesta. Nunca guarda el texto de la consulta, la IP ni
  el token. La IP sólo vive, resumida con un hash, en la clave del contador del minuto.
- Novedades (POST /novedades): guarda el mail que alguien deja en la página, y nada más que eso
  y la fecha. El mail nunca va a los registros ni se cruza con las consultas.
- Página de instalación en la raíz (GET /): un botón que abre Claude con el conector cargado
  y, en el teléfono, la forma de mandarse el link para hacerlo desde la computadora.
"""
from __future__ import annotations

import asyncio
import contextvars
import hashlib
import hmac
import html
import json
import os
import re
import sys
import time
import urllib.parse
import zlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable

import anyio
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult, TextContent

MENSAJE_LIMITE = "Límite de uso alcanzado; probá de nuevo en un minuto"
MENSAJE_PRESUPUESTO = "La fuente no respondió en {segundos} segundos. Probá de nuevo en un minuto."
MENSAJE_FUENTE_CAIDA = {
    "indec": "El INDEC no está respondiendo; probá en un minuto.",
    "bcra": "El BCRA no está respondiendo; probá en un minuto.",
}

# Segundos de vida en la caché, por tipo de pedido.
TTL = {"indec": 3600, "catalogo": 6 * 3600, "bcra": 15 * 60, "bcra_variables": 6 * 3600}
# Tipos de pedido que salen hacia el INDEC (cuentan para su límite por minuto).
HACIA_INDEC = ("indec", "catalogo")
# A qué fuente le pide cada tipo de pedido (y cada valor de "fuente" en el registro).
FUENTE_DE = {"indec": "indec", "catalogo": "indec", "bcra": "bcra", "bcra_variables": "bcra"}
# DynamoDB acepta ítems de hasta 400 KB; lo que no entra comprimido no se guarda.
MAX_BYTES_ITEM = 350_000

# Tiempo máximo de una llamada a una herramienta, reintentos incluidos. Por debajo del timeout de la
# función (60 s): una fuente colgada no retiene la ejecución hasta que Lambda la corta.
PRESUPUESTO_S = 25.0
# Tope de cualquier pedido HTTP, sea o no una herramienta: más que el presupuesto y menos que los 60 s de la función.
TOPE_PEDIDO_S = 40.0
# Lo configurado en INDICES_AR_TOPE_PEDIDO_S no pasa de acá: tiene que cortar antes que Lambda.
TOPE_PEDIDO_MAXIMO_S = 50.0
# Tiempo para mandar el cierre después de un corte, si el cliente no lee.
CIERRE_S = 2.0
# Después de un corte por tiempo o de no poder conectar con una fuente, cuántos segundos se responde
# "no está respondiendo" sin pedirle nada.
FUENTE_CAIDA_S = 30
# El aviso de presupuesto sale este margen antes del presupuesto configurado: queda tiempo para cancelar,
# registrar y responder sin pasarse.
MARGEN_S = 0.5
# Tope de cada operación con el backend (caché, contadores, marcas). Un backend que no contesta en ese
# tiempo se trata como caído, y este proceso no lo vuelve a consultar durante PAUSA_BACKEND_S.
TOPE_BACKEND_S = 2.0
PAUSA_BACKEND_S = 30
# Formato de los identificadores del catálogo del INDEC. Lo que no cumple no se registra tal cual.
FORMATO_SLUG = re.compile(r"[a-z0-9_-]{1,80}")


# Fechas pedidas. Sólo se anota lo que tiene forma de fecha en una columna de período: ni un texto
# libre ni un número cualquiera llegan al registro.
_ANIO, _MES, _DIA = r"(?:19|20)\d{2}", r"(?:0[1-9]|1[0-2])", r"(?:0[1-9]|[12]\d|3[01])"
FORMATO_FECHA = re.compile(rf"{_ANIO}-{_MES}-{_DIA}")
FORMATO_PERIODO = re.compile(rf"(?:(?:eq|gte?|lte?)\.)?(?:{_ANIO}(?:-?{_MES}(?:-?{_DIA})?)?|{_MES}|[1-9])")
COLUMNAS_PERIODO = frozenset({"anio", "fecha", "mes", "periodo", "semestre", "trimestre"})

RUTA_NOVEDADES = "/novedades"
MAX_CUERPO_NOVEDADES = 2_000
MAX_LARGO_MAIL = 254
FORMATO_MAIL = re.compile(r"[a-z0-9.!#$%&'*+/=?^_`{|}~-]{1,64}@(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}")
NOVEDADES_IP_POR_MINUTO = 5
NOVEDADES_POR_DIA = 300


def fechas_pedidas(herramienta: str, argumentos: dict[str, Any]) -> dict[str, Any]:
    """Las fechas de una consulta, para el registro. En indec_consultar, `desde` es una fila y no se anota."""
    if herramienta == "bcra_serie":
        return {
            campo: argumentos[campo]
            for campo in ("desde", "hasta")
            if isinstance(argumentos.get(campo), str) and FORMATO_FECHA.fullmatch(argumentos[campo])
        }
    filtros = argumentos.get("filtros")
    if herramienta != "indec_consultar" or not isinstance(filtros, dict):
        return {}
    periodo: dict[str, list[str]] = {}
    for columna, valor in filtros.items():
        nombre = str(columna).lower()
        if nombre not in COLUMNAS_PERIODO:
            continue
        valores = [str(v) for v in (valor if isinstance(valor, list) else [valor])[:12]]
        validos = [v for v in valores if FORMATO_PERIODO.fullmatch(v)]
        if validos:
            periodo[nombre] = validos
    return {"periodo": periodo} if periodo else {}


def largo_de_respuesta(resultado: Any) -> int:
    """Caracteres de texto de la respuesta. Se guarda el número, nunca el contenido."""
    partes = resultado.get("content") if isinstance(resultado, dict) else getattr(resultado, "content", None)
    textos = (p.get("text") if isinstance(p, dict) else getattr(p, "text", None) for p in partes or [])
    return sum(len(t) for t in textos if isinstance(t, str))


class LimiteAlcanzado(ToolError):
    """Error previsto: llega al modelo como resultado con error y el servicio sigue respondiendo."""


class FuenteCaida(ToolError):
    """La fuente cortó por tiempo hace poco: se avisa sin volver a llamarla."""


_CLAVE_IP_LOCAL = os.urandom(32)


def _clave_ip() -> bytes:
    """Clave del resumen de IP. En Lambda es el token del INDEC (compartido entre contenedores, nunca se escribe);
    sin token, una clave aleatoria del proceso."""
    token = os.environ.get("INDEC_API_TOKEN", "")
    return hashlib.sha256(b"indices-ar|ip|" + token.encode()).digest() if token else _CLAVE_IP_LOCAL


@dataclass
class Limites:
    global_por_minuto: int = 60
    global_por_dia: int = 3000
    ip_por_minuto: int = 30
    indec_por_minuto: int = 20

    @classmethod
    def desde_entorno(cls) -> Limites:
        def entero(nombre: str, defecto: int) -> int:
            valor = os.environ.get(nombre, "").strip()
            return int(valor) if valor.isdigit() else defecto

        return cls(
            global_por_minuto=entero("INDICES_AR_LIMITE_MINUTO", 60),
            global_por_dia=entero("INDICES_AR_LIMITE_DIA", 3000),
            ip_por_minuto=entero("INDICES_AR_LIMITE_IP_MINUTO", 30),
            indec_por_minuto=entero("INDICES_AR_LIMITE_INDEC_MINUTO", 20),
        )


def segundos_del_entorno(nombre: str, defecto: float) -> float:
    """Un número de segundos positivo desde el entorno; si falta o no se entiende, el valor por defecto."""
    try:
        valor = float(os.environ.get(nombre, "").strip())
    except ValueError:
        return defecto
    return valor if 0 < valor < float("inf") else defecto


# --------------------------------------------------------------------------- backends


def config_dynamo() -> Any:
    """Timeouts cortos para DynamoDB: por defecto boto3 espera hasta 60 s por pedido, lo mismo que la función."""
    from botocore.config import Config

    return Config(connect_timeout=2, read_timeout=3, retries={"mode": "standard", "total_max_attempts": 2})


class Memoria:
    """Caché y contadores en memoria. Sirve para correr el modo remoto en una sola máquina."""

    def __init__(self, reloj: Callable[[], float] = time.time) -> None:
        self.reloj = reloj
        self._datos: dict[str, tuple[float, Any]] = {}

    def _vivo(self, clave: str) -> Any:
        guardado = self._datos.get(clave)
        if guardado and guardado[0] > self.reloj():
            return guardado[1]
        self._datos.pop(clave, None)
        return None

    async def leer(self, clave: str, consistente: bool = False) -> Any:
        return self._vivo(clave)

    async def guardar(self, clave: str, valor: Any, ttl: int) -> None:
        self._datos[clave] = (self.reloj() + ttl, valor)
        if len(self._datos) > 5000:  # limpieza simple de lo vencido
            for k in [k for k, (vence, _) in self._datos.items() if vence <= self.reloj()]:
                del self._datos[k]

    async def sumar(self, clave: str, ttl: int) -> int:
        actual = self._vivo(clave) or 0
        vence = self._datos[clave][0] if clave in self._datos else self.reloj() + ttl
        self._datos[clave] = (vence, actual + 1)
        return actual + 1

    async def borrar(self, clave: str) -> None:
        self._datos.pop(clave, None)


class Dynamo:
    """Caché y contadores en una tabla DynamoDB con clave de partición `pk` (texto) y TTL en `ttl`.

    El TTL nativo de DynamoDB borra con demora (puede tardar días), así que las lecturas
    descartan por su cuenta lo vencido.
    """

    def __init__(self, tabla: str, cliente: Any = None, reloj: Callable[[], float] = time.time) -> None:
        if cliente is None:
            import boto3  # sólo hace falta en este backend

            cliente = boto3.client("dynamodb", config=config_dynamo())
        self.tabla = tabla
        self.cliente = cliente
        self.reloj = reloj

    async def leer(self, clave: str, consistente: bool = False) -> Any:
        r = await asyncio.to_thread(
            self.cliente.get_item, TableName=self.tabla, Key={"pk": {"S": clave}}, ConsistentRead=consistente
        )
        item = r.get("Item")
        if not item or int(item["ttl"]["N"]) <= self.reloj():
            return None
        return json.loads(zlib.decompress(item["v"]["B"]))

    async def guardar(self, clave: str, valor: Any, ttl: int) -> None:
        cuerpo = zlib.compress(json.dumps(valor, ensure_ascii=False, separators=(",", ":")).encode("utf-8"), 6)
        if len(cuerpo) > MAX_BYTES_ITEM:
            return
        await asyncio.to_thread(
            self.cliente.put_item,
            TableName=self.tabla,
            Item={"pk": {"S": clave}, "v": {"B": cuerpo}, "ttl": {"N": str(int(self.reloj()) + ttl)}},
        )

    async def sumar(self, clave: str, ttl: int) -> int:
        r = await asyncio.to_thread(
            self.cliente.update_item,
            TableName=self.tabla,
            Key={"pk": {"S": clave}},
            UpdateExpression="ADD n :uno SET #t = if_not_exists(#t, :vence)",
            ExpressionAttributeNames={"#t": "ttl"},
            ExpressionAttributeValues={":uno": {"N": "1"}, ":vence": {"N": str(int(self.reloj()) + ttl)}},
            ReturnValues="UPDATED_NEW",
        )
        return int(r["Attributes"]["n"]["N"])

    async def borrar(self, clave: str) -> None:
        await asyncio.to_thread(self.cliente.delete_item, TableName=self.tabla, Key={"pk": {"S": clave}})


class NovedadesMemoria:
    """Mails de novedades en memoria: se pierden al apagar el servidor. Para probar en una máquina."""

    def __init__(self) -> None:
        self.filas: dict[str, dict[str, str]] = {}

    async def guardar(self, clave: str, mail: str, fecha: str) -> None:
        self.filas[clave] = {"mail": mail, "fecha": fecha}


class NovedadesDynamo:
    """Mails de novedades en su propia tabla DynamoDB (clave de partición `pk`, texto).

    Va aparte de la caché, que se puede borrar entera. Las filas no vencen y se leen sin este
    programa: `mail` y `fecha` son texto. El servidor sólo escribe, nunca las lee.
    """

    def __init__(self, tabla: str, cliente: Any = None) -> None:
        if cliente is None:
            import boto3

            cliente = boto3.client("dynamodb", config=config_dynamo())
        self.tabla = tabla
        self.cliente = cliente

    async def guardar(self, clave: str, mail: str, fecha: str) -> None:
        await asyncio.to_thread(
            self.cliente.put_item,
            TableName=self.tabla,
            Item={"pk": {"S": clave}, "mail": {"S": mail}, "fecha": {"S": fecha}},
        )


# --------------------------------------------------------------------------- registro por llamada


@dataclass
class Registro:
    desde_cache: int = 0
    pedidos_afuera: int = 0
    tipos: set[str] = field(default_factory=set)
    fuente_caida: bool = False


_registro: contextvars.ContextVar[Registro | None] = contextvars.ContextVar("indices_ar_registro", default=None)


def escribir_registro(linea: dict[str, Any]) -> None:
    print(json.dumps(linea, ensure_ascii=False, separators=(",", ":")), file=sys.stderr, flush=True)


# --------------------------------------------------------------------------- capa


class Capa:
    def __init__(
        self,
        backend: Any,
        limites: Limites | None = None,
        reloj: Callable[[], float] = time.time,
        registrar: Callable[[dict[str, Any]], None] = escribir_registro,
        presupuesto_s: float = PRESUPUESTO_S,
        fuente_caida_s: int = FUENTE_CAIDA_S,
        herramientas: Any = None,
        tope_backend_s: float = TOPE_BACKEND_S,
        novedades: Any = None,
    ) -> None:
        self.backend = backend
        self.novedades = novedades  # None: no hay dónde guardar mails y el formulario contesta error
        self.limites = limites or Limites()
        self.reloj = reloj
        self.registrar = registrar
        self.presupuesto_s = presupuesto_s
        self.fuente_caida_s = fuente_caida_s
        # Nombres de las herramientas registradas. Otro nombre se registra como "desconocida".
        self.herramientas: frozenset[str] = frozenset(herramientas or ())
        self.tope_backend_s = tope_backend_s
        self._cabeceras_vistas: set[tuple[str, ...]] = set()
        # Superado el límite global, este proceso rechaza sin tocar el backend hasta que cambie
        # el minuto (o el día): un aluvión de pedidos no se convierte en un aluvión de escrituras.
        self._bloqueado_hasta = 0.0
        # Un backend que no contestó a tiempo no se vuelve a consultar hasta este instante (reloj monótono).
        self._backend_en_pausa_hasta = 0.0
        # Marcas de fuente caída que este proceso puso o vio, con su vencimiento: las borra si la fuente vuelve.
        self._marcas_conocidas: dict[str, float] = {}

    # ------------------------------------------------------------------ backend con tope

    async def _op(self, operacion: str, llamada: Callable[[], Awaitable[Any]], defecto: Any = None) -> Any:
        """Una operación con el backend, con tope de tiempo. Si falla o tarda, devuelve `defecto`: una caché
        caída o lenta no tumba ni demora el servicio."""
        if time.monotonic() < self._backend_en_pausa_hasta:
            return defecto
        try:
            with anyio.fail_after(self.tope_backend_s):
                return await llamada()
        except TimeoutError as e:
            self._backend_en_pausa_hasta = time.monotonic() + PAUSA_BACKEND_S
            self._error_backend(operacion, e)
            return defecto
        except Exception as e:
            self._error_backend(operacion, e)
            return defecto

    # ------------------------------------------------------------------ caché

    async def traer(self, tipo: str, url: str, buscar: Callable[[], Awaitable[Any]]) -> Any:
        """Devuelve lo que diga la caché para `url`; si no está, llama a `buscar()` y lo guarda.

        `buscar()` tiene que devolver algo serializable a JSON. Los errores no se guardan.
        """
        registro = _registro.get()
        clave = "c#" + hashlib.sha256(url.encode("utf-8")).hexdigest()
        guardado = await self._op("leer", lambda: self.backend.leer(clave))
        if guardado is not None:
            if registro:
                registro.desde_cache += 1
                registro.tipos.add(tipo)
            return guardado
        fuente = FUENTE_DE.get(tipo)
        if fuente and await self.esta_caida(fuente):
            if registro:
                registro.fuente_caida = True
            raise FuenteCaida(MENSAJE_FUENTE_CAIDA[fuente])
        if tipo in HACIA_INDEC:
            minuto = int(self.reloj() // 60)
            if await self._sumar(f"l#indec#{minuto}", 120) > self.limites.indec_por_minuto:
                raise LimiteAlcanzado(MENSAJE_LIMITE)
        valor = await buscar()
        if registro:
            registro.pedidos_afuera += 1
            registro.tipos.add(tipo)
        await self._op("guardar", lambda: self.backend.guardar(clave, valor, TTL.get(tipo, 900)))
        return valor

    # ------------------------------------------------------------------ fuentes caídas

    async def esta_caida(self, fuente: str) -> bool:
        """Si la fuente quedó marcada como caída en los últimos `fuente_caida_s` segundos, en cualquier
        contenedor. Lectura consistente: una marca recién puesta o recién borrada se ve. Con el backend
        caído o lento, la da por viva: la caché no decide si se atiende."""
        caida = await self._op("leer", lambda: self.backend.leer(f"f#caida#{fuente}", consistente=True)) is not None
        if caida:
            self._marcas_conocidas[fuente] = self.reloj() + self.fuente_caida_s
        return caida

    async def marcar_caida(self, fuente: str) -> None:
        """Marca la fuente (o la fuente de un tipo de pedido: "catalogo" es el INDEC) para todos los contenedores."""
        fuente = FUENTE_DE.get(fuente, fuente)
        self._marcas_conocidas[fuente] = self.reloj() + self.fuente_caida_s
        await self._op("guardar", lambda: self.backend.guardar(f"f#caida#{fuente}", 1, int(self.fuente_caida_s)))

    async def fuente_responde(self, fuente: str) -> None:
        """La fuente contestó bien: si este proceso sabe de una marca vigente, la borra.

        Sólo consulta el backend si conoce una marca (la puso o la vio): un pedido normal no cuesta una
        escritura más. Una marca puesta por otro contenedor mientras este pedido estaba en vuelo vence sola.
        """
        fuente = FUENTE_DE.get(fuente, fuente)
        vence = self._marcas_conocidas.pop(fuente, 0.0)
        if vence > self.reloj():
            await self._op("borrar", lambda: self.backend.borrar(f"f#caida#{fuente}"))

    def registrar_pedido(self, fuente: str, ruta: str, ms: int, estado_http: int | None, intento: int, resultado: str) -> None:
        """Una línea por pedido HTTP a una fuente. Sin URL con parámetros, cabeceras ni nada de quien consulta."""
        self.registrar(
            {
                "evento": "pedido_fuente",
                "fuente": fuente,
                "ruta": ruta[:80],
                "ms": ms,
                "estado_http": estado_http,
                "intento": intento,
                "resultado": resultado,
            }
        )

    # ------------------------------------------------------------------ límites

    async def _sumar(self, clave: str, ttl: int) -> int:
        # Sin contador, el techo lo pone la concurrencia reservada de la función.
        return await self._op("sumar", lambda: self.backend.sumar(clave, ttl), defecto=0)

    async def chequear_llamada(self, ip: str | None) -> None:
        ahora = self.reloj()
        if ahora < self._bloqueado_hasta:
            raise LimiteAlcanzado(MENSAJE_LIMITE)
        minuto, dia = int(ahora // 60), time.strftime("%Y%m%d", time.gmtime(ahora))
        excedido = False
        if await self._sumar(f"l#global#m#{minuto}", 120) > self.limites.global_por_minuto:
            excedido = True
            self._bloqueado_hasta = (minuto + 1) * 60
        if await self._sumar(f"l#global#d#{dia}", 2 * 86400) > self.limites.global_por_dia:
            excedido = True
            self._bloqueado_hasta = max(self._bloqueado_hasta, (int(ahora // 86400) + 1) * 86400)
        if ip:
            # HMAC con una clave que no se guarda: sin la clave, el resumen no se revierte por fuerza bruta.
            resumen = hmac.new(_clave_ip(), f"{minuto}|{ip}".encode(), hashlib.sha256).hexdigest()[:16]
            if await self._sumar(f"l#ip#{resumen}#{minuto}", 120) > self.limites.ip_por_minuto:
                excedido = True
        if excedido:
            raise LimiteAlcanzado(MENSAJE_LIMITE)

    async def anotar_novedades(self, mail: str, ip: str | None) -> str:
        """Guarda un mail para avisar de novedades: "ok", "invalido", "limite" o "error".

        Usa contadores propios, así que no gasta el límite de las consultas. "ok" quiere decir que
        la tabla confirmó la escritura. La clave es un resumen del mail: anotarse dos veces deja una sola fila.
        """
        mail = mail.strip().lower()
        if len(mail) > MAX_LARGO_MAIL or not FORMATO_MAIL.fullmatch(mail):
            return "invalido"
        ahora = self.reloj()
        minuto, dia = int(ahora // 60), time.strftime("%Y%m%d", time.gmtime(ahora))
        if ip:
            resumen = hmac.new(_clave_ip(), f"n|{minuto}|{ip}".encode(), hashlib.sha256).hexdigest()[:16]
            if await self._sumar(f"l#nov#{resumen}#{minuto}", 120) > NOVEDADES_IP_POR_MINUTO:
                return "limite"
        if await self._sumar(f"l#nov#{dia}", 2 * 24 * 3600) > NOVEDADES_POR_DIA:
            return "limite"
        novedades = self.novedades
        if novedades is None:
            self.registrar({"evento": "novedades_sin_tabla"})
            return "error"
        clave = hashlib.sha256(mail.encode()).hexdigest()
        fecha = time.strftime("%Y-%m-%d", time.gmtime(ahora))

        async def guardar() -> bool:
            await novedades.guardar(clave, mail, fecha)
            return True

        return "ok" if await self._op("novedades", guardar, False) else "error"

    # ------------------------------------------------------------------ middleware MCP

    async def __call__(self, ctx: Any, call_next: Callable[[Any], Awaitable[Any]]) -> Any:
        """Middleware del SDK: envuelve cada `tools/call` con el límite, el presupuesto de tiempo y el registro.

        La línea "inicio" sale antes de tocar nada; la línea "llamada", al terminar. Una "inicio" sin su
        "llamada" es una ejecución que no terminó (la cortó Lambda).
        """
        if getattr(ctx, "method", None) != "tools/call":
            return await call_next(ctx)
        # El reloj arranca antes que nada, para que el aviso salga antes del presupuesto medido desde afuera.
        inicio = time.perf_counter()
        vence = anyio.current_time() + self.corte_s()
        params = ctx.params or {}
        argumentos = params.get("arguments") or {}
        nombre = params.get("name")
        herramienta = nombre if isinstance(nombre, str) and nombre in self.herramientas else "desconocida"
        self.registrar({"evento": "inicio", "herramienta": herramienta})
        linea: dict[str, Any] = {"evento": "llamada", "herramienta": herramienta}
        if "servicio" in argumentos:
            servicio = argumentos["servicio"]
            linea["servicio"] = servicio if isinstance(servicio, str) and FORMATO_SLUG.fullmatch(servicio) else "invalido"
        if isinstance(argumentos.get("variable"), int) and not isinstance(argumentos["variable"], bool):
            linea["variable"] = argumentos["variable"]
        linea.update(fechas_pedidas(linea["herramienta"], argumentos))
        cabeceras = getattr(getattr(ctx, "request", None), "headers", None)
        self._anotar_cabeceras(cabeceras)

        registro = Registro()
        token = _registro.set(registro)
        try:
            resultado: Any = None
            # Cancela de verdad lo que esté en curso (pedido HTTP, espera entre reintentos) al vencer.
            with anyio.CancelScope(deadline=vence) as alcance:
                resultado = await self._atender(ctx, call_next, linea, registro)
            if alcance.cancelled_caught:
                linea["estado"] = "presupuesto"
                texto = MENSAJE_PRESUPUESTO.format(segundos=f"{self.presupuesto_s:g}")
                return CallToolResult(content=[TextContent(type="text", text=texto)], is_error=True)
            return resultado
        except BaseException:
            linea["estado"] = "excepcion"
            raise
        finally:
            _registro.reset(token)
            linea["cache"] = (
                "-" if not (registro.desde_cache or registro.pedidos_afuera)
                else "hit" if not registro.pedidos_afuera
                else "miss" if not registro.desde_cache
                else "parcial"
            )
            linea["desde_cache"] = registro.desde_cache
            linea["pedidos_afuera"] = registro.pedidos_afuera
            linea["ms"] = round((time.perf_counter() - inicio) * 1000)
            self.registrar(linea)

    def corte_s(self) -> float:
        """Cuándo se corta por dentro: el presupuesto menos el margen (con presupuestos chicos, tres cuartos)."""
        return max(self.presupuesto_s - MARGEN_S, self.presupuesto_s * 0.75)

    async def _atender(self, ctx: Any, call_next: Callable[[Any], Awaitable[Any]], linea: dict[str, Any], registro: Registro) -> Any:
        try:
            await self.chequear_llamada(ip_del_cliente(ctx))
        except LimiteAlcanzado as e:
            linea["estado"] = "limite"
            return CallToolResult(content=[TextContent(type="text", text=str(e))], is_error=True)
        resultado = await call_next(ctx)
        es_error = bool(getattr(resultado, "is_error", False) or (isinstance(resultado, dict) and resultado.get("isError")))
        linea["estado"] = "error" if es_error else "ok"
        linea["caracteres"] = largo_de_respuesta(resultado)
        if es_error and registro.fuente_caida:
            linea["estado"] = "fuente_caida"
        elif es_error and _es_limite(resultado):
            linea["estado"] = "limite_indec"
        return resultado

    def _anotar_cabeceras(self, cabeceras: Any) -> None:
        """Registra qué cabeceras llegan (sólo los nombres, nunca los valores), una vez por combinación."""
        if not cabeceras:
            return
        nombres = tuple(sorted({str(k).lower() for k in cabeceras.keys()}))
        if nombres not in self._cabeceras_vistas and len(self._cabeceras_vistas) < 50:
            self._cabeceras_vistas.add(nombres)
            self.registrar({"evento": "cabeceras", "nombres": list(nombres)})

    def _error_backend(self, operacion: str, error: Exception) -> None:
        self.registrar({"evento": "error_cache", "operacion": operacion, "tipo": type(error).__name__})


# --------------------------------------------------------------------------- pedidos HTTP

METODOS_HTTP = frozenset({"GET", "POST", "HEAD", "OPTIONS", "DELETE", "PUT", "PATCH"})
METODOS_MCP = frozenset(
    {
        "initialize", "ping", "server/discover", "tools/list", "tools/call", "prompts/list", "prompts/get",
        "resources/list", "resources/templates/list", "resources/read", "resources/subscribe",
        "resources/unsubscribe", "subscriptions/listen", "completion/complete", "logging/setLevel",
        "notifications/initialized", "notifications/cancelled", "notifications/progress",
        "notifications/roots/list_changed",
    }
)
CUERPO_MAXIMO_A_LEER = 64 * 1024


def clase_de_cliente(agente: str) -> str:
    """Clase del programa que consulta, a partir del User-Agent. El valor original no se registra."""
    a = agente.lower()
    if not a:
        return "sin_dato"
    if "claudebot" in a or "anthropic-ai" in a:
        return "bot"
    if "claude" in a or "anthropic" in a:
        return "claude"
    if any(p in a for p in ("bot", "crawl", "spider", "scan", "monitor")):
        return "bot"
    if "mozilla/" in a:
        return "navegador"
    if any(p in a for p in ("python", "httpx", "node", "undici", "curl", "wget", "go-http", "okhttp", "java", "axios")):
        return "programa"
    return "otro"


def _leer_mensaje(cuerpo: bytes) -> tuple[str, Any]:
    """(método MCP conocido o una etiqueta fija, id del pedido). Nada más sale del cuerpo."""
    try:
        mensaje = json.loads(cuerpo)
    except (ValueError, RecursionError):
        return "ilegible", None
    if isinstance(mensaje, list):
        return "lote", None
    if not isinstance(mensaje, dict):
        return "ilegible", None
    ident = mensaje.get("id")
    if not isinstance(ident, (str, int)) or isinstance(ident, bool):
        ident = None
    if "method" not in mensaje:
        return "respuesta", ident
    metodo = mensaje["method"]
    return (metodo if isinstance(metodo, str) and metodo in METODOS_MCP else "desconocido"), ident


def acotar_pedidos(
    app: Any,
    tope_s: float | None = None,
    registrar: Callable[[dict[str, Any]], None] = escribir_registro,
) -> Any:
    """Envuelve la app: ningún pedido HTTP queda abierto más de `tope_s` y cada uno deja una línea `pedido_http`.

    El presupuesto de `Capa` sólo cubre las herramientas. Esto cubre lo demás: un método que deja la respuesta
    abierta o un cuerpo que no termina de llegar. La línea no lleva contenido, IP ni valores de cabeceras.

    El corte es una cancelación: vale para lo que espera (red, cola, cliente lento), no para código que bloquea
    el proceso ni para el que ignora la cancelación."""
    if tope_s is None:
        tope_s = segundos_del_entorno("INDICES_AR_TOPE_PEDIDO_S", TOPE_PEDIDO_S)
    tope = min(tope_s, TOPE_PEDIDO_MAXIMO_S)

    async def envoltura(scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await app(scope, receive, send)
            return
        inicio = time.monotonic()
        cuerpo = bytearray()
        metodo_mcp, ident = "-", None
        leido = empezada = terminada = False
        estado: int | None = None
        resultado = "error"

        async def recibir() -> Any:
            nonlocal metodo_mcp, ident, leido
            mensaje = await receive()
            if mensaje["type"] == "http.request" and not leido:
                cuerpo.extend(mensaje.get("body", b"")[: CUERPO_MAXIMO_A_LEER + 1 - len(cuerpo)])
                if len(cuerpo) > CUERPO_MAXIMO_A_LEER:
                    leido, metodo_mcp = True, "muy_largo"
                elif not mensaje.get("more_body", False):
                    leido = True
                    if cuerpo:
                        metodo_mcp, ident = _leer_mensaje(bytes(cuerpo))
                else:
                    metodo_mcp = "incompleto"
                if leido:
                    cuerpo.clear()
            return mensaje

        async def enviar(mensaje: Any) -> None:
            nonlocal empezada, terminada, estado
            if mensaje["type"] == "http.response.start":
                empezada, estado = True, mensaje["status"]
            await send(mensaje)
            # Recién acá: si el corte llega mientras se manda el final, la respuesta no terminó.
            if mensaje["type"] == "http.response.body" and not mensaje.get("more_body", False):
                terminada = True

        async def cerrar() -> None:
            if empezada:
                await enviar({"type": "http.response.body", "body": b"", "more_body": False})
                return
            error = {"code": -32000, "message": f"El pedido superó el tope de {tope:g} s y se cortó."}
            texto = json.dumps({"jsonrpc": "2.0", "id": ident, "error": error}, ensure_ascii=False).encode()
            cabeceras = [(b"content-type", b"application/json"), (b"content-length", str(len(texto)).encode())]
            await enviar({"type": "http.response.start", "status": 504, "headers": cabeceras})
            await enviar({"type": "http.response.body", "body": texto})

        try:
            with anyio.move_on_after(tope) as alcance:
                await app(scope, recibir, enviar)
            # cancel_called y no cancelled_caught: la app pudo haberse tragado la cancelación.
            if terminada or not alcance.cancel_called:
                resultado = "ok"
            else:
                resultado = "cortado"
                with anyio.move_on_after(CIERRE_S):
                    try:
                        await cerrar()
                    except Exception as e:  # p. ej. un final más corto que el content-length anunciado: uvicorn cierra
                        registrar({"evento": "cierre_fallido", "tipo": type(e).__name__})
        finally:
            agente = next((v for k, v in scope.get("headers", []) if k.lower() == b"user-agent"), b"")
            metodo, ruta = scope.get("method", ""), scope.get("path", "").rstrip("/") or "/"
            registrar(
                {
                    "evento": "pedido_http",
                    "metodo": metodo if metodo in METODOS_HTTP else "otro",
                    "ruta": ruta if ruta in ("/mcp", "/", RUTA_INFORME_PDF, RUTA_VISTA_PREVIA, RUTA_NOVEDADES) else "otra",
                    "mcp": metodo_mcp,
                    "cliente": clase_de_cliente(agente.decode("latin-1")),
                    "estado_http": estado,
                    "ms": round((time.monotonic() - inicio) * 1000),
                    "resultado": resultado,
                }
            )

    return envoltura


def _es_limite(resultado: Any) -> bool:
    for c in getattr(resultado, "content", None) or []:
        if MENSAJE_LIMITE in (getattr(c, "text", "") or ""):
            return True
    return False


def ip_del_cliente(ctx: Any) -> str | None:
    """IP de quien llama: la primera de X-Forwarded-For (Lambda Function URL la completa), o la del socket."""
    pedido = getattr(ctx, "request", None)
    if pedido is None:
        return None
    reenviada = (pedido.headers.get("x-forwarded-for") or "").split(",")[0].strip()
    if reenviada:
        return reenviada
    cliente = getattr(pedido, "client", None)
    return getattr(cliente, "host", None)


# --------------------------------------------------------------------------- arranque


def cargar_token_desde_ssm() -> None:
    """Si INDICES_AR_TOKEN_SSM nombra un parámetro, lee el token de ahí y lo deja en el entorno del proceso."""
    nombre = os.environ.get("INDICES_AR_TOKEN_SSM", "").strip()
    if not nombre or os.environ.get("INDEC_API_TOKEN"):
        return
    import boto3

    try:
        r = boto3.client("ssm").get_parameter(Name=nombre, WithDecryption=True)
        os.environ["INDEC_API_TOKEN"] = r["Parameter"]["Value"]
    except Exception as e:  # sin token igual funcionan las herramientas del BCRA
        escribir_registro({"evento": "token_no_disponible", "tipo": type(e).__name__})


def crear_capa() -> Capa:
    backend_nombre = os.environ.get("INDICES_AR_CACHE", "memoria").strip().lower()
    if backend_nombre == "dynamodb":
        tabla = os.environ.get("INDICES_AR_TABLA", "").strip()
        if not tabla:
            raise SystemExit("INDICES_AR_CACHE=dynamodb necesita INDICES_AR_TABLA con el nombre de la tabla.")
        backend: Any = Dynamo(tabla)
        # Sin tabla propia no se guardan mails: en la caché se perderían con ella.
        tabla_novedades = os.environ.get("INDICES_AR_TABLA_NOVEDADES", "").strip()
        novedades: Any = NovedadesDynamo(tabla_novedades) if tabla_novedades else None
    elif backend_nombre == "memoria":
        backend = Memoria()
        novedades = NovedadesMemoria()
    else:
        raise SystemExit(f"INDICES_AR_CACHE no reconocido: {backend_nombre}. Opciones: memoria, dynamodb.")
    return Capa(
        backend,
        Limites.desde_entorno(),
        presupuesto_s=segundos_del_entorno("INDICES_AR_PRESUPUESTO_S", PRESUPUESTO_S),
        fuente_caida_s=max(1, round(segundos_del_entorno("INDICES_AR_FUENTE_CAIDA_S", FUENTE_CAIDA_S))),
        novedades=novedades,
    )


# --------------------------------------------------------------------------- página de instalación

# Dirección pública del servicio. Detrás de CloudFront el Host que llega es el de la Function URL,
# así que no se deduce del pedido: se configura con INDICES_AR_URL_PUBLICA.
URL_PUBLICA_POR_DEFECTO = "https://indices.tacitolabs.com"
NOMBRE_CONECTOR = "Indices AR"
REPOSITORIO = "https://github.com/tacitolabs/indices-ar"
# El mismo link que server.LINK_SISTEMA_DE_DISENO (un test lo compara). Se repite porque server importa este módulo.
LINK_SISTEMA_DE_DISENO = "https://claude.ai/artifact/Tjtb4WZPs1uCiiDdZPbsPc"
CONTACTO = "indices@tacitolabs.com"
# El informe corto de la portada, en PDF: el ejemplo de guia/informe-corto.md impreso en A4. Viaja en guia/,
# que el paquete del Lambda ya lleva entera.
RUTA_INFORME_PDF = "/informe-ipc-octubre-2026.pdf"
ARCHIVO_INFORME_PDF = Path(__file__).with_name("guia") / "ejemplos" / "informe-ipc-octubre-2026.pdf"
# La imagen que muestran LinkedIn, WhatsApp y otros al pegar el link (og:image), de 1200 x 630.
RUTA_VISTA_PREVIA = "/vista-previa.png"
ARCHIVO_VISTA_PREVIA = Path(__file__).with_name("guia") / "imagenes" / "vista-previa.png"

CABECERAS_PAGINA = {
    "Cache-Control": "public, max-age=300",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "Content-Security-Policy": (
        "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src data:; "
        "connect-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"
    ),
}


def url_publica() -> str:
    return (os.environ.get("INDICES_AR_URL_PUBLICA", "").strip() or URL_PUBLICA_POR_DEFECTO).rstrip("/")


def enlace_de_instalacion(url_mcp: str) -> str:
    """Link de Claude que abre el diálogo «agregar conector personalizado» con nombre y dirección cargados.
    Claude sólo precarga el formulario: quien lo abre confirma."""
    datos = {"modal": "add-custom-connector", "connectorName": NOMBRE_CONECTOR, "connectorUrl": url_mcp}
    return "https://claude.ai/customize/connectors?" + urllib.parse.urlencode(datos, quote_via=urllib.parse.quote)


def pagina_instalar(base: str | None = None) -> str:
    base = (base or url_publica()).rstrip("/")
    url_mcp = f"{base}/mcp"
    url_pagina = f"{base}/"
    correo = "mailto:?" + urllib.parse.urlencode(
        {
            "subject": "Agregar Índices AR a Claude",
            "body": f"Abrí este link desde la computadora para agregar Índices AR a Claude:\n\n{url_pagina}\n",
        },
        quote_via=urllib.parse.quote,
    )
    valores = {
        "__URL_PAGINA__": url_pagina,
        "__URL_VISTA_PREVIA__": f"{base}{RUTA_VISTA_PREVIA}",
        "__URL_MCP__": url_mcp,
        "__ENLACE__": enlace_de_instalacion(url_mcp),
        "__CORREO__": correo,
        "__NOMBRE__": NOMBRE_CONECTOR,
        "__REPOSITORIO__": REPOSITORIO,
        "__SISTEMA__": LINK_SISTEMA_DE_DISENO,
        "__CONTACTO__": CONTACTO,
        "__CLAUDE_CODE__": f"claude mcp add --transport http indices-ar {url_mcp}",
        "__CODEX__": f"codex mcp add indices-ar --url {url_mcp}",
        "__OPENCODE__": f"opencode mcp add indices-ar --url {url_mcp}",
    }
    salida = PAGINA
    for marca, valor in valores.items():
        salida = salida.replace(marca, html.escape(valor, quote=True))
    return salida


RESPUESTAS_NOVEDADES = {
    "ok": (200, "Listo, quedaste en la lista. Te escribimos cuando haya novedades."),
    "invalido": (400, "Ese mail no parece completo. Revisalo y probá de nuevo."),
    "limite": (429, "Hubo muchos pedidos seguidos. Probá de nuevo más tarde."),
    "error": (503, "No pudimos guardar tu mail. Probá de nuevo en un rato."),
}

PAGINA_NOVEDADES = """<!doctype html>
<html lang="es-AR"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Índices AR</title><style>:root{color-scheme:light dark}body{font:18px/1.5 system-ui,sans-serif;max-width:32em;margin:15vh auto;padding:0 20px}</style></head>
<body><p>__MENSAJE__</p><p><a href="/#novedades">Volver a Índices AR</a></p></body></html>"""


def registrar_pagina(servidor: Any, capa: Capa | None = None) -> None:
    """Cuelga la página de instalación en la raíz, el PDF del informe de ejemplo, la imagen de vista previa y, con capa, el alta a novedades.

    No consumen el límite de las consultas.
    """
    from types import SimpleNamespace

    from starlette.requests import Request
    from starlette.responses import HTMLResponse, JSONResponse, Response

    @servidor.custom_route("/", methods=["GET"], include_in_schema=False)
    async def _pagina(pedido: Request) -> HTMLResponse:
        return HTMLResponse(pagina_instalar(), headers=CABECERAS_PAGINA)

    @servidor.custom_route(RUTA_INFORME_PDF, methods=["GET"], include_in_schema=False)
    async def _informe_pdf(pedido: Request) -> Response:
        cabeceras = {
            "Cache-Control": "public, max-age=86400",
            "X-Content-Type-Options": "nosniff",
            "Content-Disposition": 'attachment; filename="indices-ar-ipc-octubre-2026.pdf"',
        }
        contenido = await anyio.Path(ARCHIVO_INFORME_PDF).read_bytes()
        return Response(contenido, media_type="application/pdf", headers=cabeceras)

    @servidor.custom_route(RUTA_VISTA_PREVIA, methods=["GET"], include_in_schema=False)
    async def _vista_previa(pedido: Request) -> Response:
        cabeceras = {"Cache-Control": "public, max-age=86400", "X-Content-Type-Options": "nosniff"}
        contenido = await anyio.Path(ARCHIVO_VISTA_PREVIA).read_bytes()
        return Response(contenido, media_type="image/png", headers=cabeceras)

    if capa is None:
        return

    @servidor.custom_route(RUTA_NOVEDADES, methods=["POST"], include_in_schema=False)
    async def _novedades(pedido: Request) -> Response:
        cuerpo = b""
        async for parte in pedido.stream():
            cuerpo += parte
            if len(cuerpo) > MAX_CUERPO_NOVEDADES:
                break
        campos: dict[str, list[str]] = {}
        if len(cuerpo) <= MAX_CUERPO_NOVEDADES:
            campos = urllib.parse.parse_qs(cuerpo.decode("utf-8", "replace"))
        if campos.get("sitio"):  # campo oculto: sólo lo completa un programa
            resultado = "ok"
        else:
            ip = ip_del_cliente(SimpleNamespace(request=pedido))
            resultado = await capa.anotar_novedades(campos.get("mail", [""])[0], ip)
        estado, mensaje = RESPUESTAS_NOVEDADES[resultado]
        cabeceras = {**CABECERAS_PAGINA, "Cache-Control": "no-store"}
        if "application/json" in pedido.headers.get("accept", ""):
            return JSONResponse({"ok": resultado == "ok", "mensaje": mensaje}, status_code=estado, headers=cabeceras)
        return HTMLResponse(PAGINA_NOVEDADES.replace("__MENSAJE__", html.escape(mensaje)), status_code=estado, headers=cabeceras)


PAGINA = r"""<!doctype html>
<html lang="es-AR">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light dark">
<title>Índices AR: datos del INDEC y del BCRA en Claude</title>
<meta name="description" content="Conector para consultar desde Claude los datos del INDEC y del Banco Central, con período, unidad y fuente. Se agrega con un clic, sin cuenta ni clave.">
<link rel="canonical" href="__URL_PAGINA__">
<meta property="og:type" content="website">
<meta property="og:url" content="__URL_PAGINA__">
<meta property="og:title" content="Índices AR">
<meta property="og:description" content="Consultá los datos del INDEC y del BCRA desde Claude.">
<meta property="og:image" content="__URL_VISTA_PREVIA__">
<meta property="og:image:type" content="image/png">
<meta property="og:image:width" content="1200">
<meta property="og:image:height" content="630">
<meta property="og:image:alt" content="Índices AR: los datos del INDEC y del Banco Central en Claude">
<meta name="twitter:card" content="summary_large_image">
<link rel="icon" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 16 16'%3E%3Crect width='16' height='16' rx='2' fill='%23c93a17'/%3E%3Crect x='6.5' y='6.5' width='3' height='7' fill='%23f7f7f7'/%3E%3Cpath d='M6.6 5.1 10.4 2.3' stroke='%23f7f7f7' stroke-width='1.9'/%3E%3C/svg%3E">
<style>
/* Sistema de diseño de Índices AR: tokens y componentes de la página de instalación.
   Fuentes del sistema: la página no pide nada a otros servidores. */
:root{--fondo:#f7f7f7;--superficie:#ececec;--hoja:#ffffff;--tinta:#121212;--tinta-2:#3d3d3d;--tinta-3:#666666;--filete:#d2d2d2;--sobre-tinta:#f7f7f7;
--serie-principal:#c93a17;--comparacion:#1d4f91;--referencia:#8a8a8a;--tacito:#2c6663;--realce:#dedede;
--font-sans:system-ui,-apple-system,"Segoe UI",Roboto,"Helvetica Neue",Arial,sans-serif;
--font-mono:ui-monospace,SFMono-Regular,Menlo,Consolas,"Liberation Mono",monospace;
--esp-1:4px;--esp-2:8px;--esp-3:12px;--esp-4:16px;--esp-6:24px;--esp-8:32px;--esp-12:48px;--esp-16:64px;
--radio-pildora:999px;--radio-globo:14px;--filete-fino:1px;--filete-fuerte:1.5px;--barra-titulo:8px}
@media (prefers-color-scheme:dark){:root{--fondo:#121212;--superficie:#1e1e1e;--hoja:#181818;--tinta:#ededed;--tinta-2:#c4c4c4;--tinta-3:#9a9a9a;--filete:#363636;--sobre-tinta:#121212;
--serie-principal:#ff7a52;--comparacion:#9aa5ff;--referencia:#8c8c8c;--tacito:#7fc0b7;--realce:#2e2e2e}}
html{-webkit-text-size-adjust:100%}
body{margin:0}
.iar{background:var(--fondo);color:var(--tinta);font-family:var(--font-sans);font-size:16px;line-height:1.5;-webkit-font-smoothing:antialiased;text-rendering:optimizeLegibility}
.iar,.iar *{box-sizing:border-box}
.iar :where(h1,h2,h3,p,dl,dd,dt,figure,figcaption,ol,ul,table,pre,blockquote){margin:0;padding:0}
.iar :where(ol,ul){list-style:none}
.iar :where(a){color:inherit;text-decoration:underline;text-decoration-thickness:1px;text-underline-offset:3px}
.iar :focus-visible{outline:2px solid var(--tinta);outline-offset:2px}

.titulo-xl{font-size:100px;line-height:.92;font-weight:800;letter-spacing:-.045em}
.bajada{font-size:26px;line-height:1.3;font-weight:500;margin-top:var(--esp-6);max-width:34em;text-wrap:balance}
.titulo-m{font-size:32px;line-height:1.1;font-weight:800;letter-spacing:-.03em}
.titulo-s{font-size:20px;line-height:1.2;font-weight:700;letter-spacing:-.015em}
.cuerpo{font-size:16px;line-height:1.5;font-weight:400}
.rotulo{font-size:12px;line-height:1.3;font-weight:600;letter-spacing:.06em;text-transform:uppercase;color:var(--tinta-3)}

.iar-logo{display:inline-flex;align-items:center;gap:.5em;font-weight:800;font-size:19px;letter-spacing:-.03em;line-height:1;color:var(--tinta);text-decoration:none}
.iar-ico{width:1.25em;height:1.25em;flex:none}
.iar-ico .f{fill:var(--serie-principal)}.iar-ico .g{fill:var(--sobre-tinta)}.iar-ico .a{stroke:var(--sobre-tinta)}
.iar-barra::before{content:"";display:block;width:64px;height:var(--barra-titulo);background:var(--serie-principal);margin-bottom:var(--esp-6)}

.iar-boton{display:inline-flex;align-items:center;justify-content:center;gap:var(--esp-2);font:inherit;font-weight:600;font-size:17px;line-height:1;color:var(--sobre-tinta);background:var(--tinta);border:var(--filete-fuerte) solid var(--tinta);border-radius:var(--radio-pildora);padding:16px 30px;cursor:pointer;text-decoration:none}
.iar-boton:hover{background:var(--tinta-2);border-color:var(--tinta-2)}
.iar-boton--secundario{background:transparent;color:var(--tinta)}
.iar-boton--secundario:hover{background:var(--superficie);border-color:var(--tinta)}
.iar-boton--chico{font-size:13px;padding:6px 12px;border-width:1px}
.iar-boton--flecha{width:40px;height:40px;padding:0;font-size:18px}
.iar-boton-nota{font-size:15px;line-height:1.4;color:var(--tinta-2);margin-top:var(--esp-3)}

/* Pedido: lo que la persona le escribe a Claude */
.iar-pedido{background:var(--superficie);border-radius:var(--radio-globo) var(--radio-globo) var(--radio-globo) 4px;padding:var(--esp-4) var(--esp-4) var(--esp-4);display:flex;flex-direction:column;gap:6px}
.iar-pedido p{font-size:17px;line-height:1.4;font-weight:500;color:var(--tinta)}

/* Hoja: el resultado que devuelve Claude */
.iar-hoja{background:var(--hoja);border:var(--filete-fino) solid var(--filete);border-radius:6px;padding:var(--esp-6);font-variant-numeric:tabular-nums lining-nums}
.iar-hoja-pie{font-size:11.5px;line-height:1.4;color:var(--tinta-3);border-top:var(--filete-fino) solid var(--filete);padding-top:var(--esp-2);margin-top:var(--esp-4)}

/* Informe corto, versión compacta */
.ic .iar-barra::before{width:44px;height:6px;margin-bottom:var(--esp-4)}
.ic-estado{font-size:11.5px;font-weight:600;color:var(--tinta-2)}
.ic-titular{font-size:26px;line-height:1.1;font-weight:800;letter-spacing:-.025em;margin-top:6px}
.ic-sub{font-size:12px;color:var(--tinta-3);margin-top:4px}
.ic-cifras{margin-top:var(--esp-4);display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:var(--esp-4)}
.ic-cifra{border-top:var(--filete-fino) solid var(--filete);padding-top:var(--esp-2);display:flex;flex-direction:column;gap:4px}
.ic-cifra b{font-size:40px;line-height:1;font-weight:800;letter-spacing:-.04em}
.ic-cifra--principal b{color:var(--serie-principal)}
.ic-cifra span{font-size:11.5px;line-height:1.35;color:var(--tinta-2)}
.ic-grafico{margin-top:var(--esp-6)}
.ic-grafico figcaption{display:flex;flex-direction:column;gap:2px;margin-bottom:var(--esp-2)}
.ic-grafico figcaption b{font-size:15px;line-height:1.25}
.ic-grafico figcaption span{font-size:11.5px;color:var(--tinta-3)}

/* Barras horizontales */
.barras{display:flex;flex-direction:column;gap:5px}
.barra{display:grid;grid-template-columns:minmax(0,11.5em) minmax(0,1fr) 2.6em;gap:var(--esp-2);align-items:center;font-size:11.5px;line-height:1.25}
.barra > span:first-child{color:var(--tinta-2)}
.barra i{display:block;height:9px;min-width:2px;background:var(--referencia)}
.barra > span:last-child{text-align:right}
.barra--principal i{background:var(--serie-principal)}.barra--principal > span:last-child{font-weight:700}
.barra--comparacion i{background:var(--comparacion)}.barra--comparacion > span:last-child{font-weight:700}

/* Columnas */
.columnas{display:grid;grid-template-columns:repeat(12,minmax(0,1fr));gap:4px;align-items:end;height:150px}
.columna{display:flex;flex-direction:column;justify-content:flex-end;align-items:stretch;height:100%;gap:3px}
.columna b{font-size:10.5px;font-weight:500;text-align:center;color:var(--tinta-2)}
.columna i{display:block;background:var(--referencia)}
.columna--principal b{font-weight:800;color:var(--tinta)}.columna--principal i{background:var(--serie-principal)}
.columnas-eje{display:grid;grid-template-columns:repeat(12,minmax(0,1fr));gap:4px;border-top:var(--filete-fino) solid var(--tinta-3);padding-top:4px;font-size:10.5px;color:var(--tinta-3);text-align:center}
.columnas-anio{display:flex;justify-content:space-between;font-size:10.5px;color:var(--tinta-3);margin-top:2px}

/* Líneas */
.iar-linea{display:block;width:100%;height:auto;overflow:visible}
.iar-linea .grilla{stroke:var(--filete);stroke-width:1}
.iar-linea .base{stroke:var(--tinta-3);stroke-width:1}
.iar-linea .trazo{fill:none;stroke:var(--serie-principal);stroke-width:2.5;stroke-linejoin:round;stroke-linecap:round}
.iar-linea .trazo--provisorio{stroke-dasharray:4 4}
.iar-linea .punto{fill:var(--serie-principal)}
.iar-linea text{font-family:var(--font-sans);font-size:10.5px;fill:var(--tinta-3)}
.iar-linea .valor{font-size:12px;font-weight:700;fill:var(--tinta)}

/* Portada */
.iar-pagina{max-width:1120px;margin:0 auto;padding:var(--esp-4) var(--esp-16) var(--esp-16)}
.iar-portada{padding:var(--esp-12) 0 0}
.iar-escena{margin-top:var(--esp-12);display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1.5fr);grid-template-areas:"pedido resultado" "accion resultado";grid-template-rows:auto 1fr;column-gap:var(--esp-12);row-gap:var(--esp-8);align-items:start}
.iar-escena > .iar-hoja{grid-area:resultado}
.iar-escena-pedido{grid-area:pedido;display:flex;flex-direction:column;gap:var(--esp-3);padding-top:var(--esp-8)}
.iar-escena-flecha{font-size:14px;line-height:1.4;color:var(--tinta-2);display:flex;gap:var(--esp-2);align-items:baseline}
.iar-escena-flecha::before{content:"→";font-weight:700;color:var(--serie-principal)}
.iar-escena-accion{grid-area:accion;border-top:var(--filete-fuerte) solid var(--tinta);padding-top:var(--esp-6)}
.iar-escena-accion .cuerpo{color:var(--tinta-2);margin-bottom:var(--esp-4)}
.iar-acciones{display:flex;flex-wrap:wrap;gap:var(--esp-3)}

/* Secciones */
.iar-seccion{margin-top:var(--esp-16);padding-top:var(--esp-4);border-top:var(--filete-fuerte) solid var(--tinta)}
.iar-seccion-cabeza{display:flex;justify-content:space-between;align-items:end;gap:var(--esp-4);margin-bottom:var(--esp-6)}
.iar-seccion-intro{font-size:15px;color:var(--tinta-2);margin-top:var(--esp-2);max-width:40em;line-height:1.45}

/* Ejemplos: carrusel con scroll */
.iar-ejemplos{display:flex;gap:var(--esp-6);overflow-x:auto;scroll-snap-type:x mandatory;scroll-padding-left:0;padding-bottom:var(--esp-4);overscroll-behavior-x:contain;scrollbar-width:thin}
.iar-ejemplo{flex:0 0 min(410px,84vw);scroll-snap-align:start;display:flex;flex-direction:column;gap:var(--esp-3)}
.iar-ejemplo .iar-hoja{flex:1;padding:var(--esp-4) var(--esp-4) var(--esp-3);display:flex;flex-direction:column}
.iar-ejemplo .iar-hoja > figure{flex:1}
.iar-rol{display:flex;flex-direction:column;gap:2px;padding-bottom:var(--esp-1)}
.iar-rol p{font-size:14px;line-height:1.4;color:var(--tinta-2);min-height:2.8em}
.ej-titulo{font-size:16px;line-height:1.25;font-weight:700;letter-spacing:-.01em}
.ej-sub{font-size:11.5px;line-height:1.35;color:var(--tinta-3);margin:3px 0 var(--esp-4)}
.iar-ejemplo .iar-hoja-pie{margin-top:auto}
.iar-ejemplo .iar-hoja > figure + .iar-hoja-pie{margin-top:var(--esp-4)}

/* Agregarlo a mano */
.iar-conectar{display:flex;flex-direction:column;gap:var(--esp-8)}
.iar-conectar h3{margin-bottom:var(--esp-3)}
.iar-campos{border-top:var(--filete-fino) solid var(--filete)}
.iar-campo{display:grid;grid-template-columns:10em minmax(0,1fr) auto;gap:var(--esp-4);align-items:center;padding:var(--esp-2) 0;border-bottom:var(--filete-fino) solid var(--filete)}
.iar-campo dt{font-size:14px;color:var(--tinta-3)}
.iar-campo code{font-family:var(--font-mono);font-size:13px;line-height:1.5;overflow-wrap:anywhere}

/* Preguntas frecuentes */
.iar-preguntas{border-top:var(--filete-fino) solid var(--filete)}
.iar-preguntas details{border-bottom:var(--filete-fino) solid var(--filete)}
.iar-preguntas summary{list-style:none;cursor:pointer;display:flex;justify-content:space-between;gap:var(--esp-4);padding:var(--esp-4) 0;font-size:17px;font-weight:600;line-height:1.35}
.iar-preguntas summary::-webkit-details-marker{display:none}
.iar-preguntas summary::after{content:"+";font-weight:400;font-size:22px;line-height:1;color:var(--tinta-3);flex:none}
.iar-preguntas details[open] summary::after{content:"−"}
.iar-preguntas details p{padding:0 0 var(--esp-4);max-width:42em;color:var(--tinta-2)}

/* Pie */
.iar-pie{margin-top:var(--esp-16);border-top:var(--filete-fuerte) solid var(--tinta);padding-top:var(--esp-4);display:flex;flex-wrap:wrap;justify-content:space-between;align-items:flex-end;gap:var(--esp-6)}
.iar-pie-texto{display:flex;flex-direction:column;gap:var(--esp-2);font-size:12.5px;line-height:1.45;color:var(--tinta-3);max-width:44em}
.iar-tacito{display:flex;align-items:center;gap:var(--esp-2);font-size:13px;color:var(--tinta-2);white-space:nowrap}
.iar-tacito svg{height:19px;width:auto;--ink:var(--tinta);--accent:var(--tacito)}

/* Barra de navegación fija */
.iar-nav{position:sticky;top:0;z-index:10;background:var(--fondo);border-bottom:var(--filete-fino) solid var(--filete)}
.iar-nav-in{max-width:1120px;margin:0 auto;padding:var(--esp-3) var(--esp-16);display:flex;align-items:center;gap:var(--esp-8)}
.iar-nav-links{display:flex;gap:var(--esp-6);font-size:14px;font-weight:500;flex:1;min-width:0;overflow-x:auto;scrollbar-width:none}
.iar-nav-links a{text-decoration:none;color:var(--tinta-2);white-space:nowrap;padding:var(--esp-1) 0}
.iar-nav-links a{border-bottom:2px solid transparent}
.iar-nav-links a:hover{color:var(--tinta)}
.iar-nav-links a[aria-current="true"]{color:var(--tinta);font-weight:600;border-bottom-color:var(--serie-principal)}
.iar-nav-accion{flex:none}
.iar [id]{scroll-margin-top:80px}
html{scroll-behavior:smooth}
@media (prefers-reduced-motion:reduce){html{scroll-behavior:auto}}
.iar-rol-ico{width:22px;height:22px;flex:none;fill:none;stroke:var(--serie-principal);stroke-width:2;stroke-linecap:round;stroke-linejoin:round}
.iar-rol .titulo-s{display:flex;align-items:center;gap:var(--esp-2)}
.iar-rotulo-chat{display:flex;align-items:center;gap:6px}
.iar-rotulo-chat svg{width:16px;height:16px;fill:none;stroke:var(--serie-principal);stroke-width:2;stroke-linejoin:round}

/* Botones de ícono: copiar y descargar */
.iar-icono{display:inline-flex;align-items:center;justify-content:center;width:32px;height:32px;padding:0;border:0;border-radius:8px;background:transparent;color:var(--tinta-3);cursor:pointer;flex:none}
.iar-icono:hover{background:var(--realce);color:var(--tinta)}
.iar-icono svg{width:18px;height:18px;fill:none;stroke:currentColor;stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round}
.iar-icono .i-listo{display:none}
.iar-icono.listo .i-copiar{display:none}.iar-icono.listo .i-listo{display:block}.iar-icono.listo{color:var(--serie-principal)}
.iar-icono--esquina{position:absolute;top:8px;right:8px}
.iar-pedido,.iar-hoja{position:relative}
.iar-pedido{padding-right:48px}
.iar-hoja > .iar-icono--esquina{top:12px;right:12px}
.iar-contacto-texto{color:var(--tinta-2);max-width:40em}
.iar-nov{margin-top:var(--esp-4);max-width:40em}
.iar-nov label{display:block;margin-bottom:var(--esp-2)}
.iar-nov-fila{display:flex;flex-wrap:wrap;gap:var(--esp-3)}
.iar-nov input[type=email]{flex:1 1 15em;min-width:0;min-height:52px;padding:0 24px;font:inherit;font-size:17px;color:var(--tinta);background:var(--superficie);border:var(--filete-fuerte) solid var(--tinta);border-radius:var(--radio-pildora)}
.iar-nov button[disabled]{cursor:default;opacity:.65}
.iar-nov-estado{min-height:1.5em;margin-top:var(--esp-3)}
.iar-nov-nota{font-size:15px;line-height:1.5;color:var(--tinta-2);margin-top:var(--esp-2)}
.iar-nov-trampa{position:absolute;left:-9999px;width:1px;height:1px;overflow:hidden}
.iar-contacto{display:flex;flex-wrap:wrap;align-items:center;gap:var(--esp-4);margin-top:var(--esp-4);font-size:24px;font-weight:700;letter-spacing:-.01em}
.iar-contacto a{text-decoration-thickness:2px;text-underline-offset:5px;text-decoration-color:var(--serie-principal);overflow-wrap:anywhere}
.compu .para-movil,.movil .para-compu{display:none}
@media (max-width:860px){
 .iar-escena{grid-template-columns:minmax(0,1fr);grid-template-areas:"pedido" "resultado" "accion";grid-template-rows:auto;row-gap:var(--esp-6)}
 .iar-escena-pedido{padding-top:0}
 .iar-escena-flecha::before{content:"↓"}
}
@media (max-width:640px){
 .iar-pagina{padding:var(--esp-6) var(--esp-4) var(--esp-12)}
 .iar-nav-in{padding:var(--esp-3) var(--esp-4);gap:var(--esp-4)}
 .iar-nav-links{gap:var(--esp-4);font-size:13.5px}
 .iar-nav-accion{display:none}
 .iar-nav-amano{display:none}
 .iar-portada{padding-top:var(--esp-8)}
 .titulo-xl{font-size:60px;line-height:.95;letter-spacing:-.04em}
 .bajada{font-size:20px}
 .iar-escena{margin-top:var(--esp-8)}
 .iar-hoja{padding:var(--esp-4)}
 .ic-titular{font-size:22px}
 .ic-cifras{gap:var(--esp-2)}
 .ic-cifra b{font-size:28px}
 .barra{grid-template-columns:minmax(0,8.5em) minmax(0,1fr) 2.4em;gap:6px}
 .iar-seccion{margin-top:var(--esp-12)}
 .iar-flechas{display:none}
 .iar-campo{grid-template-columns:minmax(0,1fr) auto;gap:2px var(--esp-4)}
 .iar-campo dt{grid-column:1 / -1}
 .iar-pie{flex-direction:column;align-items:flex-start}
}
</style>
</head>
<body class="iar">
<header class="iar-nav"><div class="iar-nav-in">
<a class="iar-logo" href="__URL_PAGINA__"><svg class="iar-ico" viewBox="0 0 24 24" aria-hidden="true"><rect class="f" width="24" height="24" rx="3"/><rect class="g" x="10" y="9.5" width="4" height="10.5"/><path class="a" d="M10.4 7.3 15.6 3.6" stroke-width="2.7"/></svg>Índices AR</a>
<nav class="iar-nav-links" aria-label="Secciones de la página"><a href="#para-quien">Para quién</a><a class="iar-nav-amano" href="#conectar">Conectar</a><a href="#preguntas">Preguntas</a><a href="#contacto">Contacto</a></nav>
<a class="iar-boton iar-boton--chico iar-nav-accion para-compu" href="__ENLACE__" target="_blank" rel="noopener">Agregalo a Claude</a>
</div></header>
<div class="iar-pagina">
<main>
<section class="iar-portada">
<h1 class="titulo-xl iar-barra">Índices AR</h1>
<p class="bajada">Consultá los datos del INDEC y del BCRA desde Claude.</p>

<div class="iar-escena">
<div class="iar-escena-pedido">
<p class="rotulo iar-rotulo-chat"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M4 5h16v11H9l-5 4z"/></svg>Le pedís a Claude</p>
<blockquote class="iar-pedido"><p>Armame un informe corto sobre la inflación de octubre con el estilo de Índices AR.</p><button class="iar-icono iar-icono--esquina" type="button" data-copia="Armame un informe corto sobre la inflación de octubre con el estilo de Índices AR." aria-label="Copiar el pedido" title="Copiar el pedido"><svg class="i-copiar" viewBox="0 0 24 24" aria-hidden="true"><rect x="8" y="8" width="13" height="13" rx="2.5"/><path d="M16 8V5.5A2.5 2.5 0 0 0 13.5 3h-8A2.5 2.5 0 0 0 3 5.5v8A2.5 2.5 0 0 0 5.5 16H8"/></svg><svg class="i-listo" viewBox="0 0 24 24" aria-hidden="true"><path d="M20 6 9 17l-5-5"/></svg></button></blockquote>
<p class="iar-escena-flecha">Claude consulta al INDEC y te devuelve el informe.</p>
</div>

<article class="iar-hoja ic" aria-label="Ejemplo de resultado: informe corto del IPC de octubre de 2026">
<a class="iar-icono iar-icono--esquina" href="informe-ipc-octubre-2026.pdf" download aria-label="Descargar el informe en PDF" title="Descargar el informe en PDF"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 3v12M7 10l5 5 5-5M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/></svg></a>
<div class="iar-barra"></div>
<p class="ic-estado">Índice de precios al consumidor · octubre de 2026</p>
<h2 class="ic-titular">La inflación mensual fue de 2,2% en octubre</h2>
<p class="ic-sub">Nivel general, total del país, variación porcentual.</p>
<div class="ic-cifras">
<p class="ic-cifra ic-cifra--principal"><b>2,2%</b><span>Mensual, respecto de septiembre</span></p>
<p class="ic-cifra"><b>33,1%</b><span>Interanual, respecto de octubre de 2025</span></p>
<p class="ic-cifra"><b>26,3%</b><span>Acumulada desde diciembre de 2025</span></p>
</div>
<figure class="ic-grafico"><figcaption><b>Vivienda subió casi el doble que el nivel general</b><span>IPC por división, total del país, variación mensual en %</span></figcaption>
<div class="barras" role="img" aria-label="Vivienda subió 4,2% contra 2,2% del nivel general. Le siguen Recreación y cultura con 3,3% y Bienes y servicios varios con 2,3%.">
<div class="barra barra--principal"><span>Vivienda, agua, electricidad y gas</span><i style="width:100%"></i><span>4,2</span></div>
<div class="barra"><span>Recreación y cultura</span><i style="width:78.6%"></i><span>3,3</span></div>
<div class="barra"><span>Bienes y servicios varios</span><i style="width:54.8%"></i><span>2,3</span></div>
<div class="barra barra--comparacion"><span>Nivel general</span><i style="width:52.4%"></i><span>2,2</span></div>
<div class="barra"><span>Prendas de vestir y calzado</span><i style="width:52.4%"></i><span>2,2</span></div>
<div class="barra"><span>Transporte</span><i style="width:50%"></i><span>2,1</span></div>
<div class="barra"><span>Alimentos y bebidas</span><i style="width:47.6%"></i><span>2,0</span></div>
<div class="barra"><span>Comunicación</span><i style="width:47.6%"></i><span>2,0</span></div>
<div class="barra"><span>Salud</span><i style="width:40.5%"></i><span>1,7</span></div>
<div class="barra"><span>Restaurantes y hoteles</span><i style="width:35.7%"></i><span>1,5</span></div>
<div class="barra"><span>Equipamiento del hogar</span><i style="width:33.3%"></i><span>1,4</span></div>
<div class="barra"><span>Educación</span><i style="width:31%"></i><span>1,3</span></div>
<div class="barra"><span>Bebidas alcohólicas y tabaco</span><i style="width:19%"></i><span>0,8</span></div>
</div></figure>
<p class="iar-hoja-pie">Fuente: INDEC, Índice de precios al consumidor, base diciembre 2016 = 100. Catálogo API-INDEC, servicio «ipc_nacional».</p>
</article>

<div class="iar-escena-accion">
<div class="para-compu">
<div class="iar-acciones"><a class="iar-boton" href="__ENLACE__" target="_blank" rel="noopener">Agregalo a Claude</a></div>
<p class="iar-boton-nota">Sin cuenta ni clave.</p>
</div>
<div class="para-movil">
<p class="cuerpo">Se agrega una sola vez desde la computadora. Después lo usás también desde la app del teléfono.</p>
<div class="iar-acciones"><a class="iar-boton" id="mandar" href="__CORREO__">Mandarme el link</a><button class="iar-boton iar-boton--secundario" type="button" data-copia="__URL_PAGINA__">Copiar el link</button></div>
<p class="iar-boton-nota">Sin cuenta ni clave.</p>
</div>
</div>
</div>
</section>

<section class="iar-seccion" aria-labelledby="para-quien">
<div class="iar-seccion-cabeza">
<h2 class="titulo-m" id="para-quien">Para quién</h2>
<div class="iar-acciones iar-flechas"><button class="iar-boton iar-boton--secundario iar-boton--flecha" type="button" data-mover="-1" aria-label="Anterior">←</button><button class="iar-boton iar-boton--secundario iar-boton--flecha" type="button" data-mover="1" aria-label="Siguiente">→</button></div>
</div>
<ul class="iar-ejemplos" id="carrusel" tabindex="0" aria-label="Para quién es, con un ejemplo de pedido y resultado para cada uno">

<li class="iar-ejemplo">
<div class="iar-rol"><h3 class="titulo-s"><svg class="iar-rol-ico" viewBox="0 0 24 24" aria-hidden="true"><path d="M4 20V11M10 20V6M16 20v-7M2 20h20"/></svg>Economistas</h3><p>La serie oficial, lista para graficar.</p></div>
<blockquote class="iar-pedido"><p>Generá una serie de la inflación mensual de los últimos doce meses.</p><button class="iar-icono iar-icono--esquina" type="button" data-copia="Generá una serie de la inflación mensual de los últimos doce meses." aria-label="Copiar el pedido" title="Copiar el pedido"><svg class="i-copiar" viewBox="0 0 24 24" aria-hidden="true"><rect x="8" y="8" width="13" height="13" rx="2.5"/><path d="M16 8V5.5A2.5 2.5 0 0 0 13.5 3h-8A2.5 2.5 0 0 0 3 5.5v8A2.5 2.5 0 0 0 5.5 16H8"/></svg><svg class="i-listo" viewBox="0 0 24 24" aria-hidden="true"><path d="M20 6 9 17l-5-5"/></svg></button></blockquote>
<div class="iar-hoja">
<p class="ej-titulo">La inflación mensual llegó a 3,4% en marzo y en octubre fue de 2,2%</p>
<p class="ej-sub">IPC nivel general, total del país, variación mensual en %. Noviembre de 2025 a octubre de 2026.</p>
<figure>
<div class="columnas" role="img" aria-label="Columnas de la inflación mensual: 2,5 en noviembre de 2025, 2,8 en diciembre, 2,9 en enero y en febrero, 3,4 en marzo, 2,6 en abril, 2,1 en mayo, 1,9 en junio, 2,1 en julio, 1,7 en agosto, 1,9 en septiembre y 2,2 en octubre de 2026.">
<div class="columna"><b>2,5</b><i style="height:73.5%"></i></div>
<div class="columna"><b>2,8</b><i style="height:82.4%"></i></div>
<div class="columna"><b>2,9</b><i style="height:85.3%"></i></div>
<div class="columna"><b>2,9</b><i style="height:85.3%"></i></div>
<div class="columna columna--principal"><b>3,4</b><i style="height:100%"></i></div>
<div class="columna"><b>2,6</b><i style="height:76.5%"></i></div>
<div class="columna"><b>2,1</b><i style="height:61.8%"></i></div>
<div class="columna"><b>1,9</b><i style="height:55.9%"></i></div>
<div class="columna"><b>2,1</b><i style="height:61.8%"></i></div>
<div class="columna"><b>1,7</b><i style="height:50%"></i></div>
<div class="columna"><b>1,9</b><i style="height:55.9%"></i></div>
<div class="columna columna--principal"><b>2,2</b><i style="height:64.7%"></i></div>
</div>
<div class="columnas-eje" aria-hidden="true"><span>N</span><span>D</span><span>E</span><span>F</span><span>M</span><span>A</span><span>M</span><span>J</span><span>J</span><span>A</span><span>S</span><span>O</span></div>
<div class="columnas-anio" aria-hidden="true"><span>2025</span><span>2026</span></div>
</figure>
<p class="iar-hoja-pie">Fuente: INDEC, IPC. Catálogo API-INDEC, servicio «ipc_nacional».</p>
</div>
</li>


<li class="iar-ejemplo">
<div class="iar-rol"><h3 class="titulo-s"><svg class="iar-rol-ico" viewBox="0 0 24 24" aria-hidden="true"><path d="M2 17l6-6 4 4 8-9M15 6h5v5"/></svg>Analistas</h3><p>El tipo de cambio y las tasas del Banco Central, sin bajar planillas.</p></div>
<blockquote class="iar-pedido"><p>Graficá el dólar mayorista de este año, con el promedio de cada mes.</p><button class="iar-icono iar-icono--esquina" type="button" data-copia="Graficá el dólar mayorista de este año, con el promedio de cada mes." aria-label="Copiar el pedido" title="Copiar el pedido"><svg class="i-copiar" viewBox="0 0 24 24" aria-hidden="true"><rect x="8" y="8" width="13" height="13" rx="2.5"/><path d="M16 8V5.5A2.5 2.5 0 0 0 13.5 3h-8A2.5 2.5 0 0 0 3 5.5v8A2.5 2.5 0 0 0 5.5 16H8"/></svg><svg class="i-listo" viewBox="0 0 24 24" aria-hidden="true"><path d="M20 6 9 17l-5-5"/></svg></button></blockquote>
<div class="iar-hoja">
<p class="ej-titulo">En promedio mensual, el dólar mayorista tocó su piso en abril y subió 13% hasta noviembre</p>
<p class="ej-sub">Tipo de cambio mayorista de referencia (Comunicación A 3500), promedio mensual, pesos por dólar. Enero a noviembre de 2026.</p>
<figure role="img" aria-label="Línea del promedio mensual: 1.449 pesos en enero, piso de 1.381 en abril y 1.567 en noviembre.">
<svg class="iar-linea" viewBox="0 0 360 172" aria-hidden="true"><line class="grilla" x1="0" x2="360" y1="116.0" y2="116.0"/><text class="eje" x="360" y="112.0" text-anchor="end">1.400</text><line class="grilla" x1="0" x2="360" y1="68.0" y2="68.0"/><text class="eje" x="360" y="64.0" text-anchor="end">1.500</text><line class="grilla" x1="0" x2="360" y1="20.0" y2="20.0"/><text class="eje" x="360" y="16.0" text-anchor="end">1.600</text><polyline class="trazo" points="14.0,92.3 43.0,111.4 72.0,117.8 101.0,124.9 130.0,117.3 159.0,91.9 188.0,74.2 217.0,68.0 246.0,61.3 275.0,56.0 304.0,35.9"/><circle class="punto" cx="14.0" cy="92.3" r="3.5"/><text class="valor" x="14.0" y="82.3" text-anchor="start">1.449</text><circle class="punto" cx="101.0" cy="124.9" r="3.5"/><text class="valor" x="101.0" y="142.9" text-anchor="middle">1.381</text><circle class="punto" cx="304.0" cy="35.9" r="3.5"/><text class="valor" x="304.0" y="25.9" text-anchor="end">1.567</text><text class="eje" x="14.0" y="168" text-anchor="middle">E</text><text class="eje" x="43.0" y="168" text-anchor="middle">F</text><text class="eje" x="72.0" y="168" text-anchor="middle">M</text><text class="eje" x="101.0" y="168" text-anchor="middle">A</text><text class="eje" x="130.0" y="168" text-anchor="middle">M</text><text class="eje" x="159.0" y="168" text-anchor="middle">J</text><text class="eje" x="188.0" y="168" text-anchor="middle">J</text><text class="eje" x="217.0" y="168" text-anchor="middle">A</text><text class="eje" x="246.0" y="168" text-anchor="middle">S</text><text class="eje" x="275.0" y="168" text-anchor="middle">O</text><text class="eje" x="304.0" y="168" text-anchor="middle">N</text></svg>
</figure>
<p class="iar-hoja-pie">Fuente: BCRA, API de Estadísticas Monetarias, variable 5.</p>
</div>
</li>

<li class="iar-ejemplo">
<div class="iar-rol"><h3 class="titulo-s"><svg class="iar-rol-ico" viewBox="0 0 24 24" aria-hidden="true"><circle cx="10.5" cy="10.5" r="6.5"/><path d="M15.5 15.5 21 21"/></svg>Investigadores</h3><p>Series largas, con sus advertencias y su fuente.</p></div>
<blockquote class="iar-pedido"><p>Mostrame cómo evolucionó la pobreza desde 2016.</p><button class="iar-icono iar-icono--esquina" type="button" data-copia="Mostrame cómo evolucionó la pobreza desde 2016." aria-label="Copiar el pedido" title="Copiar el pedido"><svg class="i-copiar" viewBox="0 0 24 24" aria-hidden="true"><rect x="8" y="8" width="13" height="13" rx="2.5"/><path d="M16 8V5.5A2.5 2.5 0 0 0 13.5 3h-8A2.5 2.5 0 0 0 3 5.5v8A2.5 2.5 0 0 0 5.5 16H8"/></svg><svg class="i-listo" viewBox="0 0 24 24" aria-hidden="true"><path d="M20 6 9 17l-5-5"/></svg></button></blockquote>
<div class="iar-hoja">
<p class="ej-titulo">La pobreza subió 4,1 puntos en el primer semestre de 2026 y llegó a 32,3%, dato provisorio</p>
<p class="ej-sub">Personas bajo la línea de pobreza, 31 aglomerados urbanos, % por semestre. Segundo semestre de 2016 al primero de 2026.</p>
<figure role="img" aria-label="Línea semestral de la pobreza en personas: 30,3% en el segundo semestre de 2016, pico de 52,9% en el primer semestre de 2024, 28,2% en el segundo semestre de 2025 y 32,3% en el primer semestre de 2026, dato provisorio.">
<svg class="iar-linea" viewBox="0 0 360 172" aria-hidden="true"><line class="grilla" x1="0" x2="360" y1="100.0" y2="100.0"/><text class="eje" x="0" y="96.0">20%</text><line class="grilla" x1="0" x2="360" y1="60.0" y2="60.0"/><text class="eje" x="0" y="56.0">40%</text><line class="grilla" x1="0" x2="360" y1="20.0" y2="20.0"/><text class="eje" x="0" y="16.0">60%</text><line class="base" x1="0" x2="360" y1="140" y2="140"/><polyline class="trazo" points="40.0,79.4 54.6,82.8 69.3,88.6 83.9,85.4 98.5,76.0 113.2,69.2 127.8,69.0 142.4,58.2 157.1,56.0 171.7,58.8 186.3,65.4 200.9,67.0 215.6,61.6 230.2,59.8 244.8,56.6 259.5,34.2 274.1,63.8 288.7,76.8 303.4,83.6"/><line class="trazo trazo--provisorio" x1="303.4" y1="83.6" x2="318.0" y2="75.4"/><circle class="punto" cx="40.0" cy="79.4" r="3.5"/><text class="valor" x="40.0" y="69.4" text-anchor="middle">30,3</text><circle class="punto" cx="259.5" cy="34.2" r="3.5"/><text class="valor" x="259.5" y="24.2" text-anchor="middle">52,9</text><circle class="punto" cx="318.0" cy="75.4" r="3.5"/><text class="valor" x="326.0" y="79.4" text-anchor="start">32,3*</text><text class="eje" x="54.6" y="160" text-anchor="middle">2017</text><text class="eje" x="142.4" y="160" text-anchor="middle">2020</text><text class="eje" x="230.2" y="160" text-anchor="middle">2023</text><text class="eje" x="318.0" y="160" text-anchor="middle">2026</text></svg>
</figure>
<p class="iar-hoja-pie">* Dato provisorio. Los segundos semestres de 2019 y 2020 no incluyen un aglomerado cada uno. Fuente: INDEC, Encuesta Permanente de Hogares. Catálogo API-INDEC, servicio «pobreza_eph».</p>
</div>
</li>
<li class="iar-ejemplo">
<div class="iar-rol"><h3 class="titulo-s"><svg class="iar-rol-ico" viewBox="0 0 24 24" aria-hidden="true"><path d="M3 10l1.5-6h15L21 10M3 10h18M4 10v10h16V10M9 20v-5h6v5"/></svg>Gestión</h3><p>Precios por región para decidir con el dato oficial.</p></div>
<blockquote class="iar-pedido"><p>Tenemos sucursales en varias regiones. ¿Cuánto subieron los precios en cada una en octubre?</p><button class="iar-icono iar-icono--esquina" type="button" data-copia="Tenemos sucursales en varias regiones. ¿Cuánto subieron los precios en cada una en octubre?" aria-label="Copiar el pedido" title="Copiar el pedido"><svg class="i-copiar" viewBox="0 0 24 24" aria-hidden="true"><rect x="8" y="8" width="13" height="13" rx="2.5"/><path d="M16 8V5.5A2.5 2.5 0 0 0 13.5 3h-8A2.5 2.5 0 0 0 3 5.5v8A2.5 2.5 0 0 0 5.5 16H8"/></svg><svg class="i-listo" viewBox="0 0 24 24" aria-hidden="true"><path d="M20 6 9 17l-5-5"/></svg></button></blockquote>
<div class="iar-hoja">
<p class="ej-titulo">En octubre, los precios subieron 2,6% en la región Pampeana y 1,5% en el Noreste</p>
<p class="ej-sub">IPC nivel general por región, variación mensual en %. Octubre de 2026.</p>
<figure>
<div class="barras" role="img" aria-label="Pampeana 2,6; Patagonia 2,5; Cuyo 2,3; total del país 2,2; GBA 2,0; Noroeste 1,7; Noreste 1,5.">
<div class="barra barra--principal"><span>Pampeana</span><i style="width:100%"></i><span>2,6</span></div>
<div class="barra"><span>Patagonia</span><i style="width:96.2%"></i><span>2,5</span></div>
<div class="barra"><span>Cuyo</span><i style="width:88.5%"></i><span>2,3</span></div>
<div class="barra barra--comparacion"><span>Total del país</span><i style="width:84.6%"></i><span>2,2</span></div>
<div class="barra"><span>GBA</span><i style="width:76.9%"></i><span>2,0</span></div>
<div class="barra"><span>Noroeste</span><i style="width:65.4%"></i><span>1,7</span></div>
<div class="barra barra--principal"><span>Noreste</span><i style="width:57.7%"></i><span>1,5</span></div>
</div>
</figure>
<p class="iar-hoja-pie">Fuente: INDEC, IPC. Catálogo API-INDEC, servicio «ipc_nacional».</p>
</div>
</li>
</ul>
</section>

<section class="iar-seccion" aria-labelledby="conectar">
<div class="iar-seccion-cabeza"><h2 class="titulo-m" id="conectar">Conectalo a tu IA</h2></div>
<div class="iar-conectar">
<div><h3 class="titulo-s">Agregar conector/plugin</h3>
<dl class="iar-campos">
<div class="iar-campo"><dt>Nombre</dt><dd>__NOMBRE__</dd><dd><button class="iar-icono" type="button" data-copia="__NOMBRE__" aria-label="Copiar" title="Copiar"><svg class="i-copiar" viewBox="0 0 24 24" aria-hidden="true"><rect x="8" y="8" width="13" height="13" rx="2.5"/><path d="M16 8V5.5A2.5 2.5 0 0 0 13.5 3h-8A2.5 2.5 0 0 0 3 5.5v8A2.5 2.5 0 0 0 5.5 16H8"/></svg><svg class="i-listo" viewBox="0 0 24 24" aria-hidden="true"><path d="M20 6 9 17l-5-5"/></svg></button></dd></div>
<div class="iar-campo"><dt>Dirección</dt><dd><code>__URL_MCP__</code></dd><dd><button class="iar-icono" type="button" data-copia="__URL_MCP__" aria-label="Copiar" title="Copiar"><svg class="i-copiar" viewBox="0 0 24 24" aria-hidden="true"><rect x="8" y="8" width="13" height="13" rx="2.5"/><path d="M16 8V5.5A2.5 2.5 0 0 0 13.5 3h-8A2.5 2.5 0 0 0 3 5.5v8A2.5 2.5 0 0 0 5.5 16H8"/></svg><svg class="i-listo" viewBox="0 0 24 24" aria-hidden="true"><path d="M20 6 9 17l-5-5"/></svg></button></dd></div>
<div class="iar-campo"><dt>Inicio de sesión</dt><dd>Ninguno</dd><dd></dd></div>
</dl></div>
<div><h3 class="titulo-s">En la terminal</h3>
<dl class="iar-campos">
<div class="iar-campo"><dt>Claude Code</dt><dd><code>__CLAUDE_CODE__</code></dd><dd><button class="iar-icono" type="button" data-copia="__CLAUDE_CODE__" aria-label="Copiar" title="Copiar"><svg class="i-copiar" viewBox="0 0 24 24" aria-hidden="true"><rect x="8" y="8" width="13" height="13" rx="2.5"/><path d="M16 8V5.5A2.5 2.5 0 0 0 13.5 3h-8A2.5 2.5 0 0 0 3 5.5v8A2.5 2.5 0 0 0 5.5 16H8"/></svg><svg class="i-listo" viewBox="0 0 24 24" aria-hidden="true"><path d="M20 6 9 17l-5-5"/></svg></button></dd></div>
<div class="iar-campo"><dt>Codex</dt><dd><code>__CODEX__</code></dd><dd><button class="iar-icono" type="button" data-copia="__CODEX__" aria-label="Copiar" title="Copiar"><svg class="i-copiar" viewBox="0 0 24 24" aria-hidden="true"><rect x="8" y="8" width="13" height="13" rx="2.5"/><path d="M16 8V5.5A2.5 2.5 0 0 0 13.5 3h-8A2.5 2.5 0 0 0 3 5.5v8A2.5 2.5 0 0 0 5.5 16H8"/></svg><svg class="i-listo" viewBox="0 0 24 24" aria-hidden="true"><path d="M20 6 9 17l-5-5"/></svg></button></dd></div>
<div class="iar-campo"><dt>OpenCode</dt><dd><code>__OPENCODE__</code></dd><dd><button class="iar-icono" type="button" data-copia="__OPENCODE__" aria-label="Copiar" title="Copiar"><svg class="i-copiar" viewBox="0 0 24 24" aria-hidden="true"><rect x="8" y="8" width="13" height="13" rx="2.5"/><path d="M16 8V5.5A2.5 2.5 0 0 0 13.5 3h-8A2.5 2.5 0 0 0 3 5.5v8A2.5 2.5 0 0 0 5.5 16H8"/></svg><svg class="i-listo" viewBox="0 0 24 24" aria-hidden="true"><path d="M20 6 9 17l-5-5"/></svg></button></dd></div>
</dl></div>
</div>
</section>

<section class="iar-seccion" aria-labelledby="preguntas">
<div class="iar-seccion-cabeza"><h2 class="titulo-m" id="preguntas">Preguntas frecuentes</h2></div>
<div class="iar-preguntas">
<details><summary>¿Cómo lo uso una vez agregado?</summary><p>En el chat donde lo quieras usar, prendelo desde el menú <b>+</b>. Después preguntá como le preguntarías a alguien. La respuesta llega con el período, la unidad y la fuente.</p></details>
<details><summary>¿Tiene costo? ¿Hace falta una cuenta?</summary><p>No tiene costo y no pide cuenta ni clave: lo usás con tu cuenta de Claude. El plan gratuito de Claude permite un solo conector personalizado.</p></details>
<details><summary>¿De dónde salen los datos?</summary><p>Del Catálogo API-INDEC, que está en fase beta, y de la API de Estadísticas Monetarias del Banco Central. El conector solo lee esos datos y cita la fuente en cada respuesta.</p></details>
<details><summary>¿Puede armar informes y gráficos?</summary><p>Sí. Si le pedís un informe, un gráfico o una presentación con el estilo de Índices AR, Claude sigue una guía de colores, tipografía y redacción. Los ejemplos de esta página siguen esa guía. El sistema de diseño completo está en <a href="__SISTEMA__">este link</a>.</p></details>
<details><summary>¿Por qué a veces responde con noticias?</summary><p>Si la búsqueda web está activa, para datos de noticia como la inflación del mes Claude a veces responde con la prensa. Para el dato oficial, pedile que use Índices AR.</p></details>
<details><summary>¿Guarda mis preguntas?</summary><p>No. El servidor no recibe tu conversación con Claude: recibe el pedido de datos que Claude arma. De cada pedido queda anotado qué herramienta se usó, qué serie o tabla, las fechas pedidas, el tamaño de la respuesta y cuánto tardó. No queda anotado quién lo hizo, ni las palabras que se buscaron, ni la dirección IP. Los registros se borran a los 90 días.</p></details>
<details><summary>¿Tiene límite de uso?</summary><p>Es un servicio compartido con límite de uso. Cuando se pasa, avisa y vuelve a responder al minuto. Un dato recién publicado puede tardar hasta una hora en aparecer.</p></details>
<details><summary>¿Funciona en el teléfono?</summary><p>Sí. Se agrega una sola vez desde la computadora, porque el link de Claude abre la web y no la app. Después queda en tu cuenta y lo usás también desde la app del teléfono.</p></details>
<details><summary>¿Es oficial?</summary><p>No. Índices AR no es un producto oficial del INDEC ni del Banco Central. Es código abierto con licencia MIT y puede dejar de estar disponible sin aviso. Para uso intensivo, instalalo con tu propio token del INDEC: las instrucciones están en <a href="__REPOSITORIO__">el repositorio</a>.</p></details>
</div>
</section>

<section class="iar-seccion" aria-labelledby="novedades">
<div class="iar-seccion-cabeza"><h2 class="titulo-m" id="novedades">Novedades</h2></div>
<p class="iar-contacto-texto">Si querés, dejá tu mail y te avisamos cuando sumemos datos o cambie algo del conector. Para usarlo no hace falta.</p>
<form class="iar-nov" id="iar-nov" method="post" action="/novedades">
<label for="iar-mail">Tu mail</label>
<div class="iar-nov-fila"><input type="email" id="iar-mail" name="mail" required maxlength="254" autocomplete="email" aria-describedby="iar-nov-estado iar-nov-nota"><button class="iar-boton" type="submit">Avisame</button></div>
<div class="iar-nov-trampa" aria-hidden="true"><label>Sitio <input type="text" name="sitio" tabindex="-1" autocomplete="off"></label></div>
<p class="iar-nov-estado" id="iar-nov-estado" role="status"></p>
<p class="iar-nov-nota" id="iar-nov-nota">Guardamos tu mail y la fecha, sólo para esto. No lo compartimos ni lo relacionamos con las consultas. Para salir de la lista, escribí a <a href="mailto:__CONTACTO__">__CONTACTO__</a> y lo borramos.</p>
</form>
</section>
<section class="iar-seccion" aria-labelledby="contacto">
<div class="iar-seccion-cabeza"><h2 class="titulo-m" id="contacto">Contacto</h2></div>
<p class="iar-contacto-texto">Para consultas, un dato que no coincide o una idea para el conector, escribinos.</p>
<p class="iar-contacto"><a href="mailto:__CONTACTO__">__CONTACTO__</a><button class="iar-icono" type="button" data-copia="__CONTACTO__" aria-label="Copiar" title="Copiar"><svg class="i-copiar" viewBox="0 0 24 24" aria-hidden="true"><rect x="8" y="8" width="13" height="13" rx="2.5"/><path d="M16 8V5.5A2.5 2.5 0 0 0 13.5 3h-8A2.5 2.5 0 0 0 3 5.5v8A2.5 2.5 0 0 0 5.5 16H8"/></svg><svg class="i-listo" viewBox="0 0 24 24" aria-hidden="true"><path d="M20 6 9 17l-5-5"/></svg></button></p>
</section>
</main>

<footer class="iar-pie">
<div class="iar-pie-texto">
<p>Fuente de los datos: INDEC, Catálogo API-INDEC (en fase beta), y BCRA, API de Estadísticas Monetarias.</p>
<p>Índices AR no es un producto oficial del INDEC ni del BCRA. Es código abierto con licencia MIT: <a href="__REPOSITORIO__">github.com/tacitolabs/indices-ar</a>.</p>
</div>
<p class="iar-tacito">Un producto de <svg viewBox="28 28 369.15 68.96" role="img" aria-labelledby="firma-titulo" xmlns="http://www.w3.org/2000/svg"><title id="firma-titulo">Tácito</title><g transform="translate(28.00 96.00)"><g transform="translate(-2.00 0.00)"><path fill="var(--ink)" d="M16.86 0.08Q16.78 -0.72 16.86 -1.52Q19.73 -1.76 20.97 -2Q22.21 -2.24 22.49 -3.16Q22.77 -4.07 22.77 -6.15V-53.52H12.62Q9.43 -53.52 7.83 -52.8Q6.23 -52.09 5.35 -50.29Q4.47 -48.49 3.51 -45.06Q2.8 -44.98 2 -45.06Q2.4 -47.85 2.72 -50.77Q3.04 -53.68 3.28 -56.08Q7.03 -55.92 12.3 -55.88Q17.57 -55.84 26.04 -55.84Q34.67 -55.84 39.86 -55.88Q45.06 -55.92 48.81 -56.08Q48.97 -53.76 49.29 -50.81Q49.61 -47.85 49.93 -45.06Q49.05 -44.98 48.33 -45.06Q47.29 -48.49 46.41 -50.33Q45.53 -52.17 43.98 -52.84Q42.42 -53.52 39.22 -53.52H29.16V-6.87Q29.16 -4.47 29.44 -3.4Q29.72 -2.32 30.96 -2.04Q32.19 -1.76 35.07 -1.52Q35.15 -0.72 35.07 0.08Q33.87 0.08 32.15 0.04Q30.44 0 28.76 -0.04Q27.08 -0.08 25.96 -0.08Q24.29 -0.08 21.49 0Q18.69 0.08 16.86 0.08Z M57.44 0.08Q57.36 -0.72 57.44 -1.52Q60.07 -1.76 61.39 -2.12Q62.71 -2.48 63.51 -3.79Q64.31 -5.11 65.35 -8.07L83.08 -55.84Q83.72 -56.08 84.64 -56.2Q85.56 -56.32 86.12 -56.32L104.01 -7.59Q105.05 -4.79 105.73 -3.59Q106.41 -2.4 107.69 -2.08Q108.96 -1.76 111.68 -1.52Q111.76 -0.72 111.68 0.08Q109.6 0.08 107.01 0Q104.41 -0.08 102.25 -0.08Q100.02 -0.08 98.06 0Q96.1 0.08 93.87 0.08Q93.79 -0.72 93.87 -1.52Q96.66 -1.76 97.58 -2.04Q98.5 -2.32 98.5 -3.44Q98.5 -3.83 98.34 -4.43Q98.18 -5.03 97.86 -5.91L92.35 -21.33H73.34L68.14 -6.79Q67.34 -4.63 67.34 -3.67Q67.34 -2.4 68.54 -2.08Q69.74 -1.76 72.46 -1.52Q72.54 -0.72 72.46 0.08Q70.46 0.08 68.58 0Q66.7 -0.08 64.71 -0.08Q63.11 -0.08 61.15 0Q59.2 0.08 57.44 0.08ZM74.21 -23.81H91.39L82.76 -47.85Z M178.39 -13.58Q178.07 -11.02 177.71 -7.63Q177.35 -4.23 177.19 -1.52Q173.59 -0.8 168.84 0.08Q164.09 0.96 158.89 0.96Q149.39 0.96 142.56 -2.6Q135.73 -6.15 132.09 -12.54Q128.46 -18.93 128.46 -27.48Q128.46 -36.11 132.13 -42.7Q135.81 -49.29 142.64 -53.04Q149.47 -56.8 159.05 -56.8Q161.61 -56.8 164.41 -56.52Q167.2 -56.24 170.72 -55.6Q172.07 -55.36 173.35 -55.12Q174.63 -54.88 176.07 -54.88Q176.31 -54.88 176.59 -54.88Q176.87 -54.88 177.35 -54.96Q177.43 -52.41 177.63 -48.73Q177.83 -45.06 177.99 -42.1Q177.51 -42.02 177.19 -41.98Q176.87 -41.94 176.47 -41.94Q175.59 -48.09 171.12 -51.29Q166.64 -54.48 158.81 -54.48Q152.1 -54.48 147.63 -52.29Q143.16 -50.09 140.52 -46.37Q137.88 -42.66 136.76 -37.91Q135.65 -33.15 135.65 -28.12Q135.65 -22.69 136.88 -17.85Q138.12 -13.02 141 -9.35Q143.87 -5.67 148.59 -3.55Q153.3 -1.44 160.25 -1.44Q168.16 -1.44 171.83 -4.47Q175.51 -7.51 176.71 -13.58Q176.87 -13.58 177.07 -13.62Q177.27 -13.66 177.51 -13.66Q177.67 -13.66 177.91 -13.62Q178.15 -13.58 178.39 -13.58Z M219.13 -49.77V-6.87Q219.13 -4.47 219.37 -3.4Q219.61 -2.32 220.8 -2.04Q222 -1.76 224.88 -1.52Q224.96 -0.72 224.88 0.08Q223.12 0.08 220.33 0Q217.53 -0.08 215.93 -0.08Q214.17 -0.08 211.46 0Q208.74 0.08 206.9 0.08Q206.82 -0.72 206.9 -1.52Q209.7 -1.76 210.94 -2Q212.18 -2.24 212.46 -3.16Q212.74 -4.07 212.74 -6.15V-49.05Q212.74 -51.45 212.42 -52.49Q212.1 -53.52 210.9 -53.88Q209.7 -54.24 206.9 -54.4Q206.82 -55.2 206.9 -56Q208.1 -56 209.82 -55.96Q211.54 -55.92 213.22 -55.88Q214.89 -55.84 216.01 -55.84Q217.13 -55.84 218.77 -55.88Q220.41 -55.92 222.08 -55.96Q223.76 -56 224.88 -56Q224.96 -55.2 224.88 -54.4Q222.08 -54.16 220.88 -53.92Q219.69 -53.68 219.41 -52.8Q219.13 -51.93 219.13 -49.77Z M262.74 0.08Q262.66 -0.72 262.74 -1.52Q265.62 -1.76 266.86 -2Q268.1 -2.24 268.38 -3.16Q268.66 -4.07 268.66 -6.15V-53.52H258.51Q255.32 -53.52 253.72 -52.8Q252.12 -52.09 251.24 -50.29Q250.36 -48.49 249.4 -45.06Q248.68 -44.98 247.89 -45.06Q248.29 -47.85 248.6 -50.77Q248.92 -53.68 249.16 -56.08Q252.92 -55.92 258.19 -55.88Q263.46 -55.84 271.93 -55.84Q280.56 -55.84 285.75 -55.88Q290.94 -55.92 294.7 -56.08Q294.86 -53.76 295.18 -50.81Q295.5 -47.85 295.82 -45.06Q294.94 -44.98 294.22 -45.06Q293.18 -48.49 292.3 -50.33Q291.42 -52.17 289.87 -52.84Q288.31 -53.52 285.11 -53.52H275.05V-6.87Q275.05 -4.47 275.33 -3.4Q275.61 -2.32 276.84 -2.04Q278.08 -1.76 280.96 -1.52Q281.04 -0.72 280.96 0.08Q279.76 0.08 278.04 0.04Q276.33 0 274.65 -0.04Q272.97 -0.08 271.85 -0.08Q270.17 -0.08 267.38 0Q264.58 0.08 262.74 0.08Z M371.15 -28.36Q371.15 -19.73 367.55 -13.14Q363.96 -6.55 357.41 -2.8Q350.86 0.96 341.91 0.96Q333.04 0.96 326.65 -2.72Q320.26 -6.39 316.83 -12.82Q313.39 -19.25 313.39 -27.48Q313.39 -35.95 316.99 -42.58Q320.58 -49.21 327.17 -53Q333.76 -56.8 342.71 -56.8Q351.5 -56.8 357.85 -53.16Q364.2 -49.53 367.67 -43.1Q371.15 -36.67 371.15 -28.36ZM364.04 -27.56Q364.04 -32.59 362.84 -37.39Q361.64 -42.18 359.09 -46.01Q356.53 -49.85 352.38 -52.13Q348.22 -54.4 342.31 -54.4Q336.4 -54.4 332.25 -52.13Q328.09 -49.85 325.53 -46.01Q322.98 -42.18 321.78 -37.51Q320.58 -32.83 320.58 -28.04Q320.58 -23.25 321.78 -18.53Q322.98 -13.82 325.61 -9.91Q328.25 -5.99 332.49 -3.67Q336.72 -1.36 342.71 -1.36Q348.62 -1.36 352.74 -3.59Q356.85 -5.83 359.33 -9.55Q361.8 -13.26 362.92 -17.97Q364.04 -22.69 364.04 -27.56Z"/><path fill="var(--accent)" d="M86.96 -58.59 L94.27 -65.32 L90.83 -68.00 L86.08 -59.28 Z"/></g></g></svg>
</p>
</footer>
</div>
<script>
(function(){
  var d=document, ua=navigator.userAgent||'';
  var movil=(navigator.userAgentData&&navigator.userAgentData.mobile)||/iPhone|iPod|Android.*Mobile|Windows Phone/i.test(ua);
  d.documentElement.classList.add(movil?'movil':'compu');
  var pagina=d.querySelector('link[rel=canonical]').href;
  var carrusel=d.getElementById('carrusel');
  var enlaces=[].slice.call(d.querySelectorAll('.iar-nav-links a[href^="#"]'));
  var marcas=enlaces.map(function(a){return d.getElementById(a.getAttribute('href').slice(1))});
  var pendiente=false;
  function marcarSeccion(){
    pendiente=false;
    var vigente=-1, alto=d.querySelector('.iar-nav').offsetHeight+120;
    marcas.forEach(function(m,i){if(m&&m.getBoundingClientRect().top<=alto)vigente=i});
    if(window.innerHeight+window.scrollY>=d.documentElement.scrollHeight-2)vigente=marcas.length-1;
    enlaces.forEach(function(a,i){if(i===vigente)a.setAttribute('aria-current','true');else a.removeAttribute('aria-current')});
  }
  window.addEventListener('scroll',function(){if(!pendiente){pendiente=true;requestAnimationFrame(marcarSeccion)}},{passive:true});
  window.addEventListener('resize',marcarSeccion);
  window.addEventListener('load',marcarSeccion);
  marcarSeccion();
  function avisar(b,texto){if(b.classList.contains('iar-icono')){if(texto==='Copiado'){b.classList.add('listo');setTimeout(function(){b.classList.remove('listo')},1600)}return}var antes=b.textContent;b.textContent=texto;setTimeout(function(){b.textContent=antes},1600)}
  function copiar(texto,b){
    function listo(){avisar(b,'Copiado')}
    function aLaVieja(){
      var t=d.createElement('textarea');t.value=texto;t.setAttribute('readonly','');t.style.position='fixed';t.style.opacity='0';
      d.body.appendChild(t);t.select();
      try{d.execCommand('copy');listo()}catch(e){avisar(b,'No se pudo')}
      d.body.removeChild(t);
    }
    if(navigator.clipboard&&navigator.clipboard.writeText){navigator.clipboard.writeText(texto).then(listo,aLaVieja)}else{aLaVieja()}
  }
  d.addEventListener('click',function(e){
    var b=e.target.closest('[data-copia]');
    if(b){copiar(b.getAttribute('data-copia'),b);return}
    var f=e.target.closest('[data-mover]');
    if(f&&carrusel){var tarjeta=carrusel.querySelector('.iar-ejemplo');var paso=tarjeta?tarjeta.getBoundingClientRect().width+24:300;carrusel.scrollBy({left:paso*Number(f.getAttribute('data-mover')),behavior:'smooth'});return}
    var m=e.target.closest('#mandar');
    if(m&&navigator.share){
      e.preventDefault();
      navigator.share({title:'Índices AR',text:'Índices AR: datos del INDEC y del BCRA en Claude. Se agrega desde la computadora.',url:pagina}).catch(function(){});
    }
  });
  var nov=d.getElementById('iar-nov');
  if(nov&&window.fetch){
    nov.addEventListener('submit',function(e){
      e.preventDefault();
      var boton=nov.querySelector('button'),estado=d.getElementById('iar-nov-estado');
      if(boton.disabled)return;
      boton.disabled=true;estado.textContent='Guardando…';
      fetch(nov.action,{method:'POST',headers:{'Accept':'application/json','Content-Type':'application/x-www-form-urlencoded'},body:new URLSearchParams(new FormData(nov)).toString()})
        .then(function(r){return r.json();})
        .then(function(j){estado.textContent=j.mensaje;if(j.ok)nov.reset();})
        .catch(function(){estado.textContent='No pudimos guardar tu mail. Probá de nuevo en un rato.';})
        .then(function(){boton.disabled=false;});
    });
  }
})();
</script>
</body>
</html>
"""
