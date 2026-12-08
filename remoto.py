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
- Registros: una línea JSON por llamada a una herramienta, a stderr. Nunca guarda el texto de
  la consulta, la IP ni el token. La IP sólo vive, resumida con un hash, en la clave del
  contador del minuto.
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
import sys
import time
import urllib.parse
import zlib
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult, TextContent

MENSAJE_LIMITE = "Límite de uso alcanzado; probá de nuevo en un minuto"

# Segundos de vida en la caché, por tipo de pedido.
TTL = {"indec": 3600, "catalogo": 6 * 3600, "bcra": 15 * 60, "bcra_variables": 6 * 3600}
# Tipos de pedido que salen hacia el INDEC (cuentan para su límite por minuto).
HACIA_INDEC = ("indec", "catalogo")
# DynamoDB acepta ítems de hasta 400 KB; lo que no entra comprimido no se guarda.
MAX_BYTES_ITEM = 350_000


class LimiteAlcanzado(ToolError):
    """Error previsto: llega al modelo como resultado con error y el servicio sigue respondiendo."""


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


# --------------------------------------------------------------------------- backends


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

    async def leer(self, clave: str) -> Any:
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


class Dynamo:
    """Caché y contadores en una tabla DynamoDB con clave de partición `pk` (texto) y TTL en `ttl`.

    El TTL nativo de DynamoDB borra con demora (puede tardar días), así que las lecturas
    descartan por su cuenta lo vencido.
    """

    def __init__(self, tabla: str, cliente: Any = None, reloj: Callable[[], float] = time.time) -> None:
        if cliente is None:
            import boto3  # sólo hace falta en este backend

            cliente = boto3.client("dynamodb")
        self.tabla = tabla
        self.cliente = cliente
        self.reloj = reloj

    async def leer(self, clave: str) -> Any:
        r = await asyncio.to_thread(self.cliente.get_item, TableName=self.tabla, Key={"pk": {"S": clave}}, ConsistentRead=False)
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


# --------------------------------------------------------------------------- registro por llamada


@dataclass
class Registro:
    desde_cache: int = 0
    pedidos_afuera: int = 0
    tipos: set[str] = field(default_factory=set)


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
    ) -> None:
        self.backend = backend
        self.limites = limites or Limites()
        self.reloj = reloj
        self.registrar = registrar
        self._cabeceras_vistas: set[tuple[str, ...]] = set()
        # Superado el límite global, este proceso rechaza sin tocar el backend hasta que cambie
        # el minuto (o el día): un aluvión de pedidos no se convierte en un aluvión de escrituras.
        self._bloqueado_hasta = 0.0

    # ------------------------------------------------------------------ caché

    async def traer(self, tipo: str, url: str, buscar: Callable[[], Awaitable[Any]]) -> Any:
        """Devuelve lo que diga la caché para `url`; si no está, llama a `buscar()` y lo guarda.

        `buscar()` tiene que devolver algo serializable a JSON. Los errores no se guardan.
        """
        registro = _registro.get()
        clave = "c#" + hashlib.sha256(url.encode("utf-8")).hexdigest()
        try:
            guardado = await self.backend.leer(clave)
        except Exception as e:  # una caché caída no tumba el servicio
            self._error_backend("leer", e)
            guardado = None
        if guardado is not None:
            if registro:
                registro.desde_cache += 1
                registro.tipos.add(tipo)
            return guardado
        if tipo in HACIA_INDEC:
            minuto = int(self.reloj() // 60)
            if await self._sumar(f"l#indec#{minuto}", 120) > self.limites.indec_por_minuto:
                raise LimiteAlcanzado(MENSAJE_LIMITE)
        valor = await buscar()
        if registro:
            registro.pedidos_afuera += 1
            registro.tipos.add(tipo)
        try:
            await self.backend.guardar(clave, valor, TTL.get(tipo, 900))
        except Exception as e:
            self._error_backend("guardar", e)
        return valor

    # ------------------------------------------------------------------ límites

    async def _sumar(self, clave: str, ttl: int) -> int:
        try:
            return await self.backend.sumar(clave, ttl)
        except Exception as e:  # sin contador, el techo lo pone la concurrencia reservada de la función
            self._error_backend("sumar", e)
            return 0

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

    # ------------------------------------------------------------------ middleware MCP

    async def __call__(self, ctx: Any, call_next: Callable[[Any], Awaitable[Any]]) -> Any:
        """Middleware del SDK: envuelve cada `tools/call` con el límite y el registro."""
        if getattr(ctx, "method", None) != "tools/call":
            return await call_next(ctx)
        params = ctx.params or {}
        argumentos = params.get("arguments") or {}
        linea: dict[str, Any] = {"evento": "llamada", "herramienta": str(params.get("name", ""))[:60]}
        if isinstance(argumentos.get("servicio"), str):
            linea["servicio"] = argumentos["servicio"][:80]
        if isinstance(argumentos.get("variable"), int):
            linea["variable"] = argumentos["variable"]
        cabeceras = getattr(getattr(ctx, "request", None), "headers", None)
        self._anotar_cabeceras(cabeceras)

        registro = Registro()
        token = _registro.set(registro)
        inicio = time.perf_counter()
        try:
            try:
                await self.chequear_llamada(ip_del_cliente(ctx))
            except LimiteAlcanzado as e:
                linea["estado"] = "limite"
                return CallToolResult(content=[TextContent(type="text", text=str(e))], is_error=True)
            resultado = await call_next(ctx)
            es_error = bool(getattr(resultado, "is_error", False) or (isinstance(resultado, dict) and resultado.get("isError")))
            linea["estado"] = "error" if es_error else "ok"
            if es_error and _es_limite(resultado):
                linea["estado"] = "limite_indec"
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
    elif backend_nombre == "memoria":
        backend = Memoria()
    else:
        raise SystemExit(f"INDICES_AR_CACHE no reconocido: {backend_nombre}. Opciones: memoria, dynamodb.")
    return Capa(backend, Limites.desde_entorno())


# --------------------------------------------------------------------------- página de instalación

# Dirección pública del servicio. Detrás de CloudFront el Host que llega es el de la Function URL,
# así que no se deduce del pedido: se configura con INDICES_AR_URL_PUBLICA.
URL_PUBLICA_POR_DEFECTO = "https://indices.tacitolabs.com"
NOMBRE_CONECTOR = "Indices AR"
REPOSITORIO = "https://github.com/tacitolabs/indices-ar"

CABECERAS_PAGINA = {
    "Cache-Control": "public, max-age=300",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "Content-Security-Policy": (
        "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src data:; "
        "base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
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
        "__URL_MCP__": url_mcp,
        "__ENLACE__": enlace_de_instalacion(url_mcp),
        "__CORREO__": correo,
        "__NOMBRE__": NOMBRE_CONECTOR,
        "__REPOSITORIO__": REPOSITORIO,
        "__CLAUDE_CODE__": f"claude mcp add --transport http indices-ar {url_mcp}",
    }
    salida = PAGINA
    for marca, valor in valores.items():
        salida = salida.replace(marca, html.escape(valor, quote=True))
    return salida


def registrar_pagina(servidor: Any) -> None:
    """Cuelga la página de instalación en la raíz del servidor HTTP. No pasa por la capa: no consume el límite."""
    from starlette.requests import Request
    from starlette.responses import HTMLResponse

    @servidor.custom_route("/", methods=["GET"], include_in_schema=False)
    async def _pagina(pedido: Request) -> HTMLResponse:
        return HTMLResponse(pagina_instalar(), headers=CABECERAS_PAGINA)


PAGINA = r"""<!doctype html>
<html lang="es-AR">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light dark">
<title>Índices AR: datos del INDEC y del BCRA en Claude</title>
<meta name="description" content="Conector para consultar desde Claude los datos oficiales del INDEC y del Banco Central, con período, unidad y fuente. Se agrega con un clic, sin cuenta ni clave.">
<link rel="canonical" href="__URL_PAGINA__">
<meta property="og:type" content="website">
<meta property="og:url" content="__URL_PAGINA__">
<meta property="og:title" content="Índices AR">
<meta property="og:description" content="Los datos oficiales del INDEC y del Banco Central, para consultarlos desde Claude.">
<link rel="icon" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 16 16'%3E%3Crect width='16' height='16' rx='2' fill='%23c93a17'/%3E%3Crect x='6.5' y='6.5' width='3' height='7' fill='%23f7f7f7'/%3E%3Cpath d='M6.6 5.1 10.4 2.3' stroke='%23f7f7f7' stroke-width='1.9'/%3E%3C/svg%3E">
<style>
/* Sistema de diseño de Índices AR: tokens y componentes de la página de instalación.
   Fuentes del sistema: la página no pide nada a otros servidores. */
:root{--fondo:#f7f7f7;--superficie:#ececec;--tinta:#121212;--tinta-2:#3d3d3d;--tinta-3:#666666;--filete:#d2d2d2;--sobre-tinta:#f7f7f7;--serie-principal:#c93a17;
--font-sans:system-ui,-apple-system,"Segoe UI",Roboto,"Helvetica Neue",Arial,sans-serif;
--font-mono:ui-monospace,SFMono-Regular,Menlo,Consolas,"Liberation Mono",monospace;
--esp-1:4px;--esp-2:8px;--esp-3:12px;--esp-4:16px;--esp-6:24px;--esp-8:32px;--esp-12:48px;--esp-16:64px;
--radio-pildora:999px;--filete-fino:1px;--filete-fuerte:1.5px;--barra-titulo:8px}
@media (prefers-color-scheme:dark){:root{--fondo:#121212;--superficie:#1e1e1e;--tinta:#ededed;--tinta-2:#c4c4c4;--tinta-3:#9a9a9a;--filete:#363636;--sobre-tinta:#121212;--serie-principal:#ff7a52}}
html{-webkit-text-size-adjust:100%}
body{margin:0}
.iar{background:var(--fondo);color:var(--tinta);font-family:var(--font-sans);font-size:16px;line-height:1.5;-webkit-font-smoothing:antialiased;text-rendering:optimizeLegibility}
.iar,.iar *{box-sizing:border-box}
.iar :where(h1,h2,h3,p,dl,dd,dt,figure,ol,ul,table,pre){margin:0;padding:0}
.iar :where(ol,ul){list-style:none}
.iar :where(a){color:inherit;text-decoration:underline;text-decoration-thickness:1px;text-underline-offset:3px}
.iar :focus-visible{outline:2px solid var(--tinta);outline-offset:2px}

.titulo-xl{font-size:100px;line-height:.92;font-weight:800;letter-spacing:-.045em}
.titulo-s{font-size:20px;line-height:1.2;font-weight:700;letter-spacing:-.015em}
.bajada{font-size:23px;line-height:1.35;font-weight:500}
.cuerpo{font-size:16px;line-height:1.5;font-weight:400}

.iar-logo{display:inline-flex;align-items:center;gap:.5em;font-weight:800;font-size:19px;letter-spacing:-.03em;line-height:1;color:var(--tinta);text-decoration:none}
.iar-ico{width:1.25em;height:1.25em;flex:none}
.iar-ico .f{fill:var(--serie-principal)}.iar-ico .g{fill:var(--sobre-tinta)}.iar-ico .a{stroke:var(--sobre-tinta)}
.iar-barra::before{content:"";display:block;width:64px;height:var(--barra-titulo);background:var(--serie-principal);margin-bottom:var(--esp-6)}

.iar-boton{display:inline-flex;align-items:center;justify-content:center;gap:var(--esp-2);font:inherit;font-weight:600;font-size:16px;line-height:1;color:var(--sobre-tinta);background:var(--tinta);border:var(--filete-fuerte) solid var(--tinta);border-radius:var(--radio-pildora);padding:14px 26px;cursor:pointer;text-decoration:none}
.iar-boton:hover{background:var(--tinta-2);border-color:var(--tinta-2)}
.iar-boton--secundario{background:transparent;color:var(--tinta)}
.iar-boton--secundario:hover{background:var(--superficie);border-color:var(--tinta)}
.iar-boton--chico{font-size:13px;padding:6px 12px;border-width:1px}
.iar-boton-nota{font-size:13px;line-height:1.4;color:var(--tinta-3);margin-top:var(--esp-3);max-width:36em}

.iar-pasos{counter-reset:paso;border-top:var(--filete-fuerte) solid var(--tinta)}
.iar-pasos li{counter-increment:paso;position:relative;padding:var(--esp-3) 0 var(--esp-3) 2.2em;border-bottom:var(--filete-fino) solid var(--filete)}
.iar-pasos li::before{content:counter(paso);position:absolute;left:0;font-weight:800;font-variant-numeric:tabular-nums}

.iar-filas{border-top:var(--filete-fuerte) solid var(--tinta)}
.iar-filas > *{padding:var(--esp-3) 0;border-bottom:var(--filete-fino) solid var(--filete)}
.iar-filas--prompts > *{font-family:var(--font-mono);font-size:13.5px;line-height:1.55}
.iar-campos{border-top:var(--filete-fuerte) solid var(--tinta)}
.iar-campo{display:grid;grid-template-columns:9em minmax(0,1fr) auto;gap:var(--esp-4);align-items:baseline;padding:var(--esp-3) 0;border-bottom:var(--filete-fino) solid var(--filete)}
.iar-campo dt{font-size:14px;color:var(--tinta-3)}
.iar-campo code{font-family:var(--font-mono);font-size:13px;line-height:1.5;overflow-wrap:anywhere}

.iar-pie{border-top:var(--filete-fuerte) solid var(--tinta);padding-top:var(--esp-4);display:flex;flex-direction:column;gap:var(--esp-2);font-size:12.5px;line-height:1.45;color:var(--tinta-3)}
.iar-firma{color:var(--tinta-2)}

.iar-pagina{max-width:1080px;margin:0 auto;padding:var(--esp-12) var(--esp-16) var(--esp-16)}
.iar-portada{padding:var(--esp-16) 0 var(--esp-8)}
.iar-portada .bajada{margin-top:var(--esp-6);max-width:27em}
.iar-portada-accion{margin-top:var(--esp-8);display:flex;flex-wrap:wrap;gap:var(--esp-3)}
.iar-portada-telefono{margin-top:var(--esp-8)}
.iar-portada-telefono .cuerpo{margin-top:var(--esp-2);color:var(--tinta-2);max-width:32em}
.iar-portada-telefono .iar-portada-accion{margin-top:var(--esp-6)}
.iar-seccion{display:grid;grid-template-columns:220px minmax(0,1fr);gap:var(--esp-8);margin-top:var(--esp-12)}
.iar-seccion > :first-child{padding-top:var(--esp-3);border-top:var(--filete-fuerte) solid var(--tinta)}
.iar-seccion-intro{font-size:14px;color:var(--tinta-2);margin-top:var(--esp-2);line-height:1.45}
.iar-pagina .iar-pie{margin-top:var(--esp-16)}
.compu .para-movil,.movil .para-compu{display:none}
@media (max-width:640px){
 .iar-pagina{padding:var(--esp-6) var(--esp-6) var(--esp-12)}
 .iar-portada{padding:var(--esp-12) 0 var(--esp-4)}
 .iar-portada .titulo-xl{font-size:56px;line-height:1;letter-spacing:-.035em}
 .iar-portada .bajada{font-size:19px}
 .iar-seccion{grid-template-columns:minmax(0,1fr);gap:var(--esp-3);margin-top:var(--esp-12)}
 .iar-seccion > :first-child{border-top:0;padding-top:0}
 .iar-campo{grid-template-columns:minmax(0,1fr) auto;gap:2px var(--esp-4)}
 .iar-campo dt{grid-column:1 / -1}
}
</style>
</head>
<body class="iar">
<div class="iar-pagina">
<header><span class="iar-logo"><svg class="iar-ico" viewBox="0 0 24 24" aria-hidden="true"><rect class="f" width="24" height="24" rx="3"/><rect class="g" x="10" y="9.5" width="4" height="10.5"/><path class="a" d="M10.4 7.3 15.6 3.6" stroke-width="2.7"/></svg>Índices AR</span></header>
<main>
<section class="iar-portada">
<h1 class="titulo-xl iar-barra">Índices AR</h1>
<p class="bajada">Los datos oficiales del INDEC y del Banco Central, para consultarlos desde Claude con período, unidad y fuente.</p>
<div class="para-compu">
<div class="iar-portada-accion"><a class="iar-boton" href="__ENLACE__">Agregar a Claude</a></div>
<p class="iar-boton-nota">Se abre Claude con el nombre y la dirección ya cargados. Confirmás y queda agregado. No pide cuenta ni clave.</p>
</div>
<div class="iar-portada-telefono para-movil">
<h2 class="titulo-s">En el teléfono se agrega desde la computadora</h2>
<p class="cuerpo">Es una sola vez. Después queda en tu cuenta de Claude y lo usás también desde la app del teléfono.</p>
<div class="iar-portada-accion"><a class="iar-boton" id="mandar" href="__CORREO__">Mandarme el link</a><button class="iar-boton iar-boton--secundario" type="button" data-copia="__URL_PAGINA__">Copiar el link</button></div>
</div>
</section>

<section class="iar-seccion">
<h2 class="titulo-s">Cómo sigue</h2>
<ol class="iar-pasos">
<li>En la computadora, hacé clic en «Agregar a Claude» y confirmá en la ventana que se abre.</li>
<li>En el chat donde lo quieras usar, prendelo desde el menú <b>+</b>.</li>
<li>Preguntá como le preguntarías a alguien. La respuesta llega con el período, la unidad y la fuente.</li>
</ol>
</section>

<section class="iar-seccion">
<h2 class="titulo-s">Para probarlo</h2>
<ul class="iar-filas iar-filas--prompts">
<li>«¿Cuánto fue la inflación del último mes y cuánto acumula en el año?»</li>
<li>«Actualizá por IPC un alquiler de $&nbsp;850.000 que arrancó en marzo.»</li>
<li>«¿Cómo viene el índice de salarios frente a la inflación en los últimos doce meses?»</li>
<li>«¿Cuánto varió el CER en los últimos treinta días?»</li>
<li>«¿Cuál fue el tipo de cambio mayorista promedio de cada mes de este año?»</li>
</ul>
</section>

<section class="iar-seccion">
<h2 class="titulo-s">Qué conviene saber</h2>
<ul class="iar-filas">
<li>Es de solo lectura: consulta el Catálogo API-INDEC y la API de Estadísticas Monetarias del BCRA.</li>
<li>Si la búsqueda web está activa, para datos de noticia como la inflación del mes Claude a veces responde con la prensa. Para el dato oficial, pedile que use Índices AR.</li>
<li>Es un servicio compartido con límite de uso. Cuando se pasa, avisa y vuelve a responder al minuto. Un dato recién publicado puede tardar hasta una hora en aparecer.</li>
<li>El servidor no guarda tus preguntas.</li>
<li>El plan gratuito de Claude permite un solo conector personalizado.</li>
<li>Puede dejar de estar disponible sin aviso. Para uso intensivo, instalalo con tu propio token del INDEC: las instrucciones están en <a href="__REPOSITORIO__">el repositorio</a>.</li>
</ul>
</section>

<section class="iar-seccion">
<div>
<h2 class="titulo-s">Agregarlo a mano</h2>
<p class="iar-seccion-intro">Si el botón no abre la ventana, en Claude elegí agregar un conector personalizado y cargá estos datos.</p>
</div>
<dl class="iar-campos">
<div class="iar-campo"><dt>Nombre</dt><dd>__NOMBRE__</dd><dd><button class="iar-boton iar-boton--secundario iar-boton--chico" type="button" data-copia="__NOMBRE__">Copiar</button></dd></div>
<div class="iar-campo"><dt>Dirección</dt><dd><code>__URL_MCP__</code></dd><dd><button class="iar-boton iar-boton--secundario iar-boton--chico" type="button" data-copia="__URL_MCP__">Copiar</button></dd></div>
<div class="iar-campo"><dt>Inicio de sesión</dt><dd>Ninguno</dd><dd></dd></div>
<div class="iar-campo"><dt>En Claude Code</dt><dd><code>__CLAUDE_CODE__</code></dd><dd><button class="iar-boton iar-boton--secundario iar-boton--chico" type="button" data-copia="__CLAUDE_CODE__">Copiar</button></dd></div>
</dl>
</section>
</main>

<footer class="iar-pie">
<p>Fuente de los datos: INDEC, Catálogo API-INDEC (en fase beta), y BCRA, API de Estadísticas Monetarias.</p>
<p>Índices AR no es un producto oficial del INDEC ni del BCRA. Es código abierto con licencia MIT: <a href="__REPOSITORIO__">github.com/tacitolabs/indices-ar</a>.</p>
<p class="iar-firma">Lo hizo y lo mantiene <a href="https://mauriciogiliberto.com">Mauricio Giliberto</a>.</p>
</footer>
</div>
<script>
(function(){
  var d=document, ua=navigator.userAgent||'';
  var movil=(navigator.userAgentData&&navigator.userAgentData.mobile)||/iPhone|iPod|Android.*Mobile|Windows Phone/i.test(ua);
  d.documentElement.classList.add(movil?'movil':'compu');
  var pagina=d.querySelector('link[rel=canonical]').href;
  function avisar(b,texto){var antes=b.textContent;b.textContent=texto;setTimeout(function(){b.textContent=antes},1600)}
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
    var m=e.target.closest('#mandar');
    if(m&&navigator.share){
      e.preventDefault();
      navigator.share({title:'Índices AR',text:'Índices AR: datos del INDEC y del BCRA en Claude. Se agrega desde la computadora.',url:pagina}).catch(function(){});
    }
  });
})();
</script>
</body>
</html>
"""
