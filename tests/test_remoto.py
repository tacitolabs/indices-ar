"""Pruebas sin red del modo remoto: caché, límite de uso y registros (remoto.py)."""
import asyncio
import json
import sys
import zlib
from pathlib import Path

import pytest
from mcp import Client

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import remoto  # noqa: E402
import server  # noqa: E402


class Reloj:
    def __init__(self) -> None:
        self.t = 1_800_000_000.0

    def __call__(self) -> float:
        return self.t


@pytest.fixture
def capa(monkeypatch):
    """Activa la capa en memoria con un reloj controlable y deja el servidor como estaba al terminar."""
    reloj = Reloj()
    lineas: list[dict] = []
    c = remoto.Capa(
        remoto.Memoria(reloj), remoto.Limites(), reloj=reloj, registrar=lineas.append, novedades=remoto.NovedadesMemoria()
    )
    c.lineas = lineas
    c.reloj_fake = reloj
    c.herramientas = frozenset(t.name for t in asyncio.run(server.servidor.list_tools()))  # como en servir_http
    monkeypatch.setattr(server, "_capa", c)
    monkeypatch.setattr(server, "_bcra", None)  # memo propio del proceso (anterior a la capa)
    server.servidor.middleware.append(c)
    yield c
    server.servidor.middleware.remove(c)


def contar_llamadas(monkeypatch, nombre, respuesta):
    llamadas = []

    async def falso(*args):
        llamadas.append(args)
        return respuesta

    monkeypatch.setattr(server, nombre, falso)
    return llamadas


# --------------------------------------------------------------------------- caché


def test_diez_pedidos_iguales_un_solo_pedido_al_indec(capa, monkeypatch):
    llamadas = contar_llamadas(monkeypatch, "pedir_al_indec", [[{"periodo": "202610", "valor": 2.3}], 1])

    async def correr():
        return [await server.pedir("ipc_nacional", [("region", "eq.Nacional")]) for _ in range(10)]

    resultados = asyncio.run(correr())
    assert len(llamadas) == 1
    assert all(r == resultados[0] for r in resultados)
    assert resultados[0][2].startswith("https://api.indec.gob.ar/v1/ipc_nacional")


def test_la_cache_del_indec_vence_a_la_hora_y_la_del_bcra_a_los_15_minutos(capa, monkeypatch):
    indec = contar_llamadas(monkeypatch, "pedir_al_indec", [[], 0])
    bcra = contar_llamadas(monkeypatch, "pedir_al_bcra", {"results": []})

    async def una_vuelta():
        await server.pedir("ipc_nacional", [])
        await server.bcra_pedir("/5", [("desde", "2026-09-01")])

    asyncio.run(una_vuelta())
    capa.reloj_fake.t += 15 * 60 + 1
    asyncio.run(una_vuelta())
    assert (len(indec), len(bcra)) == (1, 2)
    capa.reloj_fake.t += 3600
    asyncio.run(una_vuelta())
    assert (len(indec), len(bcra)) == (2, 3)


def test_sin_capa_no_hay_cache(monkeypatch):
    monkeypatch.setattr(server, "_capa", None)
    llamadas = contar_llamadas(monkeypatch, "pedir_al_indec", [[], 0])

    async def correr():
        for _ in range(3):
            await server.pedir("ipc_nacional", [])

    asyncio.run(correr())
    assert len(llamadas) == 3


def test_los_errores_no_se_guardan(capa, monkeypatch):
    intentos = []

    async def falla(*args):
        intentos.append(args)
        raise server.ErrorConsulta("El INDEC respondió con error 500")

    monkeypatch.setattr(server, "pedir_al_indec", falla)

    async def correr():
        for _ in range(2):
            with pytest.raises(server.ErrorConsulta):
                await server.pedir("ipc_nacional", [])

    asyncio.run(correr())
    assert len(intentos) == 2


def test_cache_caida_no_tumba_el_servicio(monkeypatch):
    class Roto:
        async def leer(self, clave):
            raise RuntimeError("sin red")

        async def guardar(self, clave, valor, ttl):
            raise RuntimeError("sin red")

        async def sumar(self, clave, ttl):
            raise RuntimeError("sin red")

    lineas = []
    monkeypatch.setattr(server, "_capa", remoto.Capa(Roto(), registrar=lineas.append))
    contar_llamadas(monkeypatch, "pedir_al_indec", [[{"valor": 1}], 1])
    filas, total, _ = asyncio.run(server.pedir("ipc_nacional", []))
    assert filas == [{"valor": 1}] and total == 1
    assert {l["operacion"] for l in lineas if l["evento"] == "error_cache"} == {"leer", "sumar", "guardar"}


# --------------------------------------------------------------------------- límites


def test_limite_global_error_legible_y_el_servicio_sigue(capa, monkeypatch):
    capa.limites = remoto.Limites(global_por_minuto=3)
    contar_llamadas(monkeypatch, "pedir_al_bcra", {"results": [], "metadata": {"resultset": {"count": 0}}})

    async def correr():
        async with Client(server.servidor) as c:
            resultados = [await c.call_tool("bcra_variables", {}) for _ in range(4)]
            herramientas = await c.list_tools()  # el servidor sigue respondiendo
            capa.reloj_fake.t += 61
            despues = await c.call_tool("bcra_variables", {})
            return resultados, herramientas, despues

    resultados, herramientas, despues = asyncio.run(correr())
    assert [r.is_error for r in resultados] == [False, False, False, True]
    assert resultados[3].content[0].text == "Límite de uso alcanzado; probá de nuevo en un minuto"
    assert len(herramientas.tools) == 7
    assert not despues.is_error
    assert [l["estado"] for l in capa.lineas if l["evento"] == "llamada"] == ["ok", "ok", "ok", "limite", "ok"]


def test_superado_el_limite_no_escribe_mas_en_el_backend(capa):
    capa.limites = remoto.Limites(global_por_minuto=2)
    sumas = []
    original = capa.backend.sumar

    async def contar(clave, ttl):
        sumas.append(clave)
        return await original(clave, ttl)

    capa.backend.sumar = contar

    async def correr():
        for _ in range(2):
            await capa.chequear_llamada(None)
        for _ in range(20):
            with pytest.raises(remoto.LimiteAlcanzado):
                await capa.chequear_llamada(None)

    capa.reloj_fake.t = 60 * 30_000_000  # principio de un minuto
    asyncio.run(correr())
    assert len(sumas) == 6  # 2 llamadas buenas + la que supera, dos contadores cada una
    capa.reloj_fake.t += 60
    asyncio.run(capa.chequear_llamada(None))  # minuto nuevo: vuelve a atender


def test_limite_diario(capa):
    capa.limites = remoto.Limites(global_por_minuto=1000, global_por_dia=5)

    async def correr():
        errores = 0
        for i in range(8):
            capa.reloj_fake.t += 61  # cada llamada en un minuto distinto
            try:
                await capa.chequear_llamada(None)
            except remoto.LimiteAlcanzado:
                errores += 1
        return errores

    assert asyncio.run(correr()) == 3


def test_limite_por_ip_separa_direcciones(capa):
    capa.limites = remoto.Limites(ip_por_minuto=2)

    async def correr():
        for _ in range(2):
            await capa.chequear_llamada("203.0.113.1")
        with pytest.raises(remoto.LimiteAlcanzado):
            await capa.chequear_llamada("203.0.113.1")
        await capa.chequear_llamada("203.0.113.2")

    asyncio.run(correr())
    claves = [k for k in capa.backend._datos if k.startswith("l#ip#")]
    assert claves and not any("203.0.113" in k for k in claves)  # la IP no queda en la clave


def test_limite_al_indec_cuenta_despues_de_la_cache(capa, monkeypatch):
    capa.limites = remoto.Limites(indec_por_minuto=2)
    llamadas = contar_llamadas(monkeypatch, "pedir_al_indec", [[], 0])

    async def correr():
        await server.pedir("ipc_nacional", [("periodo", "eq.1")])
        await server.pedir("ipc_nacional", [("periodo", "eq.2")])
        for _ in range(5):  # desde la caché: no cuentan
            await server.pedir("ipc_nacional", [("periodo", "eq.1")])
        with pytest.raises(server.ToolError) as e:
            await server.pedir("ipc_nacional", [("periodo", "eq.3")])
        return str(e.value)

    assert asyncio.run(correr()) == remoto.MENSAJE_LIMITE
    assert len(llamadas) == 2


# --------------------------------------------------------------------------- registros


def test_registro_sin_texto_de_consulta(capa, monkeypatch):
    contar_llamadas(monkeypatch, "pedir_al_bcra", {"results": [], "metadata": {"resultset": {"count": 0}}})

    async def correr():
        async with Client(server.servidor) as c:
            await c.call_tool("bcra_variables", {"buscar": "consulta-privada-xyz"})
            server._bcra = None  # como un contenedor nuevo: sólo queda la caché compartida
            await c.call_tool("bcra_variables", {"buscar": "consulta-privada-xyz"})

    asyncio.run(correr())
    llamadas = [l for l in capa.lineas if l["evento"] == "llamada"]
    assert "consulta-privada-xyz" not in json.dumps(capa.lineas)
    assert llamadas[0]["herramienta"] == "bcra_variables" and llamadas[0]["cache"] == "miss"
    assert llamadas[1]["cache"] == "hit"
    assert set(llamadas[0]) == {"evento", "herramienta", "estado", "cache", "desde_cache", "pedidos_afuera", "ms", "caracteres"}
    assert llamadas[0]["caracteres"] > 0


# --------------------------------------------------------------------------- DynamoDB


class DynamoFalso:
    def __init__(self):
        self.items = {}

    def get_item(self, TableName, Key, ConsistentRead):
        item = self.items.get(Key["pk"]["S"])
        return {"Item": item} if item else {}

    def put_item(self, TableName, Item):
        self.items[Item["pk"]["S"]] = Item

    def update_item(self, TableName, Key, ExpressionAttributeValues, ReturnValues, **_):
        item = self.items.setdefault(Key["pk"]["S"], {"pk": Key["pk"], "n": {"N": "0"}, "ttl": ExpressionAttributeValues[":vence"]})
        item["n"] = {"N": str(int(item["n"]["N"]) + 1)}
        return {"Attributes": {"n": item["n"], "ttl": item["ttl"]}}


def test_backend_dynamodb_ida_y_vuelta():
    reloj = Reloj()
    cliente = DynamoFalso()
    d = remoto.Dynamo("tabla", cliente=cliente, reloj=reloj)

    async def correr():
        await d.guardar("c#x", [[{"región": "Nacional", "valor": 1.5}], 10], 60)
        leido = await d.leer("c#x")
        cuentas = [await d.sumar("l#a", 120) for _ in range(3)]
        reloj.t += 61
        vencido = await d.leer("c#x")
        return leido, cuentas, vencido

    leido, cuentas, vencido = asyncio.run(correr())
    assert leido == [[{"región": "Nacional", "valor": 1.5}], 10]
    assert cuentas == [1, 2, 3]
    assert vencido is None  # el TTL de DynamoDB borra tarde: la lectura descarta lo vencido
    assert isinstance(cliente.items["c#x"]["v"]["B"], bytes)
    assert json.loads(zlib.decompress(cliente.items["c#x"]["v"]["B"]))[1] == 10


def test_backend_dynamodb_no_guarda_lo_que_no_entra():
    cliente = DynamoFalso()
    d = remoto.Dynamo("tabla", cliente=cliente)
    import os

    enorme = [os.urandom(200).hex() for _ in range(3000)]  # ~1,2 MB, no comprime
    asyncio.run(d.guardar("c#grande", enorme, 60))
    assert "c#grande" not in cliente.items


# --------------------------------------------------------------------------- página de instalación


def test_pagina_de_instalacion_sin_marcas_y_con_el_enlace_de_claude(monkeypatch):
    monkeypatch.delenv("INDICES_AR_URL_PUBLICA", raising=False)
    pagina = remoto.pagina_instalar()
    assert "__" not in pagina
    enlace = (
        "https://claude.ai/customize/connectors?modal=add-custom-connector"
        "&amp;connectorName=Indices%20AR&amp;connectorUrl=https%3A%2F%2Findices.tacitolabs.com%2Fmcp"
    )
    assert pagina.count(f'href="{enlace}" target="_blank" rel="noopener"') == 2  # Claude se abre en otra pestaña
    assert "claude mcp add --transport http indices-ar https://indices.tacitolabs.com/mcp" in pagina
    assert "codex mcp add indices-ar --url https://indices.tacitolabs.com/mcp" in pagina
    assert "opencode mcp add indices-ar --url https://indices.tacitolabs.com/mcp" in pagina
    assert "Si el botón no abre la ventana" not in pagina


def test_pagina_de_instalacion_toma_la_direccion_publica_del_entorno(monkeypatch):
    monkeypatch.setenv("INDICES_AR_URL_PUBLICA", "https://datos.ejemplo.ar/")
    pagina = remoto.pagina_instalar()
    assert "connectorUrl=https%3A%2F%2Fdatos.ejemplo.ar%2Fmcp" in pagina
    assert '<link rel="canonical" href="https://datos.ejemplo.ar/">' in pagina
    assert "tacitolabs.com/mcp" not in pagina


def test_la_direccion_publica_se_escapa(monkeypatch):
    monkeypatch.setenv("INDICES_AR_URL_PUBLICA", 'https://x.ar/"><script>alert(1)</script>')
    assert "<script>alert(1)" not in remoto.pagina_instalar()


def test_la_raiz_sirve_la_pagina_y_no_pasa_por_la_capa(monkeypatch):
    from mcp.server.mcpserver import MCPServer

    monkeypatch.delenv("INDICES_AR_URL_PUBLICA", raising=False)
    nuevo = MCPServer("prueba")
    remoto.registrar_pagina(nuevo)
    (ruta,) = [r for r in nuevo._custom_starlette_routes if r.path == "/"]
    assert "GET" in ruta.methods and "POST" not in ruta.methods
    respuesta = asyncio.run(ruta.endpoint(None))
    assert respuesta.status_code == 200
    assert respuesta.headers["content-type"].startswith("text/html")
    assert "frame-ancestors 'none'" in respuesta.headers["content-security-policy"]
    assert "Agregalo a Claude" in respuesta.body.decode("utf-8")


def test_pagina_de_instalacion_lleva_el_sistema_de_diseno_y_la_firma_de_tacito(monkeypatch):
    monkeypatch.delenv("INDICES_AR_URL_PUBLICA", raising=False)
    pagina = remoto.pagina_instalar()
    assert remoto.LINK_SISTEMA_DE_DISENO == server.LINK_SISTEMA_DE_DISENO
    assert f'href="{server.LINK_SISTEMA_DE_DISENO}"' in pagina
    assert "Un producto de" in pagina and "<title id=\"firma-titulo\">Tácito</title>" in pagina
    assert "Giliberto" not in pagina
    assert "\u2014" not in pagina  # sin raya larga
    assert '<h1 class="titulo-xl iar-barra">Índices AR</h1>' in pagina
    assert "Consultá los datos del INDEC y del BCRA desde Claude." in pagina
    assert "Para quién" in pagina and 'href="#para-quien"' in pagina and 'id="para-quien"' in pagina
    assert "Cada pedido, al lado de lo que devuelve" not in pagina
    assert "Sin cuenta ni clave." in pagina
    assert pagina.count('class="iar-ejemplo"') == 4
    assert pagina.count("<details>") == 9
    assert pagina.count('aria-label="Copiar el pedido"') == 5
    assert 'href="mailto:indices@tacitolabs.com"' in pagina
    assert f'href="{remoto.RUTA_INFORME_PDF.lstrip("/")}" download' in pagina


def test_el_informe_de_ejemplo_se_descarga_en_pdf():
    from mcp.server.mcpserver import MCPServer

    nuevo = MCPServer("prueba")
    remoto.registrar_pagina(nuevo)
    (ruta,) = [r for r in nuevo._custom_starlette_routes if r.path == remoto.RUTA_INFORME_PDF]
    assert "GET" in ruta.methods and "POST" not in ruta.methods
    respuesta = asyncio.run(ruta.endpoint(None))
    assert respuesta.status_code == 200
    assert respuesta.headers["content-type"] == "application/pdf"
    assert "attachment" in respuesta.headers["content-disposition"]
    assert respuesta.body.startswith(b"%PDF-")


def test_la_vista_previa_del_link_apunta_a_una_imagen_que_se_sirve(monkeypatch):
    from mcp.server.mcpserver import MCPServer

    monkeypatch.setenv("INDICES_AR_URL_PUBLICA", "https://datos.ejemplo.ar")
    pagina = remoto.pagina_instalar()
    assert '<meta property="og:image" content="https://datos.ejemplo.ar/vista-previa.png">' in pagina
    assert "__URL_VISTA_PREVIA__" not in pagina

    nuevo = MCPServer("prueba")
    remoto.registrar_pagina(nuevo)
    (ruta,) = [r for r in nuevo._custom_starlette_routes if r.path == remoto.RUTA_VISTA_PREVIA]
    assert "GET" in ruta.methods and "POST" not in ruta.methods
    respuesta = asyncio.run(ruta.endpoint(None))
    assert respuesta.status_code == 200
    assert respuesta.headers["content-type"] == "image/png"
    assert respuesta.body.startswith(b"\x89PNG")
    # Ancho y alto del encabezado del PNG: los mismos que declara la página.
    ancho, alto = (int.from_bytes(respuesta.body[i : i + 4], "big") for i in (16, 20))
    assert f'<meta property="og:image:width" content="{ancho}">' in pagina
    assert f'<meta property="og:image:height" content="{alto}">' in pagina


# --------------------------------------------------------------------------- transporte


def test_get_del_stream_sse_contesta_405_y_lo_demas_pasa():
    """Sin estado no hay stream del servidor: el GET no puede quedar abierto reteniendo una ejecución."""
    llegaron = []

    async def app(scope, receive, send):
        llegaron.append((scope["method"], scope["path"]))

    envuelta = server.sin_stream_get(app, "/mcp")

    async def pedir(metodo, ruta):
        enviados = []

        async def send(mensaje):
            enviados.append(mensaje)

        await envuelta({"type": "http", "method": metodo, "path": ruta}, None, send)
        return enviados

    for ruta in ("/mcp", "/mcp/"):
        enviados = asyncio.run(pedir("GET", ruta))
        assert enviados[0]["status"] == 405
        assert (b"allow", b"POST") in enviados[0]["headers"]
        assert json.loads(enviados[1]["body"])["error"]["code"] == -32000

    asyncio.run(pedir("POST", "/mcp"))
    asyncio.run(pedir("GET", "/otra"))
    assert llegaron == [("POST", "/mcp"), ("GET", "/otra")]


# --------------------------------------------------------------------------- pedidos HTTP: tope y registro


def _pedir(app, *, tope=0.1, cuerpo=b"", partes=None, metodo="POST", ruta="/mcp", agente=b"Claude-User/1.0"):
    """Un pedido a `acotar_pedidos(app)`. Devuelve (mensajes enviados, líneas registradas)."""
    enviados, lineas = [], []
    cola = list(partes if partes is not None else [{"type": "http.request", "body": cuerpo, "more_body": False}])

    async def receive():
        if cola:
            return cola.pop(0)
        await asyncio.sleep(3600)

    async def send(mensaje):
        enviados.append(mensaje)

    cabeceras = [(b"user-agent", agente)] if agente else []
    scope = {"type": "http", "method": metodo, "path": ruta, "headers": cabeceras}

    async def correr():
        await asyncio.wait_for(remoto.acotar_pedidos(app, tope, lineas.append)(scope, receive, send), 5)

    asyncio.run(correr())
    return enviados, lineas


async def _responde_ok(scope, receive, send):
    while (await receive()).get("more_body"):
        pass
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": b"{}"})


def test_el_servidor_no_ofrece_suscripciones_y_contesta_enseguida():
    """Sin `subscriptions=False` este pedido no termina nunca: es el que agotaba las ejecuciones de la función."""
    import httpx2

    version = "2026-07-28"

    def pedido(metodo, **extra):
        meta = {
            "io.modelcontextprotocol/protocolVersion": version,
            "io.modelcontextprotocol/clientCapabilities": {},
        }
        return {
            "headers": {
                "Accept": "application/json, text/event-stream",
                "MCP-Protocol-Version": version,
                "Mcp-Method": metodo,
            },
            "json": {"jsonrpc": "2.0", "id": 1, "method": metodo, "params": {"_meta": meta, **extra}},
        }

    async def correr():
        app = server.servidor.streamable_http_app(streamable_http_path="/mcp", stateless_http=True, json_response=True)
        async with app.router.lifespan_context(app):
            transporte = httpx2.ASGITransport(app=app)
            async with httpx2.AsyncClient(transport=transporte, base_url="http://127.0.0.1:8000") as c:
                escucha = await asyncio.wait_for(
                    c.post("/mcp", **pedido("subscriptions/listen", notifications={"toolsListChanged": True})), 5
                )
                return escucha, await c.post("/mcp", **pedido("server/discover"))

    escucha, descubre = asyncio.run(correr())
    assert escucha.json()["error"]["code"] == -32601
    assert descubre.status_code == 200
    capacidades = descubre.json()["result"]["capabilities"]
    assert "tools" in capacidades
    assert '"listChanged":true' not in json.dumps(capacidades, separators=(",", ":"))
    assert '"subscribe":true' not in json.dumps(capacidades, separators=(",", ":"))


def test_servir_http_pone_el_tope_a_la_app(monkeypatch):
    import uvicorn

    vista = {}
    monkeypatch.setattr(uvicorn, "run", lambda app, **k: vista.update(app=app))
    monkeypatch.setattr(remoto, "acotar_pedidos", lambda app: ("acotada", app))
    monkeypatch.setattr(server.sys, "argv", ["server.py", "--http"])
    middleware = list(server.servidor.middleware)
    rutas = list(server.servidor._custom_starlette_routes)
    capa_previa = server._capa
    try:
        server.servir_http()
    finally:
        server.servidor.middleware[:] = middleware
        server.servidor._custom_starlette_routes[:] = rutas
        server._capa = capa_previa
    assert vista["app"][0] == "acotada"


def test_tope_corta_con_504_lo_que_no_contesta():
    async def cuelga(scope, receive, send):
        await receive()
        await asyncio.sleep(3600)

    cuerpo = json.dumps({"jsonrpc": "2.0", "id": 7, "method": "tools/list"}).encode()
    enviados, lineas = _pedir(cuelga, cuerpo=cuerpo)
    assert enviados[0]["status"] == 504
    assert json.loads(enviados[1]["body"])["id"] == 7
    assert (lineas[0]["resultado"], lineas[0]["estado_http"], lineas[0]["mcp"]) == ("cortado", 504, "tools/list")


def test_tope_cierra_una_respuesta_que_quedo_abierta():
    async def abierta(scope, receive, send):
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b": ping\n\n", "more_body": True})
        await asyncio.sleep(3600)

    enviados, lineas = _pedir(abierta)
    assert [m["type"] for m in enviados].count("http.response.start") == 1
    assert enviados[-1] == {"type": "http.response.body", "body": b"", "more_body": False}
    assert lineas[0]["resultado"] == "cortado"


def test_tope_corta_un_cuerpo_que_no_termina_de_llegar():
    enviados, lineas = _pedir(_responde_ok, partes=[{"type": "http.request", "body": b"{", "more_body": True}])
    assert enviados[0]["status"] == 504
    assert (lineas[0]["mcp"], lineas[0]["resultado"]) == ("incompleto", "cortado")


def test_una_excepcion_se_registra_y_sigue_su_camino():
    async def rota(scope, receive, send):
        raise ValueError("x")

    lineas = []
    app = remoto.acotar_pedidos(rota, 1, lineas.append)
    with pytest.raises(ValueError):
        asyncio.run(app({"type": "http", "method": "GET", "path": "/", "headers": []}, None, None))
    assert lineas[0]["resultado"] == "error"


def test_pedido_http_no_guarda_nada_de_quien_consulta():
    secreto = "dato-privado-de-la-persona"
    cuerpo = json.dumps({"jsonrpc": "2.0", "id": secreto, "method": secreto, "params": {"q": secreto}}).encode()
    enviados, lineas = _pedir(
        _responde_ok, cuerpo=cuerpo, metodo=secreto, ruta=f"/{secreto}", agente=f"Mozilla/5.0 {secreto}".encode()
    )
    assert enviados[0]["status"] == 200
    assert secreto not in json.dumps(lineas)
    linea = lineas[0]
    assert linea.pop("ms") >= 0
    assert linea == {
        "evento": "pedido_http", "metodo": "otro", "ruta": "otra", "mcp": "desconocido",
        "cliente": "navegador", "estado_http": 200, "resultado": "ok",
    }


@pytest.mark.parametrize(
    ("cuerpo", "esperado"),
    [
        (b"", "-"), (b"{roto", "ilegible"), (b"[]", "lote"), (b"3", "ilegible"), (b"[" * 5000, "ilegible"),
        (b'{"id":1,"result":{}}', "respuesta"), (b'{"method":["a"]}', "desconocido"),
        (b'{"method":"tools/call"}', "tools/call"), (b" " * (remoto.CUERPO_MAXIMO_A_LEER + 1), "muy_largo"),
    ],
)
def test_metodo_mcp_registrado(cuerpo, esperado):
    assert _pedir(_responde_ok, cuerpo=cuerpo)[1][0]["mcp"] == esperado


@pytest.mark.parametrize(
    ("agente", "clase"),
    [
        ("", "sin_dato"), ("Claude-User", "claude"), ("claude-code/2.1", "claude"),
        ("Mozilla/5.0 (compatible; ClaudeBot/1.0)", "bot"), ("Mozilla/5.0 (compatible; Googlebot/2.1)", "bot"),
        ("Mozilla/5.0 (Macintosh)", "navegador"), ("python-httpx/0.28", "programa"), ("raro", "otro"),
    ],
)
def test_clase_de_cliente(agente, clase):
    assert remoto.clase_de_cliente(agente) == clase


@pytest.mark.parametrize(("entorno", "esperado"), [(None, 40), ("7", 7), ("120", 50), ("nada", 40), ("-3", 40)])
def test_de_donde_sale_el_tope(monkeypatch, entorno, esperado):
    monkeypatch.delenv("INDICES_AR_TOPE_PEDIDO_S", raising=False)
    if entorno is not None:
        monkeypatch.setenv("INDICES_AR_TOPE_PEDIDO_S", entorno)
    usados = []
    original = remoto.anyio.move_on_after
    monkeypatch.setattr(remoto.anyio, "move_on_after", lambda s: usados.append(s) or original(s))
    _pedir(_responde_ok, tope=None)
    assert usados == [esperado]


def test_el_tope_queda_entre_el_presupuesto_y_el_limite_de_la_funcion():
    assert remoto.PRESUPUESTO_S < remoto.TOPE_PEDIDO_S <= remoto.TOPE_PEDIDO_MAXIMO_S
    assert remoto.TOPE_PEDIDO_MAXIMO_S + remoto.CIERRE_S < 60


def test_cliente_que_no_lee_el_final_se_corta_y_se_registra(monkeypatch):
    """El final se queda esperando al cliente: no cuenta como contestado y el cierre también tiene límite."""
    monkeypatch.setattr(remoto, "CIERRE_S", 0.1)
    lineas = []

    async def send(mensaje):
        if mensaje["type"] == "http.response.body":
            await asyncio.sleep(3600)

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    app = remoto.acotar_pedidos(_responde_ok, 0.1, lineas.append)
    scope = {"type": "http", "method": "POST", "path": "/mcp", "headers": []}
    asyncio.run(asyncio.wait_for(app(scope, receive, send), 5))
    assert [x["resultado"] for x in lineas] == ["cortado"]


def test_una_cancelacion_tragada_no_se_registra_como_ok():
    async def terca(scope, receive, send):
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            pass

    enviados, lineas = _pedir(terca)
    assert enviados[0]["status"] == 504
    assert lineas[0]["resultado"] == "cortado"


def test_un_cierre_que_falla_no_tapa_el_registro():
    lineas = []

    async def cuelga(scope, receive, send):
        await asyncio.sleep(3600)

    async def send(mensaje):
        raise RuntimeError("conexión rota")

    app = remoto.acotar_pedidos(cuelga, 0.1, lineas.append)
    asyncio.run(app({"type": "http", "method": "POST", "path": "/mcp", "headers": []}, None, send))
    assert [x["evento"] for x in lineas] == ["cierre_fallido", "pedido_http"]
    assert lineas[1]["resultado"] == "cortado"


@pytest.mark.parametrize(("ruta", "registrada"), [("/mcp", "/mcp"), ("/mcp/", "/mcp"), ("/", "/"), ("/x", "otra")])
def test_ruta_registrada(ruta, registrada):
    assert _pedir(_responde_ok, ruta=ruta)[1][0]["ruta"] == registrada


def test_la_app_acotada_arranca_y_termina_con_el_servidor():
    """El arranque (lifespan) atraviesa la envoltura; sin él, el servidor MCP no atiende."""
    vistos = []

    async def app(scope, receive, send):
        vistos.append(scope["type"])
        await asyncio.sleep(0.2)  # más que el tope: el arranque no se corta
        vistos.append("fin")

    lineas = []
    asyncio.run(remoto.acotar_pedidos(app, 0.05, lineas.append)({"type": "lifespan"}, None, None))
    assert (vistos, lineas) == (["lifespan", "fin"], [])


# --------------------------------------------------------------------------- fechas pedidas y novedades


@pytest.mark.parametrize("herramienta, argumentos, esperado", [
    ("bcra_serie", {"desde": "2025-01-01", "hasta": "2025-12-31"}, {"desde": "2025-01-01", "hasta": "2025-12-31"}),
    ("bcra_serie", {"desde": "mi secreto", "hasta": "2025-13-01"}, {}),
    ("indec_consultar", {"desde": 500, "filtros": {"periodo": "gte.202601", "region": "GBA"}}, {"periodo": {"periodo": ["gte.202601"]}}),
    ("indec_consultar", {"filtros": {"Anio": [2024, "2025"], "mes": "03"}}, {"periodo": {"anio": ["2024", "2025"], "mes": ["03"]}}),
    ("indec_consultar", {"filtros": {"periodo": "ilike.*Juan*", "fecha": "30123456"}}, {}),
    ("indec_consultar", {"filtros": "texto"}, {}),
    ("bcra_variables", {"buscar": "2025-01-01", "desde": "2025-01-01"}, {}),
])
def test_fechas_pedidas_solo_fechas(herramienta, argumentos, esperado):
    assert remoto.fechas_pedidas(herramienta, argumentos) == esperado


def _novedades(capa, cuerpos, accept="application/json"):
    import httpx2
    from starlette.applications import Starlette
    from starlette.routing import Route

    class Servidor:
        def __init__(self):
            self.rutas = []

        def custom_route(self, ruta, methods, include_in_schema):
            return lambda f: self.rutas.append(Route(ruta, f, methods=methods))

    s = Servidor()
    remoto.registrar_pagina(s, capa)

    async def correr():
        async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=Starlette(routes=s.rutas)), base_url="http://x") as c:
            return [
                await c.post("/novedades", content=q, headers={"accept": accept, "content-type": "application/x-www-form-urlencoded"})
                for q in cuerpos
            ]

    return asyncio.run(correr())


def _guardados(capa):
    return list(capa.novedades.filas)


def test_novedades_guarda_una_vez_y_no_registra_el_mail(capa):
    r = _novedades(capa, ["mail=Ana%40Ejemplo.com", "mail=ana%40ejemplo.com"])
    assert [x.status_code for x in r] == [200, 200] and r[0].json()["ok"] is True
    assert r[0].headers["cache-control"] == "no-store"
    claves = _guardados(capa)
    assert len(claves) == 1 and "ana" not in claves[0]
    assert capa.novedades.filas[claves[0]]["mail"] == "ana@ejemplo.com"
    assert "ana@ejemplo.com" not in repr(capa.backend._datos)  # la caché es descartable
    assert "ejemplo.com" not in json.dumps(capa.lineas).lower()


@pytest.mark.parametrize("cuerpo", ["", "mail=", "mail=ana", "mail=a%40b", "mail=a%40b.com%0Abcc%3Ax%40y.com", "mail=" + "a" * 3000 + "%40b.com"])
def test_novedades_rechaza_lo_que_no_es_un_mail(capa, cuerpo):
    assert _novedades(capa, [cuerpo])[0].status_code == 400
    assert _guardados(capa) == []


def test_novedades_la_trampa_no_guarda(capa):
    assert _novedades(capa, ["mail=a%40b.com&sitio=x"])[0].status_code == 200
    assert _guardados(capa) == []


def test_novedades_tiene_limite_propio(capa):
    r = _novedades(capa, [f"mail=a{i}%40b.com" for i in range(7)])
    assert [x.status_code for x in r] == [200] * 5 + [429] * 2
    assert len(_guardados(capa)) == 5


def test_novedades_no_dice_ok_si_no_guardo(capa, monkeypatch):
    async def falla(*a, **k):
        raise RuntimeError("tabla caída")

    monkeypatch.setattr(capa.novedades, "guardar", falla)
    r = _novedades(capa, ["mail=a%40b.com"], accept="text/html")[0]
    assert r.status_code == 503 and "No pudimos guardar" in r.text
    assert "b.com" not in json.dumps(capa.lineas)


def test_novedades_en_dynamodb_va_a_su_tabla_y_no_vence():
    pedidos = []

    class Cliente:
        def put_item(self, **k):
            pedidos.append(k)

    asyncio.run(remoto.NovedadesDynamo("t-nov", cliente=Cliente()).guardar("abc", "ana@ejemplo.com", "2026-12-22"))
    assert pedidos == [
        {"TableName": "t-nov", "Item": {"pk": {"S": "abc"}, "mail": {"S": "ana@ejemplo.com"}, "fecha": {"S": "2026-12-22"}}}
    ]


def test_crear_capa_no_guarda_mails_en_la_cache(monkeypatch):
    monkeypatch.setattr(remoto, "Dynamo", lambda tabla: ("cache", tabla))
    monkeypatch.setattr(remoto, "NovedadesDynamo", lambda tabla: ("novedades", tabla))
    monkeypatch.setenv("INDICES_AR_CACHE", "dynamodb")
    monkeypatch.setenv("INDICES_AR_TABLA", "t-cache")
    monkeypatch.delenv("INDICES_AR_TABLA_NOVEDADES", raising=False)
    assert remoto.crear_capa().novedades is None
    monkeypatch.setenv("INDICES_AR_TABLA_NOVEDADES", "t-nov")
    c = remoto.crear_capa()
    assert (c.backend, c.novedades) == (("cache", "t-cache"), ("novedades", "t-nov"))


def test_novedades_sin_tabla_da_503_y_lo_registra(capa):
    capa.novedades = None
    assert _novedades(capa, ["mail=a%40b.com"])[0].status_code == 503
    assert any(x.get("evento") == "novedades_sin_tabla" for x in capa.lineas)
    assert "b.com" not in json.dumps(capa.lineas) and "a@b.com" not in repr(capa.backend._datos)
