"""Pruebas sin red externa del presupuesto por llamada, la marca de fuente caída y el registro por pedido.

Las fuentes son un servidor HTTP local (127.0.0.1) que responde o se queda colgado a pedido, así el
cliente HTTP compartido del servidor hace pedidos reales, con sus timeouts y sus cancelaciones.
"""
import asyncio
import json
import sys
import time
from pathlib import Path

import httpx2
import pytest
from mcp import Client

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import remoto  # noqa: E402
import server  # noqa: E402

TOKEN = "token-de-prueba-que-no-se-registra"
PRIVADO = "consulta-privada-xyz"

RESPUESTAS = {
    "indec": [{"periodo": "202610", "region": "Nacional", "valor": 2.3}],
    "bcra": {
        "results": [
            {
                "idVariable": 5, "descripcion": "Tipo de cambio mayorista", "categoria": "Principales Variables",
                "unidadExpresion": "$", "periodicidad": "D", "ultFechaInformada": "2026-12-10", "ultValorInformado": 1.0,
            }
        ],
        "metadata": {"resultset": {"count": 1}},
    },
}


HERRAMIENTAS = frozenset(t.name for t in asyncio.run(server.servidor.list_tools()))


class Reloj:
    def __init__(self) -> None:
        self.t = 1_800_000_000.0

    def __call__(self) -> float:
        return self.t


class FuenteFalsa:
    """INDEC en /indec/... y BCRA en /bcra/...; cada una responde o se cuelga según `modo`."""

    def __init__(self) -> None:
        self.modo = {"indec": "responder", "bcra": "responder"}
        self.pedidos = {"indec": 0, "bcra": 0}
        self._escritores: set[asyncio.StreamWriter] = set()

    async def __aenter__(self) -> "FuenteFalsa":
        self._servidor = await asyncio.start_server(self._atender, "127.0.0.1", 0)
        self.base = "http://127.0.0.1:%d" % self._servidor.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *exc) -> None:
        self._servidor.close()
        for w in list(self._escritores):
            w.close()
        await self._servidor.wait_closed()

    async def _atender(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._escritores.add(writer)
        try:
            while True:  # keep-alive: varios pedidos por conexión
                cabecera = await reader.readuntil(b"\r\n\r\n")
                ruta = cabecera.split(b"\r\n", 1)[0].split(b" ")[1].decode()
                fuente = ruta.split("/")[1]
                self.pedidos[fuente] += 1
                if self.modo[fuente] == "colgar":
                    await reader.read()  # no contesta nunca; vuelve cuando el cliente cierra
                    return
                cuerpo = json.dumps(RESPUESTAS[fuente]).encode()
                extra = b"Content-Range: 0-0/1\r\n" if fuente == "indec" else b""
                writer.write(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n" % len(cuerpo)
                    + extra + b"\r\n" + cuerpo
                )
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            self._escritores.discard(writer)
            writer.close()


@pytest.fixture
def capa(monkeypatch):
    reloj = Reloj()
    lineas: list[dict] = []
    c = remoto.Capa(remoto.Memoria(reloj), remoto.Limites(), reloj=reloj, registrar=lineas.append, presupuesto_s=2)
    c.lineas = lineas
    c.reloj_fake = reloj
    c.herramientas = HERRAMIENTAS
    monkeypatch.setattr(server, "_capa", c)
    monkeypatch.setattr(server, "_bcra", None)
    monkeypatch.setattr(server, "_cliente", None)  # cada prueba con su cliente HTTP, en su propio loop
    monkeypatch.setenv("INDEC_API_TOKEN", TOKEN)
    catalogo = server.Catalogo()  # copia local: las pruebas no piden el catálogo
    catalogo.servicios = {s["slug"]: s for s in json.loads(server.ARCHIVO_CATALOGO.read_text(encoding="utf-8"))["servicios"]}
    catalogo.origen = "copia local"
    monkeypatch.setattr(server, "_catalogo", catalogo)
    server.servidor.middleware.append(c)
    yield c
    server.servidor.middleware.remove(c)


def apuntar_a(monkeypatch, fuente: FuenteFalsa) -> None:
    monkeypatch.setattr(server, "URL_DATOS", fuente.base + "/indec/v1/")
    monkeypatch.setattr(server, "URL_BCRA", fuente.base + "/bcra/monetarias")
    monkeypatch.setattr(server, "URL_CATALOGO", fuente.base + "/indec/api/datasets")


async def cronometrar(c: Client, herramienta: str, argumentos: dict):
    inicio = time.perf_counter()
    r = await c.call_tool(herramienta, argumentos)
    return r, time.perf_counter() - inicio


def llamadas(capa) -> list[dict]:
    return [l for l in capa.lineas if l["evento"] == "llamada"]


def ipc(region: str) -> dict:
    return {"servicio": "ipc_nacional", "filtros": {"region": region}}


# --------------------------------------------------------------------------- presupuesto


def test_fuente_que_nunca_contesta_devuelve_el_aviso_dentro_del_presupuesto(capa, monkeypatch):
    """Con presupuesto de 2 s el aviso tiene que llegar antes de 2 s, medido desde la llamada del cliente.
    El corte interno es a 1,5 s (presupuesto menos el margen de 0,5 s)."""

    async def correr():
        async with FuenteFalsa() as fuente:
            apuntar_a(monkeypatch, fuente)
            fuente.modo["bcra"] = "colgar"
            async with Client(server.servidor) as c:
                colgada, demora = await cronometrar(c, "bcra_variables", {})
                cliente = server._cliente
                # Vuelve la fuente: el cliente HTTP compartido sigue sano después de la cancelación.
                fuente.modo["bcra"] = "responder"
                despues, _ = await cronometrar(c, "bcra_variables", {})
            assert server._cliente is cliente
            await server._cliente.aclose()
            return colgada, demora, despues, dict(fuente.pedidos)

    colgada, demora, despues, pedidos = asyncio.run(correr())
    assert colgada.is_error
    assert colgada.content[0].text == "La fuente no respondió en 2 segundos. Probá de nuevo en un minuto."
    assert 1.5 <= demora < 2.0
    assert not despues.is_error and "Tipo de cambio mayorista" in despues.content[0].text
    assert pedidos["bcra"] == 2
    assert [l["estado"] for l in llamadas(capa)] == ["presupuesto", "ok"]
    cortado = [l for l in capa.lineas if l["evento"] == "pedido_fuente"][0]
    assert cortado["resultado"] == "cancelado" and cortado["estado_http"] is None


def test_presupuesto_desde_el_entorno(monkeypatch):
    monkeypatch.setenv("INDICES_AR_CACHE", "memoria")
    monkeypatch.delenv("INDICES_AR_PRESUPUESTO_S", raising=False)
    monkeypatch.delenv("INDICES_AR_FUENTE_CAIDA_S", raising=False)
    c = remoto.crear_capa()
    assert (c.presupuesto_s, c.fuente_caida_s) == (25, 30)
    monkeypatch.setenv("INDICES_AR_PRESUPUESTO_S", "12.5")
    monkeypatch.setenv("INDICES_AR_FUENTE_CAIDA_S", "45")
    c = remoto.crear_capa()
    assert (c.presupuesto_s, c.fuente_caida_s) == (12.5, 45)
    for malo in ("", "abc", "0", "-3", "inf", "nan"):
        monkeypatch.setenv("INDICES_AR_PRESUPUESTO_S", malo)
        assert remoto.crear_capa().presupuesto_s == 25


def test_con_valores_de_produccion_el_primer_timeout_marca_antes_del_corte_y_el_tercer_intento_no_entra():
    """Cuenta de diseño con los valores de producción (10 s por intento, esperas de 1 y 3 s, corte a 24,5 s).

    Con la fuente colgada entran dos intentos completos y la espera; el tercero lo corta el presupuesto.
    El primer timeout, que marca la fuente para las consultas siguientes, llega a los 10 s.
    """
    capa = remoto.Capa(remoto.Memoria())
    t, (espera_1, espera_2) = server.TIMEOUT_FUENTE, server.ESPERAS_REINTENTO
    assert capa.corte_s() == remoto.PRESUPUESTO_S - remoto.MARGEN_S == 24.5
    assert t < capa.corte_s()  # el primer timeout marca dentro del presupuesto
    assert t + espera_1 + t + espera_2 < capa.corte_s()  # dos intentos completos y la espera del tercero
    assert t + espera_1 + t + espera_2 + t > capa.corte_s()  # tres intentos colgados no entran: corta el presupuesto
    assert remoto.PRESUPUESTO_S < 60  # timeout de la función


def test_tres_intentos_cortos_entran_en_el_presupuesto_y_marcan_la_fuente(capa, monkeypatch):
    """Lo mismo a escala, con pedidos de verdad: con intentos de 0,2 s y esperas de 0,1 y 0,2 s, los tres
    intentos contra una fuente colgada entran en el presupuesto de 2 s y la consulta agota los intentos."""
    monkeypatch.setattr(server, "TIMEOUT_FUENTE", 0.2)
    monkeypatch.setattr(server, "ESPERAS_REINTENTO", (0.1, 0.2))

    async def correr():
        async with FuenteFalsa() as fuente:
            apuntar_a(monkeypatch, fuente)
            fuente.modo["bcra"] = "colgar"
            async with Client(server.servidor) as c:
                r, demora = await cronometrar(c, "bcra_variables", {})
            await server._cliente.aclose()
            return r, demora, fuente.pedidos["bcra"], await capa.esta_caida("bcra")

    r, demora, pedidos, caida = asyncio.run(correr())
    assert r.is_error and "No se pudo conectar con el BCRA (ReadTimeout)" in r.content[0].text
    assert pedidos == 3 and demora < 2.0 and caida
    intentos = [(l["intento"], l["resultado"]) for l in capa.lineas if l["evento"] == "pedido_fuente"]
    assert intentos == [(1, "timeout"), (2, "timeout"), (3, "timeout")]
    assert llamadas(capa)[0]["estado"] == "error"


# --------------------------------------------------------------------------- fuente caída


def test_fuente_caida_responde_al_instante_sin_llamarla_y_la_otra_sigue(capa, monkeypatch):
    monkeypatch.setattr(server, "TIMEOUT_FUENTE", 0.3)  # el intento corta antes que el presupuesto

    async def correr():
        async with FuenteFalsa() as fuente:
            apuntar_a(monkeypatch, fuente)
            async with Client(server.servidor) as c:
                guardada, _ = await cronometrar(c, "indec_consultar", ipc("Nacional"))  # queda en la caché
                fuente.modo["indec"] = "colgar"
                primera, _ = await cronometrar(c, "indec_consultar", ipc("GBA"))  # corta por tiempo y marca
                pedidos_antes = fuente.pedidos["indec"]
                caida, demora = await cronometrar(c, "indec_consultar", ipc("Patagonia"))
                pedidos_despues = fuente.pedidos["indec"]
                de_cache, _ = await cronometrar(c, "indec_consultar", ipc("Nacional"))
                bcra, _ = await cronometrar(c, "bcra_variables", {})
                # Pasado el plazo de la marca, se vuelve a consultar al INDEC.
                capa.reloj_fake.t += capa.fuente_caida_s + 1
                fuente.modo["indec"] = "responder"
                vuelta, _ = await cronometrar(c, "indec_consultar", ipc("Patagonia"))
            await server._cliente.aclose()
            return guardada, primera, caida, demora, pedidos_antes, pedidos_despues, de_cache, bcra, vuelta

    guardada, primera, caida, demora, antes, despues, de_cache, bcra, vuelta = asyncio.run(correr())
    assert not guardada.is_error
    assert primera.is_error
    # El SDK antepone "Error executing tool <nombre>: " a todo ToolError, como a los demás errores de consulta.
    assert caida.is_error and caida.content[0].text.endswith(": El INDEC no está respondiendo; probá en un minuto.")
    assert demora < 1
    assert despues == antes  # no le pidió nada al INDEC
    assert not de_cache.is_error  # lo que está en la caché sigue saliendo
    assert not bcra.is_error  # la otra fuente sigue andando
    assert not vuelta.is_error
    estados = [l["estado"] for l in llamadas(capa)]
    assert estados[2:] == ["fuente_caida", "ok", "ok", "ok"]
    assert estados[1] in ("presupuesto", "error")
    assert llamadas(capa)[2]["pedidos_afuera"] == 0
    timeouts = [l for l in capa.lineas if l["evento"] == "pedido_fuente" and l["resultado"] == "timeout"]
    assert timeouts and timeouts[0]["fuente"] == "indec"


def test_la_marca_vale_entre_contenedores_y_por_fuente(monkeypatch):
    """Contrato de la marca: dos capas sobre el MISMO objeto Memoria (no dos procesos) se ven las marcas.
    Que valga entre contenedores depende de que el backend sea compartido, que es DynamoDB: lo prueba
    test_marca_entre_dos_contenedores_con_dynamodb, con dos backends sobre la misma tabla."""
    reloj = Reloj()
    backend = remoto.Memoria(reloj)
    uno = remoto.Capa(backend, reloj=reloj, registrar=lambda l: None)
    otro = remoto.Capa(backend, reloj=reloj, registrar=lambda l: None)
    pedidos = []

    async def buscar():
        pedidos.append(1)
        return {"ok": True}

    async def correr():
        await uno.marcar_caida("catalogo")  # el catálogo es el INDEC
        with pytest.raises(remoto.FuenteCaida) as e:
            await otro.traer("indec", "https://api.indec.gob.ar/v1/x", buscar)
        assert await otro.traer("bcra", "https://api.bcra.gob.ar/x", buscar) == {"ok": True}
        reloj.t += remoto.FUENTE_CAIDA_S + 1
        assert await otro.traer("indec", "https://api.indec.gob.ar/v1/x", buscar) == {"ok": True}
        return str(e.value)

    assert asyncio.run(correr()) == "El INDEC no está respondiendo; probá en un minuto."
    assert len(pedidos) == 2


def test_backend_caido_no_inventa_fuentes_caidas():
    class Roto:
        async def leer(self, clave):
            raise RuntimeError("sin red")

        async def guardar(self, clave, valor, ttl):
            raise RuntimeError("sin red")

        async def sumar(self, clave, ttl):
            raise RuntimeError("sin red")

    capa = remoto.Capa(Roto(), registrar=lambda l: None)

    async def correr():
        await capa.marcar_caida("indec")
        return await capa.esta_caida("indec")

    assert asyncio.run(correr()) is False


def test_desconexion_a_mitad_de_camino_no_marca_la_fuente(capa, monkeypatch):
    """Una conexión reutilizada que el servidor ya cerró no dice que la fuente esté caída."""

    async def falla():
        raise httpx2.RemoteProtocolError("Server disconnected without sending a response.")

    async def correr():
        with pytest.raises(httpx2.RemoteProtocolError):
            await server.pedido_a_fuente("bcra", "/monetarias/5", 1, falla)
        return await capa.esta_caida("bcra")

    assert asyncio.run(correr()) is False
    (linea,) = [l for l in capa.lineas if l["evento"] == "pedido_fuente"]
    assert linea["resultado"] == "conexion"


# --------------------------------------------------------------------------- registro


def test_lineas_inicio_pedido_fuente_y_llamada_sin_datos_de_quien_consulta(capa, monkeypatch):
    async def correr():
        async with FuenteFalsa() as fuente:
            apuntar_a(monkeypatch, fuente)
            async with Client(server.servidor) as c:
                await c.call_tool("indec_consultar", ipc(PRIVADO))
                await c.call_tool("bcra_variables", {"buscar": PRIVADO})
            await server._cliente.aclose()

    asyncio.run(correr())
    eventos = [l["evento"] for l in capa.lineas]
    assert eventos == ["inicio", "pedido_fuente", "llamada", "inicio", "pedido_fuente", "llamada"]
    inicio, pedido, llamada = capa.lineas[:3]
    assert inicio == {"evento": "inicio", "herramienta": "indec_consultar"}
    assert set(pedido) == {"evento", "fuente", "ruta", "ms", "estado_http", "intento", "resultado"}
    assert (pedido["fuente"], pedido["ruta"], pedido["estado_http"], pedido["intento"], pedido["resultado"]) == (
        "indec", "ipc_nacional", 200, 1, "ok"
    )
    assert isinstance(pedido["ms"], int)
    bcra = capa.lineas[4]
    assert (bcra["fuente"], bcra["ruta"]) == ("bcra", "/bcra/monetarias")  # la ruta, sin la consulta
    assert llamada["estado"] == "ok" and llamada["servicio"] == "ipc_nacional"
    todo = json.dumps(capa.lineas)
    for prohibido in (PRIVADO, TOKEN, "127.0.0.1", "http://", "?", "Bearer", "limit="):
        assert prohibido not in todo


def test_sin_capa_no_hay_registro_de_pedidos(monkeypatch):
    """Por stdio no hay capa: el pedido sale igual y no se escribe nada."""
    monkeypatch.setattr(server, "_capa", None)

    async def ok():
        return httpx2.Response(200, json={})

    r = asyncio.run(server.pedido_a_fuente("bcra", "/x", 1, ok))
    assert r.status_code == 200


# --------------------------------------------------------------------------- arreglos del juez adverso


class TablaFalsa:
    """Una tabla DynamoDB en memoria, compartida por varios clientes: lo que ven dos contenedores."""

    def __init__(self):
        self.items = {}
        self.lecturas = []  # (clave, ConsistentRead)

    def get_item(self, TableName, Key, ConsistentRead):
        self.lecturas.append((Key["pk"]["S"], ConsistentRead))
        item = self.items.get(Key["pk"]["S"])
        return {"Item": item} if item else {}

    def put_item(self, TableName, Item):
        self.items[Item["pk"]["S"]] = Item

    def delete_item(self, TableName, Key):
        self.items.pop(Key["pk"]["S"], None)

    def update_item(self, TableName, Key, ExpressionAttributeValues, ReturnValues, **_):
        item = self.items.setdefault(Key["pk"]["S"], {"pk": Key["pk"], "n": {"N": "0"}, "ttl": ExpressionAttributeValues[":vence"]})
        item["n"] = {"N": str(int(item["n"]["N"]) + 1)}
        return {"Attributes": {"n": item["n"], "ttl": item["ttl"]}}


def test_marca_entre_dos_contenedores_con_dynamodb():
    """Dos capas, cada una con su propio backend Dynamo, sobre la misma tabla: la marca de una la ve la otra,
    con lectura consistente, y la otra la borra cuando la fuente vuelve a contestar."""
    reloj = Reloj()
    tabla = TablaFalsa()
    uno = remoto.Capa(remoto.Dynamo("t", cliente=tabla, reloj=reloj), reloj=reloj, registrar=lambda l: None)
    otro = remoto.Capa(remoto.Dynamo("t", cliente=tabla, reloj=reloj), reloj=reloj, registrar=lambda l: None)

    async def buscar():
        return {"ok": True}

    async def correr():
        await uno.marcar_caida("indec")
        with pytest.raises(remoto.FuenteCaida):
            await otro.traer("indec", "https://api.indec.gob.ar/v1/x", buscar)
        await otro.fuente_responde("indec")  # el otro contenedor vio la marca y la fuente contestó: la borra
        return await uno.esta_caida("indec")

    assert asyncio.run(correr()) is False
    assert "f#caida#indec" not in tabla.items
    marcas = [consistente for clave, consistente in tabla.lecturas if clave.startswith("f#caida#")]
    caches = [consistente for clave, consistente in tabla.lecturas if clave.startswith("c#")]
    assert marcas and all(marcas) and not any(caches)


def test_cliente_dynamodb_con_timeouts_cortos():
    pytest.importorskip("botocore")
    config = remoto.config_dynamo()
    assert (config.connect_timeout, config.read_timeout) == (2, 3)
    assert config.retries == {"mode": "standard", "total_max_attempts": 2}


def test_backend_colgado_no_demora_la_consulta_a_una_fuente_sana(capa, monkeypatch):
    """Un backend que no contesta se trata como caído: la consulta sigue sin caché y sin marca, en pocos segundos."""

    class Colgado:
        async def leer(self, clave, consistente=False):
            await asyncio.sleep(3600)

        async def guardar(self, clave, valor, ttl):
            await asyncio.sleep(3600)

        async def sumar(self, clave, ttl):
            await asyncio.sleep(3600)

        async def borrar(self, clave):
            await asyncio.sleep(3600)

    capa.backend = Colgado()
    capa.tope_backend_s = 0.3
    capa.presupuesto_s = 10

    async def correr():
        async with FuenteFalsa() as fuente:
            apuntar_a(monkeypatch, fuente)
            async with Client(server.servidor) as c:
                primera, demora_1 = await cronometrar(c, "bcra_variables", {})
                server._bcra = None
                segunda, demora_2 = await cronometrar(c, "bcra_variables", {})
            await server._cliente.aclose()
            return primera, demora_1, segunda, demora_2

    primera, demora_1, segunda, demora_2 = asyncio.run(correr())
    assert not primera.is_error and not segunda.is_error
    assert demora_1 < 1.0  # un solo tope de 0,3 s: después el proceso deja de consultar el backend
    assert demora_2 < 0.3
    assert [l["operacion"] for l in capa.lineas if l["evento"] == "error_cache"] == ["sumar"]
    assert [l["cache"] for l in llamadas(capa)] == ["miss", "miss"]


class ClienteFalso:
    """Cliente HTTP con un guion: cada pedido devuelve el siguiente estado o levanta la siguiente excepción."""

    def __init__(self, guion):
        self.guion = list(guion)
        self.pedidos = 0

    async def get(self, url, **_):
        self.pedidos += 1
        paso = self.guion.pop(0)
        if isinstance(paso, BaseException):
            raise paso
        return httpx2.Response(paso, json={"results": []}, request=httpx2.Request("GET", url))


def con_guion(monkeypatch, guion) -> ClienteFalso:
    cliente = ClienteFalso(guion)
    monkeypatch.setattr(server, "_cliente", cliente)
    monkeypatch.setattr(server, "ESPERAS_REINTENTO", (0.01, 0.01))
    return cliente


def test_conexion_fallida_aislada_no_marca_si_el_reintento_funciona(capa, monkeypatch):
    con_guion(monkeypatch, [httpx2.ConnectError("rechazada"), 200])
    asyncio.run(server.pedir_al_bcra("https://api.bcra.gob.ar/estadisticas/v4.0/monetarias/5?desde=2026-01-01"))
    assert asyncio.run(capa.esta_caida("bcra")) is False
    assert [l["resultado"] for l in capa.lineas if l["evento"] == "pedido_fuente"] == ["conexion", "ok"]


def test_conexion_fallida_en_los_tres_intentos_marca_la_fuente(capa, monkeypatch):
    con_guion(monkeypatch, [httpx2.ConnectError("rechazada")] * 3)
    with pytest.raises(server.ErrorConsulta):
        asyncio.run(server.pedir_al_bcra("https://api.bcra.gob.ar/estadisticas/v4.0/monetarias/5"))
    assert asyncio.run(capa.esta_caida("bcra")) is True
    assert asyncio.run(capa.esta_caida("indec")) is False


def test_un_pedido_bueno_borra_la_marca(capa, monkeypatch):
    """Timeout en el primer intento (marca en el acto) y respuesta buena en el segundo: la marca se borra."""
    con_guion(monkeypatch, [httpx2.ReadTimeout("lenta"), 200])
    asyncio.run(server.pedir_al_bcra("https://api.bcra.gob.ar/estadisticas/v4.0/monetarias/5"))
    assert asyncio.run(capa.esta_caida("bcra")) is False
    assert "f#caida#bcra" not in capa.backend._datos


def test_espera_local_del_pool_no_marca_la_fuente(capa, monkeypatch):
    con_guion(monkeypatch, [httpx2.PoolTimeout("sin conexiones libres")] * 3)
    with pytest.raises(server.ErrorConsulta):
        asyncio.run(server.pedir_al_bcra("https://api.bcra.gob.ar/estadisticas/v4.0/monetarias/5"))
    assert asyncio.run(capa.esta_caida("bcra")) is False
    assert {l["resultado"] for l in capa.lineas if l["evento"] == "pedido_fuente"} == {"espera_local"}


def test_registro_sin_texto_libre_en_herramienta_ni_servicio(capa, monkeypatch):
    async def correr():
        async with FuenteFalsa() as fuente:
            apuntar_a(monkeypatch, fuente)
            async with Client(server.servidor) as c:
                await c.call_tool(f"no-existe {PRIVADO}", {"servicio": "ipc_nacional"})
                await c.call_tool("indec_consultar", {"servicio": f"Mi DNI es 12345678 {PRIVADO}"})
                await c.call_tool("indec_consultar", {"servicio": 12345678})
                await c.call_tool("indec_consultar", {"servicio": "IPC_Nacional"})  # fuera de formato: mayúsculas
                await c.call_tool("indec_consultar", ipc("Nacional"))
            if server._cliente is not None:
                await server._cliente.aclose()

    asyncio.run(correr())
    inicios = [l["herramienta"] for l in capa.lineas if l["evento"] == "inicio"]
    assert inicios == ["desconocida"] + ["indec_consultar"] * 4
    assert [(l["herramienta"], l.get("servicio")) for l in llamadas(capa)] == [
        ("desconocida", "ipc_nacional"),
        ("indec_consultar", "invalido"),
        ("indec_consultar", "invalido"),
        ("indec_consultar", "invalido"),
        ("indec_consultar", "ipc_nacional"),
    ]
    todo = json.dumps(capa.lineas)
    assert PRIVADO not in todo and "12345678" not in todo and "no-existe" not in todo
