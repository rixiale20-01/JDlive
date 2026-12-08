#!/usr/bin/env python3
"""
Puente TikTok Live -> Baña al cerdito
======================================

Un solo proceso, dos trabajos:

1. Escucha el LIVE de TikTok del creador (por @usuario, SIN login ni
   contraseña) con la librería TikTokLive y, cada vez que alguien manda
   un regalo mapeado, lo pone en una cola FIFO.
2. Sirve una API HTTP mínima para que el juego (Godot) pregunte cada
   segundo si llegó algún regalo.

Endpoints (JSON):
  GET /siguiente   -> el regalo más viejo de la cola Y LO SACA de la cola
                      {"regalo": "Rosa", "carta": "lodo", "de": "@usuario"}
                      Si la cola está vacía: {"nada": true}
  GET /salud       -> {"ok": true, "en_vivo": true/false, "en_cola": <n>}
  GET /simular?regalo=Rosa&de=@prueba
  POST /simular    -> {"regalo": "Rosa", "de": "@prueba"} (JSON)
                      Mete un regalo en la misma cola, para probar SIN un
                      live real. Sirve en cualquier modo.
  GET /mapa        -> el mapa regalo -> carta que está cargado ahora.

El mapa regalo -> carta vive SOLO en mapa-regalos.json. El juego nunca
lo tiene fijo: para cambiar qué regalo da qué carta, edita ese archivo
y reinicia el puente.

Modo sin live (pruebas locales):
  python bridge.py --simular
  En este modo NO se conecta a TikTok; solo funciona la API y /simular.

TikTok NO tiene API oficial de regalos en tiempo real. Esto usa la
librería de la comunidad TikTokLive, que se conecta al websocket interno
de TikTok. Puede romperse si TikTok cambia algo: por eso el juego debe
seguir funcionando normal aunque este puente no responda.
"""

import argparse
import json
import logging
import os
import signal
import sys
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [puente] %(levelname)s: %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("puente")

CARTAS_VALIDAS = {"lodo", "lluvia", "establo", "esponja", "puerta", "rayo", "pararrayos"}

# ---------------------------------------------------------------------------
# Configuración
# ---------------------------------------------------------------------------

DEFAULT_CONFIG = {
    "tiktok_usuario": "@alegriarixi",
    "puerto": 8765,
    "host": "0.0.0.0",
    "solo_simular": False,
    "mapa": "mapa-regalos.json",
}


def cargar_config(ruta):
    """Lee config.json si existe; si no, usa los valores por defecto."""
    config = dict(DEFAULT_CONFIG)
    if os.path.exists(ruta):
        with open(ruta, "r", encoding="utf-8") as f:
            config.update(json.load(f))
        log.info("Configuración cargada de %s", ruta)
    else:
        log.info("Sin %s, usando valores por defecto", ruta)
    # En Render (y otros hosts) el puerto lo da la variable de entorno PORT.
    if os.environ.get("PORT"):
        config["puerto"] = int(os.environ["PORT"])
    return config


def cargar_mapa(ruta):
    """Lee mapa-regalos.json -> {nombre del regalo: id de carta}.

    Acepta dos formas por entrada: "Rosa": "lodo" o
    "Rosa": {"carta": "lodo", "monedas": 1}. Las claves que empiezan
    con "_" son notas y se ignoran.
    """
    with open(ruta, "r", encoding="utf-8") as f:
        crudo = json.load(f)
    mapa = {}
    for nombre, valor in crudo.items():
        if nombre.startswith("_"):
            continue
        carta = valor.get("carta") if isinstance(valor, dict) else valor
        if carta not in CARTAS_VALIDAS:
            log.warning("Mapa: %r apunta a carta inválida %r, se ignora", nombre, carta)
            continue
        mapa[nombre] = carta
    log.info("Mapa cargado: %d regalos (%s)", len(mapa), ruta)
    return mapa


# ---------------------------------------------------------------------------
# Cola de regalos (FIFO, segura entre hilos)
# ---------------------------------------------------------------------------

class ColaRegalos:
    def __init__(self):
        self._cola = deque()
        self._lock = threading.Lock()

    def poner(self, regalo, carta, de):
        with self._lock:
            self._cola.append({"regalo": regalo, "carta": carta, "de": de})
        log.info("En cola: %s -> %s (de %s) | en cola: %d",
                 regalo, carta, de, len(self._cola))

    def sacar(self):
        """Saca el regalo más viejo, o None si la cola está vacía."""
        with self._lock:
            return self._cola.popleft() if self._cola else None

    def cantidad(self):
        with self._lock:
            return len(self._cola)


# Estado compartido entre el hilo de TikTok y el servidor HTTP.
class Estado:
    def __init__(self):
        self.cola = ColaRegalos()
        self.en_vivo = False          # True mientras el websocket está conectado
        self.ultimo_error = None      # último error del listener, si lo hubo
        self.mapa = {}                # nombre del regalo -> carta


ESTADO = Estado()


def procesar_regalo(nombre_regalo, de):
    """Mete un regalo en la cola si está en el mapa. Devuelve el dict
    encolado, o None si el regalo no está mapeado (se ignora)."""
    nombre = (nombre_regalo or "").strip()
    carta = ESTADO.mapa.get(nombre)
    if carta is None:
        log.info("Regalo no mapeado, se ignora: %r (de %s)", nombre, de)
        return None
    item = {"regalo": nombre, "carta": carta, "de": de}
    ESTADO.cola.poner(**item)
    return item


# ---------------------------------------------------------------------------
# Listener de TikTok Live (hilo aparte)
# ---------------------------------------------------------------------------

def hilo_tiktok(usuario):
    """Conecta al live de @usuario y encola cada regalo al terminar su
    racha. Reintenta cada 15 s si se cae la conexión (p. ej. el creador
    no está en vivo todavía)."""
    try:
        from TikTokLive import TikTokLiveClient
        # TikTokLive 7.x: la suscripción es por CLASE de evento, no por
        # nombre en texto. Con "gift" en texto falla con
        # "'str' object has no attribute 'get_type'" y el listener
        # nunca conecta. (Corregido 2026-12-07.)
        from TikTokLive.events import ConnectEvent, DisconnectEvent, GiftEvent
    except ImportError as exc:
        log.error("No se pudo importar TikTokLive (%s). El puente sigue "
                  "sirviendo la API y /simular, pero no escuchará TikTok.", exc)
        ESTADO.ultimo_error = f"falta TikTokLive: {exc}"
        return

    # httpx (que usa TikTokLive) lee NO_PROXY del entorno y se rompe con
    # valores como "[::1]" o "*[::1]" (InvalidURL al construir el cliente).
    # Este sandbox tiene un NO_PROXY así; en Render no existe. Lo dejamos
    # en un valor mínimo y válido antes de construir el cliente. El puente
    # solo habla con tiktok.com, así que no necesita más excepciones.
    # Se hace aquí, en el hilo de TikTok, antes de crear el cliente.
    os.environ["NO_PROXY"] = "localhost,127.0.0.1"
    os.environ["no_proxy"] = "localhost,127.0.0.1"

    while True:
        try:
            cliente = TikTokLiveClient(unique_id=usuario)

            @cliente.on(ConnectEvent)
            async def al_conectar(_evento):
                ESTADO.en_vivo = True
                ESTADO.ultimo_error = None
                log.info("Conectado al live de %s", usuario)

            @cliente.on(DisconnectEvent)
            async def al_desconectar(_evento):
                ESTADO.en_vivo = False
                log.warning("Desconectado del live de %s", usuario)

            @cliente.on(GiftEvent)
            async def al_regalo(evento):
                # event.streaking es True MIENTRAS dura una racha del mismo
                # regalo. Solo actuamos cuando la racha TERMINA (streaking
                # False): así una racha de 10 Rosas llega UNA sola vez, con
                # repeat_count = 10. Los regalos que no se pueden acumular
                # en racha llegan directos con streaking False.
                if evento.streaking:
                    return
                regalo = evento.gift
                nombre = getattr(regalo, "gift_name", None) or getattr(regalo, "name", "")
                remitente = getattr(evento.user, "unique_id", None) or "?"
                if not nombre:
                    return
                procesar_regalo(nombre, "@" + remitente)

            # fetch_gift_info=True trae el costo en monedas de cada regalo.
            log.info("Conectando al live de %s ...", usuario)
            cliente.run(fetch_gift_info=True)
        except Exception as exc:  # noqa: BLE001 - reintentar siempre
            ESTADO.en_vivo = False
            ESTADO.ultimo_error = str(exc)
            log.warning("Listener de TikTok falló: %s. Reintentando en 15 s.", exc)
            time.sleep(15)


# ---------------------------------------------------------------------------
# API HTTP (solo stdlib)
# ---------------------------------------------------------------------------

class Manejador(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _responder(self, codigo, datos):
        cuerpo = json.dumps(datos, ensure_ascii=False).encode("utf-8")
        self.send_response(codigo)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(cuerpo)))
        self.end_headers()
        self.wfile.write(cuerpo)

    def _simular(self, regalo, de):
        if not regalo:
            self._responder(400, {"ok": False, "error": "falta el parámetro 'regalo'"})
            return
        item = procesar_regalo(regalo, de or "@prueba")
        if item is None:
            self._responder(200, {"ok": False, "error": "regalo no mapeado", "regalo": regalo})
        else:
            self._responder(200, {"ok": True, **item})

    def do_GET(self):  # noqa: N802 - nombre de http.server
        ruta = urlparse(self.path)
        if ruta.path == "/siguiente":
            item = ESTADO.cola.sacar()
            self._responder(200, item if item else {"nada": True})
        elif ruta.path == "/salud":
            self._responder(200, {
                "ok": True,
                "en_vivo": ESTADO.en_vivo,
                "en_cola": ESTADO.cola.cantidad(),
                "ultimo_error": ESTADO.ultimo_error,
            })
        elif ruta.path == "/mapa":
            self._responder(200, ESTADO.mapa)
        elif ruta.path == "/simular":
            params = parse_qs(ruta.query)
            self._simular(params.get("regalo", [None])[0],
                          params.get("de", ["@prueba"])[0])
        else:
            self._responder(404, {"ok": False, "error": "ruta no encontrada"})

    def do_POST(self):  # noqa: N802 - nombre de http.server
        ruta = urlparse(self.path)
        if ruta.path != "/simular":
            self._responder(404, {"ok": False, "error": "ruta no encontrada"})
            return
        try:
            largo = int(self.headers.get("Content-Length") or 0)
            datos = json.loads(self.rfile.read(largo) or b"{}")
        except (ValueError, OSError):
            self._responder(400, {"ok": False, "error": "cuerpo JSON inválido"})
            return
        self._simular(datos.get("regalo"), datos.get("de", "@prueba"))

    def log_message(self, formato, *args):
        log.info("%s - %s", self.address_string(), formato % args)


# ---------------------------------------------------------------------------
# Arranque
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Puente TikTok Live -> Baña al cerdito")
    parser.add_argument("--config", default="config.json", help="Archivo de configuración")
    parser.add_argument("--usuario", help="Usuario de TikTok a escuchar (ej. @alegriarixi)")
    parser.add_argument("--puerto", type=int, help="Puerto HTTP (por defecto 8765, o $PORT)")
    parser.add_argument("--simular", action="store_true",
                        help="Modo sin TikTok: solo API y /simular (para pruebas)")
    args = parser.parse_args()

    base = os.path.dirname(os.path.abspath(__file__))
    os.chdir(base)

    config = cargar_config(args.config)
    if args.usuario:
        config["tiktok_usuario"] = args.usuario
    if args.puerto:
        config["puerto"] = args.puerto
    if args.simular:
        config["solo_simular"] = True

    try:
        ESTADO.mapa = cargar_mapa(config["mapa"])
    except (OSError, ValueError) as exc:
        log.error("No se pudo cargar el mapa %s: %s", config["mapa"], exc)
        sys.exit(1)

    if config["solo_simular"]:
        log.info("Modo SOLO SIMULAR: no se conecta a TikTok.")
    else:
        hilo = threading.Thread(target=hilo_tiktok,
                                args=(config["tiktok_usuario"],),
                                daemon=True, name="tiktok")
        hilo.start()

    servidor = ThreadingHTTPServer((config["host"], config["puerto"]), Manejador)
    log.info("API lista en http://%s:%d  (/salud, /siguiente, /simular, /mapa)",
             config["host"], config["puerto"])

    def parar(_sig, _frame):
        log.info("Apagando puente...")
        # shutdown() NO se puede llamar desde el mismo hilo que corre
        # serve_forever (se quedaría esperando para siempre): se lanza
        # en otro hilo.
        threading.Thread(target=servidor.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, parar)
    signal.signal(signal.SIGTERM, parar)
    try:
        servidor.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
