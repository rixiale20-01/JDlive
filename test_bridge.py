#!/usr/bin/env python3
"""Pruebas del puente Baña al cerdito (modo simular, sin TikTok real).

Arranca bridge.py en modo solo-simular en un puerto de pruebas y verifica:
  1. /salud responde ok, en_vivo=false, en_cola=0
  2. /siguiente con cola vacía -> {"nada": true}
  3. El mapa carga las 7 cartas con los nombres en español
  4. /simular encola y /siguiente entrega en orden FIFO y saca de la cola
  5. Un regalo no mapeado se ignora (no entra a la cola)
  6. POST /simular también funciona

Uso:
  python test_bridge.py
Sale con código 0 si todo pasa, 1 si algo falla.
"""

import json
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

PUERTO_PRUEBA = 18765
BASE = f"http://127.0.0.1:{PUERTO_PRUEBA}"

FALLOS = []
PASADAS = []


def check(nombre, condicion, detalle=""):
    if condicion:
        PASADAS.append(nombre)
        print(f"  ✓ {nombre}")
    else:
        FALLOS.append(nombre)
        print(f"  ✗ {nombre} {detalle}")


def get(ruta):
    ruta = urllib.parse.quote(ruta, safe="/?=&@")
    with urllib.request.urlopen(BASE + ruta, timeout=5) as resp:
        return resp.status, json.loads(resp.read())


def post(ruta, datos):
    req = urllib.request.Request(
        BASE + ruta,
        data=json.dumps(datos).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.status, json.loads(resp.read())


def main():
    print("Arrancando puente en modo simular (puerto %d)..." % PUERTO_PRUEBA)
    proc = subprocess.Popen(
        [sys.executable, "bridge.py", "--simular", "--puerto", str(PUERTO_PRUEBA)],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        # Esperar a que la API responda.
        for _ in range(30):
            try:
                get("/salud")
                break
            except OSError:
                time.sleep(0.5)
        else:
            print("✗ El puente no arrancó a tiempo")
            return 1

        print("\n[1] /salud")
        _, salud = get("/salud")
        check("salud.ok es true", salud.get("ok") is True, str(salud))
        check("salud.en_vivo es false en modo simular", salud.get("en_vivo") is False, str(salud))
        check("salud.en_cola empieza en 0", salud.get("en_cola") == 0, str(salud))

        print("\n[2] Cola vacía")
        _, vacia = get("/siguiente")
        check("/siguiente vacío -> {'nada': true}", vacia == {"nada": True}, str(vacia))

        print("\n[3] Mapa cargado")
        _, mapa = get("/mapa")
        esperado = {
            "Rosa": "lodo", "Café": "lluvia", "Helado": "establo",
            "Dona": "esponja", "Perfume": "puerta",
            "Gafas de sol": "rayo", "Corona": "pararrayos",
        }
        for regalo, carta in esperado.items():
            check(f"mapa: {regalo} -> {carta}", mapa.get(regalo) == carta,
                  f"vino {mapa.get(regalo)!r}")

        print("\n[4] Orden FIFO y que /siguiente saca de la cola")
        _, r1 = get("/simular?regalo=Rosa&de=@ana")
        _, r2 = get("/simular?regalo=Café&de=@luis")
        _, r3 = get("/simular?regalo=Helado&de=@ana")
        check("simular Rosa aceptado", r1 == {"ok": True, "regalo": "Rosa", "carta": "lodo", "de": "@ana"}, str(r1))
        check("simular Café aceptado", r2.get("carta") == "lluvia", str(r2))
        check("simular Helado aceptado", r3.get("carta") == "establo", str(r3))
        _, salud = get("/salud")
        check("en_cola es 3 tras 3 regalos", salud.get("en_cola") == 3, str(salud))
        _, primero = get("/siguiente")
        _, segundo = get("/siguiente")
        _, tercero = get("/siguiente")
        check("primero en salir es Rosa/lodo/@ana",
              primero == {"regalo": "Rosa", "carta": "lodo", "de": "@ana"}, str(primero))
        check("segundo en salir es Café/lluvia/@luis",
              segundo == {"regalo": "Café", "carta": "lluvia", "de": "@luis"}, str(segundo))
        check("tercero en salir es Helado/establo/@ana",
              tercero == {"regalo": "Helado", "carta": "establo", "de": "@ana"}, str(tercero))
        _, vacia = get("/siguiente")
        check("la cola queda vacía tras sacar los 3", vacia == {"nada": True}, str(vacia))
        check("un regalo no se entrega dos veces (segunda lectura vacía)",
              get("/siguiente")[1] == {"nada": True})

        print("\n[5] Regalo no mapeado se ignora")
        _, r = get("/simular?regalo=León&de=@rico")
        check("simular León responde ok=false", r.get("ok") is False, str(r))
        _, salud = get("/salud")
        check("León no entró a la cola (en_cola sigue en 0)", salud.get("en_cola") == 0, str(salud))
        check("/siguiente sigue vacío", get("/siguiente")[1] == {"nada": True})

        print("\n[6] POST /simular")
        _, r = post("/simular", {"regalo": "Corona", "de": "@prueba-post"})
        check("POST Corona aceptado", r == {"ok": True, "regalo": "Corona", "carta": "pararrayos", "de": "@prueba-post"}, str(r))
        _, item = get("/siguiente")
        check("POST Corona llega por /siguiente",
              item == {"regalo": "Corona", "carta": "pararrayos", "de": "@prueba-post"}, str(item))

        print("\n[7] Rutas desconocidas")
        try:
            get("/no-existe")
            check("ruta desconocida da 404", False, "respondió 200")
        except urllib.error.HTTPError as e:
            check("ruta desconocida da 404", e.code == 404, f"código {e.code}")

        print(f"\n{PASADAS.__len__()} pasadas, {FALLOS.__len__()} fallidas.")
        return 1 if FALLOS else 0
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
        print("Puente de pruebas apagado.")


if __name__ == "__main__":
    sys.exit(main())
