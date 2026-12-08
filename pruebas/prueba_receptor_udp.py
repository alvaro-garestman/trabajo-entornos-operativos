"""Receptor UDP de prueba (NO se entrega): muestra lo que envía app_udp_sensor.py.

Uso: python prueba_receptor_udp.py --port 3000
"""
import argparse
import json
import socket

parser = argparse.ArgumentParser()
parser.add_argument("--port", type=int, default=3000)
args = parser.parse_args()

with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
    sock.bind(("127.0.0.1", args.port))
    print(f"Escuchando en UDP 127.0.0.1:{args.port} (Ctrl+C para salir)")
    try:
        while True:
            datos, origen = sock.recvfrom(4096)
            print(json.loads(datos.decode("utf-8")))
    except KeyboardInterrupt:
        pass
