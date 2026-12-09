import argparse
import json
import socket
import threading
import time

HOST = "127.0.0.1"

UMBRAL_TEMP = 40.0
UMBRAL_BATERIA = 20.0


def evaluate_status(trama):
    """Aplica las dos reglas de control y devuelve el server_status."""
    temp = float(trama.get("temp_motor", 0.0))
    bateria = float(trama.get("battery", 100.0))

    if temp > UMBRAL_TEMP:
        return "ALARM_HIGH_TEMP"
    if bateria < UMBRAL_BATERIA:
        return "ALARM_LOW_BATTERY"
    return "NORMAL"


def send_json(conn, objeto):
    """Envia un objeto como una linea JSON terminada en \\n."""
    conn.sendall((json.dumps(objeto) + "\n").encode("utf-8"))


class MultithreadedTCPApp:
    def __init__(self, port=5000, num_iter=360, process_delay=0.0):
        self.port = port
        self.num_iter = num_iter
        self.process_delay = process_delay

    def client_handler_thread(self, conn, addr):
        # TODO paso 2.3
        pass

    def run_application(self):
        # TODO paso 2.2
        pass


def main():
    parser = argparse.ArgumentParser(description="Servidor TCP concurrente de control (EOII)")
    parser.add_argument("--port", type=int, default=5000, help="Puerto TCP de escucha")
    parser.add_argument("--num-iter", type=int, default=360,
                        help="Tramas por cliente (0 = sin fin)")
    parser.add_argument("--self-test", action="store_true",
                        help="Lanza clientes internos de prueba")
    parser.add_argument("--clients", type=int, default=1,
                        help="Numero de clientes de prueba (con --self-test)")
    parser.add_argument("--process-delay", type=float, default=0.0,
                        help="Segundos de procesado simulado por trama")
    args = parser.parse_args()

    app = MultithreadedTCPApp(port=args.port, num_iter=args.num_iter,
                              process_delay=args.process_delay)
    app.run_application()


if __name__ == "__main__":
    main()
