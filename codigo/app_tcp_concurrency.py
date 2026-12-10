import argparse
import json
import random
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
        print(f"[TCP] Hilo de atencion para {addr} arrancado")
        conn.setblocking(True)
        atendidas = 0

        try:
            with conn, conn.makefile("r", encoding="utf-8") as lector:
                for linea in lector:
                    linea = linea.strip()
                    if not linea:
                        continue

                    try:
                        trama = json.loads(linea)
                        if not isinstance(trama, dict):
                            raise ValueError("no es un objeto JSON")
                    except ValueError:
                        print(f"[TCP] {addr} linea no valida: {linea!r} -> NACK")
                        send_json(conn, {"status": "NACK", "reason": "INVALID_JSON"})
                        continue

                    if self.process_delay > 0:
                        time.sleep(self.process_delay)

                    server_status = evaluate_status(trama)
                    ack = {
                        "status": "ACK",
                        "robot_id": trama.get("robot_id"),
                        "seq": trama.get("seq"),
                        "server_status": server_status,
                    }
                    send_json(conn, ack)
                    atendidas += 1
                    print(f"[TCP] {addr} seq={ack['seq']} -> {server_status}")

                    if self.num_iter != 0 and atendidas >= self.num_iter:
                        print(f"[TCP] {addr} alcanzado num_iter={self.num_iter}")
                        break

        except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError) as e:
            print(f"[TCP] {addr} conexion cortada: {e}")

        print(f"[TCP] Cliente {addr} desconectado ({atendidas} tramas atendidas)")

    # Hilo principal 
    def run_application(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as servidor:
            servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            servidor.bind((HOST, self.port))
            servidor.listen()
            servidor.settimeout(1.0)
            print(f"[TCP] Servidor escuchando en {HOST}:{self.port}")

            try:
                while True:
                    try:
                        conn, addr = servidor.accept()
                    except socket.timeout:
                        continue

                    print(f"[TCP] Cliente conectado: {addr}")
                    hilo = threading.Thread(target=self.client_handler_thread,
                                            args=(conn, addr), daemon=True)
                    hilo.start()
            except KeyboardInterrupt:
                print("[TCP] Servidor detenido con Ctrl+C")


def cliente_prueba(port, id_cliente, n_tramas, resultados):
    """Un cliente interno: envía n_tramas y cuenta los ACK recibidos."""
    acks = 0
    with socket.create_connection((HOST, port)) as s, s.makefile("r", encoding="utf-8") as lector:
        for seq in range(1, n_tramas + 1):
            trama = {
                "robot_id": f"TEST_{id_cliente}",
                "seq": seq,
                "battery": round(random.uniform(10, 100), 2),
                "temp_motor": round(random.uniform(30, 45), 2),
                "status": "MOVING",
            }
            send_json(s, trama)
            respuesta = json.loads(lector.readline())
            if respuesta.get("status") == "ACK":
                acks += 1
    resultados[id_cliente] = acks


def self_test(app, clients, n_tramas):
    """Lanza el servidor y 'clients' clientes a la vez; mide el tiempo total."""
    hilo_servidor = threading.Thread(target=app.run_application, daemon=True)
    hilo_servidor.start()
    time.sleep(0.5)                      # margen para que el servidor haga listen()

    resultados = [0] * clients
    hilos = [threading.Thread(target=cliente_prueba,
                              args=(app.port, i, n_tramas, resultados))
             for i in range(clients)]

    inicio = time.time()
    for h in hilos:
        h.start()
    for h in hilos:
        h.join()
    total = time.time() - inicio

    print(f"\n[SELF-TEST] {clients} clientes x {n_tramas} tramas, "
          f"process_delay={app.process_delay} s")
    print(f"[SELF-TEST] ACK recibidos por cliente: {resultados}")
    print(f"[SELF-TEST] Tiempo total: {total:.2f} s")
    print(f"[SELF-TEST] Si fuera secuencial: ~{clients * n_tramas * app.process_delay:.2f} s")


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
    if args.self_test:
        n_tramas = args.num_iter if args.num_iter > 0 else 10
        self_test(app, args.clients, n_tramas)
    else:
        app.run_application()


if __name__ == "__main__":
    main()
