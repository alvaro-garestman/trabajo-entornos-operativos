import argparse
import json
import socket
import time
import logging
import warnings

import paho.mqtt.client as mqtt
from asyncua import ua
from asyncua.sync import Client as OpcuaClient

HOST = "127.0.0.1"

TIMEOUT_TCP = 2.0          # segundos máximos esperando el ACK del servidor
REINTENTO_TCP = 5.0        # segundos entre intentos de reconexión al servidor TCP
REINTENTO_MQTT = 5.0       # segundos entre intentos de conexión al bróker MQTT
TOPIC_TELEMETRIA = "planta1/celda1/robots/telemetria"
REINTENTO_OPCUA = 5.0      # segundos entre intentos de conexión al servidor OPC UA
NAMESPACE_URI = "urn:freeopcua:python:server"

# Campo de la trama -> variable de Robot1 en el servidor OPC UA (figura 7)
TRAMA_A_OPCUA = {
    "pos_x": "R1Pos_x",
    "pos_y": "R1Pos_y",
    "battery": "Bateria",
    "temp_motor": "TempMotor",
}


def crear_cliente_mqtt(client_id):
    """Cliente de paho compatible con paho-mqtt 1.x y 2.x."""
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            return mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id=client_id)
    except AttributeError:
        return mqtt.Client(client_id=client_id)


class DataGatewayBridge:
    def __init__(self, udp_port=3000, tcp_port=5000, num_iter=360,
                 mqtt_port=1883, opcua_port=4840):
        self.udp_port = udp_port
        self.tcp_port = tcp_port
        self.num_iter = num_iter
        self.mqtt_port = mqtt_port
        self.opcua_port = opcua_port

        # Conexión persistente con el servidor TCP (paso 3)
        self.tcp_sock = None
        self.tcp_lector = None
        self.proximo_intento_tcp = 0.0

        # Conexión persistente con el bróker MQTT (paso 4)
        self.mqtt = None
        self.proximo_intento_mqtt = 0.0
        self.mqtt_caido = False     # para avisar una sola vez mientras el bróker no está

        # Conexión persistente con el servidor OPC UA (paso 5)
        self.opcua = None
        self.nodos_opcua = {}
        self.proximo_intento_opcua = 0.0

    # ------------------------------------------------------------------
    # Paso 3: servidor TCP de control
    # ------------------------------------------------------------------
    def conectar_tcp(self):
        """Abre la conexión con el servidor TCP. Devuelve True si lo consigue."""
        self.proximo_intento_tcp = time.time() + REINTENTO_TCP
        try:
            self.tcp_sock = socket.create_connection((HOST, self.tcp_port), timeout=TIMEOUT_TCP)
            self.tcp_lector = self.tcp_sock.makefile("r", encoding="utf-8")
            print(f"[BRIDGE] Conectado al servidor TCP {HOST}:{self.tcp_port}")
            return True
        except OSError as e:
            print(f"[BRIDGE] Servidor TCP no disponible ({e}); reintento en {REINTENTO_TCP:.0f} s")
            self.cerrar_tcp()
            return False

    def cerrar_tcp(self):
        for objeto in (self.tcp_lector, self.tcp_sock):
            if objeto is not None:
                try:
                    objeto.close()
                except OSError:
                    pass
        self.tcp_lector = None
        self.tcp_sock = None

    def consultar_servidor(self, trama, reintentar=True):
        """Envía la trama al servidor TCP y devuelve el server_status del ACK.

        Devuelve "SIN_EVALUAR" si el servidor no está, no responde a tiempo,
        cierra la conexión o contesta NACK.
        """
        if self.tcp_sock is None:
            if time.time() < self.proximo_intento_tcp or not self.conectar_tcp():
                return "SIN_EVALUAR"
        try:
            self.tcp_sock.sendall((json.dumps(trama) + "\n").encode("utf-8"))
            linea = self.tcp_lector.readline()
            if linea == "":                       # el servidor ha cerrado la conexión
                print("[BRIDGE] El servidor TCP ha cerrado la conexión")
                self.cerrar_tcp()
                # Se reconecta en el momento y reenvía esta misma trama (una sola vez)
                if reintentar and self.conectar_tcp():
                    return self.consultar_servidor(trama, reintentar=False)
                return "SIN_EVALUAR"
            respuesta = json.loads(linea)
        except (OSError, ValueError) as e:      # timeout, conexión rota o ACK ilegible
            print(f"[BRIDGE] Error con el servidor TCP ({e})")
            self.cerrar_tcp()
            return "SIN_EVALUAR"

        if respuesta.get("status") != "ACK":
            print(f"[BRIDGE] El servidor respondió {respuesta}")
            return "SIN_EVALUAR"
        return respuesta.get("server_status", "SIN_EVALUAR")

    # ------------------------------------------------------------------
    # Paso 4: difusión por MQTT
    # ------------------------------------------------------------------
    def conectar_mqtt(self):
        """Conecta con el bróker. paho atiende la red en su propio hilo (loop_start)."""
        self.proximo_intento_mqtt = time.time() + REINTENTO_MQTT
        try:
            cliente = crear_cliente_mqtt(f"bridge-{self.udp_port}")
            if hasattr(cliente, "reconnect_delay_set"):   # no existe en paho 1.3
                cliente.reconnect_delay_set(min_delay=1, max_delay=5)
            cliente.connect(HOST, self.mqtt_port)
            cliente.loop_start()
            self.mqtt = cliente
            print(f"[BRIDGE] Conectado al bróker MQTT {HOST}:{self.mqtt_port}")
            return True
        except OSError as e:
            print(f"[BRIDGE] Bróker MQTT no disponible ({e}); reintento en {REINTENTO_MQTT:.0f} s")
            self.mqtt = None
            return False

    def cerrar_mqtt(self):
        if self.mqtt is not None:
            self.mqtt.disconnect()
            self.mqtt.loop_stop()
            self.mqtt = None

    def publicar_mqtt(self, trama):
        """Publica la trama, ya con server_status, en planta1/celda1/robots/telemetria."""
        if self.mqtt is None:
            if time.time() < self.proximo_intento_mqtt or not self.conectar_mqtt():
                return
        info = self.mqtt.publish(TOPIC_TELEMETRIA, json.dumps(trama))
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            # paho reintenta la conexión solo; mientras tanto se avisa una vez y se sigue
            if not self.mqtt_caido:
                print(f"[BRIDGE] Bróker MQTT caído, no se publica (rc={info.rc})")
                self.mqtt_caido = True
        elif self.mqtt_caido:
            print("[BRIDGE] Bróker MQTT recuperado, se vuelve a publicar")
            self.mqtt_caido = False

    # ------------------------------------------------------------------
    # Paso 5: modelo de información OPC UA
    # ------------------------------------------------------------------
    def conectar_opcua(self):
        """Abre la sesión OPC UA y localiza las variables de Robot1."""
        self.proximo_intento_opcua = time.time() + REINTENTO_OPCUA
        url = f"opc.tcp://{HOST}:{self.opcua_port}/freeopcua/server/"
        cliente = OpcuaClient(url, timeout=2)
        try:
            cliente.connect()
            idx = cliente.get_namespace_index(NAMESPACE_URI)
            objects = cliente.nodes.objects
            nombres = list(TRAMA_A_OPCUA.values()) + ["Estado"]
            self.nodos_opcua = {n: objects.get_child([f"{idx}:Robot1", f"{idx}:{n}"]) for n in nombres}
            self.opcua = cliente
            print(f"[BRIDGE] Conectado al servidor OPC UA {url}")
            return True
        except Exception as e:
            print(f"[BRIDGE] Servidor OPC UA no disponible ({e}); reintento en {REINTENTO_OPCUA:.0f} s")
            self.cerrar_opcua(cliente)
            return False

    def cerrar_opcua(self, cliente=None):
        cliente = cliente or self.opcua
        if cliente is not None:
            try:
                cliente.disconnect()        # también para el hilo interno de asyncua.sync
            except Exception:
                pass
        self.opcua = None
        self.nodos_opcua = {}

    def escribir_opcua(self, trama):
        """Escribe posición, batería, temperatura y estado en las variables de Robot1."""
        if self.opcua is None:
            if time.time() < self.proximo_intento_opcua or not self.conectar_opcua():
                return
        try:
            for campo, variable in TRAMA_A_OPCUA.items():
                if campo in trama:
                    valor = ua.Variant(float(trama[campo]), ua.VariantType.Double)
                    self.nodos_opcua[variable].write_value(valor)
            estado = ua.Variant(str(trama["server_status"]), ua.VariantType.String)
            self.nodos_opcua["Estado"].write_value(estado)
        except Exception as e:                  # el servidor se ha caído a mitad
            print(f"[BRIDGE] Error escribiendo en OPC UA ({e})")
            self.cerrar_opcua()

    # ------------------------------------------------------------------
    # Bucle principal
    # ------------------------------------------------------------------
    def start_bridge(self):
        logging.getLogger("asyncua").setLevel(logging.ERROR)
        self.conectar_tcp()
        self.conectar_mqtt()
        self.conectar_opcua()

        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp_sock:
            udp_sock.bind((HOST, self.udp_port))
            udp_sock.settimeout(1.0)             # para que Ctrl+C funcione en Windows
            print(f"[BRIDGE] Escuchando UDP en {HOST}:{self.udp_port}")

            procesadas = 0
            try:
                while self.num_iter == 0 or procesadas < self.num_iter:
                    try:
                        datos, origen = udp_sock.recvfrom(4096)
                    except socket.timeout:
                        continue

                    try:
                        trama = json.loads(datos.decode("utf-8"))
                    except (UnicodeDecodeError, ValueError):
                        print(f"[BRIDGE] Datagrama no válido de {origen}, se descarta")
                        continue

                    # Paso 3: decisión de control
                    trama["server_status"] = self.consultar_servidor(trama)

                    # Pasos 4 y 5: difusión y modelo de información
                    self.publicar_mqtt(trama)
                    self.escribir_opcua(trama)

                    procesadas += 1
                    print(f"[BRIDGE] seq={trama.get('seq')} {trama.get('status')} "
                          f"bat={trama.get('battery')} temp={trama.get('temp_motor')} "
                          f"-> {trama['server_status']}")
            except KeyboardInterrupt:
                print("[BRIDGE] Detenido con Ctrl+C")
            finally:
                self.cerrar_tcp()
                self.cerrar_mqtt()
                self.cerrar_opcua()
                print(f"[BRIDGE] Terminado: {procesadas} tramas procesadas")


def main():
    parser = argparse.ArgumentParser(description="Pasarela de integración UDP-TCP-MQTT-OPC UA (EOII)")
    parser.add_argument("--udp-port", type=int, default=3000, help="Puerto UDP donde escucha al sensor")
    parser.add_argument("--tcp-port", type=int, default=5000, help="Puerto del servidor TCP de control")
    parser.add_argument("--mqtt-port", type=int, default=1883, help="Puerto del bróker MQTT")
    parser.add_argument("--opcua-port", type=int, default=4840, help="Puerto del servidor OPC UA")
    parser.add_argument("--num-iter", type=int, default=360, help="Tramas a procesar (0 = sin fin)")
    args = parser.parse_args()

    bridge = DataGatewayBridge(udp_port=args.udp_port, tcp_port=args.tcp_port,
                               num_iter=args.num_iter, mqtt_port=args.mqtt_port,
                               opcua_port=args.opcua_port)
    bridge.start_bridge()


if __name__ == "__main__":
    main()
