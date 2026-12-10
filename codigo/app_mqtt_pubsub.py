import argparse
import json
import random
import time
import warnings

import paho.mqtt.client as mqtt

BROKER = "127.0.0.1"
TOPIC_BASE = "planta1/celda1/robots"
ALARMAS = ("ALARM_HIGH_TEMP", "ALARM_LOW_BATTERY")


def crear_cliente(client_id):
    """Crea un cliente de paho compatible con paho-mqtt 1.x y 2.x.

    En la versión 2.x hay que indicar qué API de callbacks se usa; en la 1.x ese
    parámetro no existe (CallbackAPIVersion no está definido).
    """
    try:
        with warnings.catch_warnings():          # paho 2.x avisa de que VERSION1 es antigua
            warnings.simplefilter("ignore", DeprecationWarning)
            return mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id=client_id)
    except AttributeError:
        return mqtt.Client(client_id=client_id)


def describir(topic, texto):
    """Línea del monitor para un mensaje y, si es una alarma, la línea [ALARMA]."""
    try:
        trama = json.loads(texto)
        if not isinstance(trama, dict):
            raise ValueError
    except ValueError:
        return f"[MQTT] {topic} (no es JSON): {texto}", None, None

    robot = trama.get("robot_id")
    seq = trama.get("seq")
    estado = trama.get("server_status")
    linea = (f"[MQTT] {topic} robot={robot} seq={seq} "
             f"temp={trama.get('temp_motor')} bat={trama.get('battery')} "
             f"server_status={estado}")

    alarma = None
    if estado == "ALARM_HIGH_TEMP":
        alarma = f"[ALARMA] {robot} seq={seq} ALARM_HIGH_TEMP temp_motor={trama.get('temp_motor')} °C"
    elif estado == "ALARM_LOW_BATTERY":
        alarma = f"[ALARMA] {robot} seq={seq} ALARM_LOW_BATTERY battery={trama.get('battery')} %"
    return linea, alarma, trama


def trama_sintetica(seq):
    """Trama de prueba con el formato del bridge (incluye server_status)."""
    temp = round(random.uniform(30.0, 44.0), 1)
    bat = round(random.uniform(10.0, 100.0), 1)
    if temp > 40.0:
        estado = "ALARM_HIGH_TEMP"
    elif bat < 20.0:
        estado = "ALARM_LOW_BATTERY"
    else:
        estado = "NORMAL"
    return {
        "robot_id": "ROBOT_AGV_01",
        "seq": seq,
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "pos_x": round(random.uniform(0, 20), 2),
        "pos_y": round(random.uniform(0, 10), 2),
        "battery": bat,
        "temp_motor": temp,
        "status": random.choice(["MOVING", "IDLE", "CHARGING"]),
        "server_status": estado,
    }


def run_mqtt_demo(broker=BROKER, port=1883, count=360, topic_base=TOPIC_BASE,
                  publicar=False, period=0.5):
    """Se suscribe a <topic_base>/+, espera 'count' mensajes y los devuelve en una lista.

    count = 0 -> sin fin (hasta Ctrl+C).
    publicar = True -> además publica tramas sintéticas en <topic_base>/telemetria
    cada 'period' segundos (modo both), en el mismo hilo.
    """
    recibidos = []
    estado = {"mensajes": 0, "alarmas": 0}

    def on_connect(client, userdata, flags, rc):
        if rc == 0:
            client.subscribe(f"{topic_base}/+")
            print(f"[MQTT] Conectado a {broker}:{port}, suscrito a {topic_base}/+")
        else:
            print(f"[MQTT] El bróker rechazó la conexión (rc={rc})")

    def on_message(client, userdata, msg):
        texto = msg.payload.decode("utf-8", errors="replace")
        linea, alarma, trama = describir(msg.topic, texto)
        print(linea)
        estado["mensajes"] += 1
        if alarma:
            print(alarma)
            estado["alarmas"] += 1
        recibidos.append({"topic": msg.topic, "payload": trama if trama is not None else texto})

    sub = crear_cliente(f"monitor-{random.randint(0, 99999)}")
    sub.on_connect = on_connect
    sub.on_message = on_message

    pub = None
    try:
        sub.connect(broker, port)
        if publicar:
            pub = crear_cliente(f"publicador-{random.randint(0, 99999)}")
            pub.connect(broker, port)
    except OSError as e:
        print(f"[MQTT] No se puede conectar al bróker {broker}:{port} ({e})")
        return recibidos

    seq = 0
    proxima_pub = time.time() + 0.5   # margen para que la suscripción esté activa
    try:
        while count == 0 or len(recibidos) < count:
            # Sin hilos: la red se atiende aquí y paho llama a on_message() dentro de loop()
            sub.loop(timeout=0.1)
            if pub is not None:
                pub.loop(timeout=0.01)
                if time.time() >= proxima_pub and (count == 0 or seq < count):
                    seq += 1
                    pub.publish(f"{topic_base}/telemetria", json.dumps(trama_sintetica(seq)))
                    proxima_pub = time.time() + period
    except KeyboardInterrupt:
        print("[MQTT] Detenido con Ctrl+C")
    finally:
        sub.disconnect()
        if pub is not None:
            pub.disconnect()

    print(f"[MQTT] Fin: {estado['mensajes']} mensajes recibidos, {estado['alarmas']} alarmas")
    return recibidos


def run_publisher(broker=BROKER, port=1883, count=360, topic_base=TOPIC_BASE, period=0.5):
    """Publicador de prueba: envía 'count' tramas sintéticas a <topic_base>/telemetria."""
    pub = crear_cliente(f"publicador-{random.randint(0, 99999)}")
    try:
        pub.connect(broker, port)
    except OSError as e:
        print(f"[MQTT] No se puede conectar al bróker {broker}:{port} ({e})")
        return 0

    topic = f"{topic_base}/telemetria"
    enviados = 0
    try:
        while count == 0 or enviados < count:
            trama = trama_sintetica(enviados + 1)
            pub.publish(topic, json.dumps(trama))
            enviados += 1
            print(f"[MQTT-PUB] {topic} seq={trama['seq']} server_status={trama['server_status']}")
            fin = time.time() + period
            while time.time() < fin:
                pub.loop(timeout=0.1)
    except KeyboardInterrupt:
        print("[MQTT-PUB] Detenido con Ctrl+C")
    finally:
        pub.disconnect()
    print(f"[MQTT-PUB] Fin: {enviados} mensajes publicados")
    return enviados


def main():
    parser = argparse.ArgumentParser(description="Publicador y suscriptor MQTT (EOII)")
    parser.add_argument("--port", type=int, default=1883, help="Puerto del bróker MQTT")
    parser.add_argument("--mode", choices=["sub", "pub", "both"], default="sub",
                        help="sub = monitor, pub = publicador de prueba, both = los dos")
    parser.add_argument("--topic-base", default=TOPIC_BASE, help="Raíz de la jerarquía de topics")
    parser.add_argument("--num-iter", type=int, default=360,
                        help="Mensajes a recibir o publicar (0 = sin fin)")
    args = parser.parse_args()

    if args.mode == "sub":
        run_mqtt_demo(BROKER, args.port, args.num_iter, args.topic_base)
    elif args.mode == "pub":
        run_publisher(BROKER, args.port, args.num_iter, args.topic_base)
    else:
        run_mqtt_demo(BROKER, args.port, args.num_iter, args.topic_base, publicar=True)


if __name__ == "__main__":
    main()
