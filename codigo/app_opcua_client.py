import argparse
import logging
import random
import time

from asyncua import ua
from asyncua.sync import Client

HOST = "127.0.0.1"
NAMESPACE_URI = "urn:freeopcua:python:server"
VARIABLES_ROBOT = ("R1Pos_x", "R1Pos_y", "Bateria", "TempMotor", "Estado")


def cerrar_sin_sesion(client):
    """Para el hilo interno de la API síncrona cuando connect() ha fallado.

    Sin esto el programa no termina: asyncua.sync deja vivo su hilo de asyncio.
    """
    try:
        client.disconnect()
    except Exception:
        pass


def run_opcua_client(port=4840, num_iter=360, period=0.5):
    """Simula el sensor de temperatura ambiente y vigila el estado de Robot1.

    En cada ciclo: (1) escribe la temperatura ambiente en PlantaIndustrial.Temperatura,
    (2) lee las cinco variables de Robot1 y las muestra en una línea, (3) avisa si
    Robot1.Estado ha cambiado y marca las alarmas. Devuelve la lista de estados leídos.
    """
    logging.getLogger("asyncua").setLevel(logging.ERROR)
    url = f"opc.tcp://{HOST}:{port}/freeopcua/server/"
    estados = []

    client = Client(url, timeout=4)
    try:
        client.connect()
    except Exception as e:                 # servidor caído o puerto equivocado
        print(f"[OPCUA-CLI] No se puede conectar a {url} ({e})")
        cerrar_sin_sesion(client)
        return estados

    try:
        # El índice del namespace se pregunta al servidor: no se supone que vale 2
        idx = client.get_namespace_index(NAMESPACE_URI)
        objects = client.nodes.objects
        nodo_temp = objects.get_child([f"{idx}:PlantaIndustrial", f"{idx}:Temperatura"])
        nodos = {nombre: objects.get_child([f"{idx}:Robot1", f"{idx}:{nombre}"])
                 for nombre in VARIABLES_ROBOT}
        print(f"[OPCUA-CLI] Conectado a {url} (índice del namespace: {idx})")

        temp_ambiente = 22.0
        estado_anterior = None
        ciclo = 0
        while num_iter == 0 or ciclo < num_iter:
            ciclo += 1

            # (1) Temperatura ambiente simulada: paseo aleatorio entre 18 y 30 °C
            temp_ambiente = min(30.0, max(18.0, temp_ambiente + random.uniform(-0.3, 0.3)))
            nodo_temp.write_value(ua.Variant(round(temp_ambiente, 2), ua.VariantType.Double))

            # (2) Lectura de las cinco variables de Robot1
            v = {nombre: nodo.read_value() for nombre, nodo in nodos.items()}
            estado = v["Estado"]
            estados.append(estado)

            # (3) Cambio de estado y marca de alarma
            if estado_anterior is not None and estado != estado_anterior:
                print(f"[OPCUA-CLI] Robot1: {estado_anterior} -> {estado}")
            estado_anterior = estado
            marca = "  <-- ALARMA" if str(estado).startswith("ALARM_") else ""

            print(f"[OPCUA-CLI] ciclo={ciclo} amb={temp_ambiente:.2f} | "
                  f"pos=({v['R1Pos_x']:.2f}, {v['R1Pos_y']:.2f}) bat={v['Bateria']:.2f} "
                  f"temp_motor={v['TempMotor']:.1f} estado={estado}{marca}")
            time.sleep(period)
    except KeyboardInterrupt:
        print("[OPCUA-CLI] Detenido con Ctrl+C")
    finally:
        client.disconnect()
        print(f"[OPCUA-CLI] Sesión cerrada: {len(estados)} lecturas")
    return estados


def main():
    parser = argparse.ArgumentParser(description="Cliente OPC UA: temperatura ambiente y vigilancia de Robot1 (EOII)")
    parser.add_argument("--port", type=int, default=4840, help="Puerto del servidor OPC UA")
    parser.add_argument("--num-iter", type=int, default=360, help="Ciclos de 0.5 s (0 = sin fin)")
    args = parser.parse_args()
    run_opcua_client(port=args.port, num_iter=args.num_iter)


if __name__ == "__main__":
    main()
