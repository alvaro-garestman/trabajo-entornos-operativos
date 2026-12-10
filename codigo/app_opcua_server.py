import argparse
import logging
import time

from asyncua import ua
from asyncua.sync import Server

HOST = "127.0.0.1"
NAMESPACE_URI = "urn:freeopcua:python:server"


def crear_espacio_direcciones(server):
    """Crea los objetos y variables de la figura 7, todas escribibles.

    Devuelve un diccionario nombre -> nodo para poder mostrarlos por consola.
    """
    idx = server.register_namespace(NAMESPACE_URI)
    objects = server.nodes.objects

    planta = objects.add_object(idx, "PlantaIndustrial")
    robot = objects.add_object(idx, "Robot1")

    nodos = {
        "Temperatura": planta.add_variable(idx, "Temperatura", 20.0, varianttype=ua.VariantType.Double),
        "R1Pos_x": robot.add_variable(idx, "R1Pos_x", 0.0, varianttype=ua.VariantType.Double),
        "R1Pos_y": robot.add_variable(idx, "R1Pos_y", 0.0, varianttype=ua.VariantType.Double),
        "Bateria": robot.add_variable(idx, "Bateria", 100.0, varianttype=ua.VariantType.Double),
        "TempMotor": robot.add_variable(idx, "TempMotor", 0.0, varianttype=ua.VariantType.Double),
        "Estado": robot.add_variable(idx, "Estado", "SIN_DATOS", varianttype=ua.VariantType.String),
    }
    # Sin set_writable() ni el bridge ni el cliente podrían escribir
    for nodo in nodos.values():
        nodo.set_writable()
    return idx, nodos


def leer_estado(nodos):
    return {nombre: nodo.read_value() for nombre, nodo in nodos.items()}


def describir(valores):
    return (f"Robot1: pos=({valores['R1Pos_x']:.2f}, {valores['R1Pos_y']:.2f}) "
            f"bat={valores['Bateria']:.2f} temp_motor={valores['TempMotor']:.1f} "
            f"estado={valores['Estado']} | Planta: temp_ambiente={valores['Temperatura']:.1f}")


def run_opcua_server(port=4840, runtime_sec=0):
    """Mantiene el servidor OPC UA activo runtime_sec segundos (0 = hasta Ctrl+C)."""
    logging.getLogger("asyncua").setLevel(logging.ERROR)   # sin los avisos internos de asyncua

    server = Server()
    endpoint = f"opc.tcp://{HOST}:{port}/freeopcua/server/"
    server.set_endpoint(endpoint)
    server.set_server_name("Servidor OPC UA de la celda (EOII)")
    # Sin seguridad: así Ignition se conecta con la política "None"
    server.set_security_policy([ua.SecurityPolicyType.NoSecurity])

    idx, nodos = crear_espacio_direcciones(server)
    server.start()
    print(f"[OPCUA] Servidor en {endpoint} (namespace {NAMESPACE_URI}, índice {idx})")

    inicio = time.time()
    anterior = None
    try:
        while runtime_sec == 0 or time.time() - inicio < runtime_sec:
            # Se muestra el estado de la celda cada vez que alguien escribe algo nuevo
            valores = leer_estado(nodos)
            if valores != anterior:
                print(f"[OPCUA] {describir(valores)}")
                anterior = valores
            time.sleep(0.2)
    except KeyboardInterrupt:
        print("[OPCUA] Detenido con Ctrl+C")
    finally:
        server.stop()
        print("[OPCUA] Servidor parado")


def main():
    parser = argparse.ArgumentParser(description="Servidor OPC UA de la celda (EOII)")
    parser.add_argument("--port", type=int, default=4840, help="Puerto del servidor OPC UA")
    parser.add_argument("--runtime", type=int, default=0,
                        help="Segundos que se mantiene activo (0 = hasta Ctrl+C)")
    args = parser.parse_args()
    run_opcua_server(port=args.port, runtime_sec=args.runtime)


if __name__ == "__main__":
    main()
