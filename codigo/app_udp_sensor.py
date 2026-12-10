import argparse
import json
import socket
import time
from datetime import datetime
import random

HOST = "127.0.0.1"

VELOCIDAD = 0.25
LARGO_NAVE = 20.0
ANCHO_NAVE = 10.O

CONSUMO_MOVING = 0.5
CONSUMO_IDLE = 0.05
CARGA_POR_CICLO = 2.0
BATERIA_INICIO_CARGA = 15.0
BATERIA_FIN_CARGA = 95.0
PROB_PARADA = 0.05
MAX_BATERIA = 100.0
MIN_BATERIA = 0.0

TEMP_OBJETIVO_MOVING = 37.0
TEMP_OBJETIVO_REPOSO = 30.0
TEMP_INERCIA = 0.15
TEMP_RUIDO = 0.4
PROB_SOBRECARGA = 0.03
PICO_SOBRECARGA = 6.0

class AGVSimulator:
    def __init__(self):
        self.seq = 0
        self.pos_x = 0.0
        self.pos_y = 0.0
        self.battery = 100.0
        self.temp_motor = 30.0
        self.status = "MOVING"
        self.direccion = 1
        self.ciclos_idle = 0

    def trama(self):
        return {
            "robot_id" : "ROBOT_AGV_01",
            "seq": self.seq,
            "timestamp": datetime.now().isoformat(timespec="seconds"),
            "pos_x": self.pos_x,
            "pos_y": self.pos_y,
            "battery": self.battery,
            "temp_motor": round(self.temp_motor, 1),
            "status": self.status,
        }
    
    def mover(self):
        if self.status == "MOVING":
            self.pos_x = self.pos_x + VELOCIDAD * self.direccion
            if self.pos_x >= LARGO_NAVE:
                self.pos_x = LARGO_NAVE
                self.direccion = -1
                self.pos_y = (self.pos_y + 1.0) % ANCHO_NAVE
            elif self.pos_x <= 0:
                self.pos_x = 0.0
                self.direccion = 1
                self.pos_y = (self.pos_y + 1.0) % ANCHO_NAVE
    
    def actualizar_estado(self):
        
        if self.status == "CHARGING":
            if self.battery >= BATERIA_FIN_CARGA:
                self.status = "MOVING"      
        elif self.battery < BATERIA_INICIO_CARGA:   
            self.status = "CHARGING"      
        elif self.status == "IDLE":
            self.ciclos_idle -= 1
            if self.ciclos_idle <= 0:       
                self.status = "MOVING"
        elif random.random() < PROB_PARADA:  
            self.status = "IDLE"             
            self.ciclos_idle = random.randint(4, 10)  

    def actualizar_bateria(self):
        
        if self.status == "MOVING":
            self.battery -= CONSUMO_MOVING
        elif self.status == "IDLE":
            self.battery -= CONSUMO_IDLE     
        elif self.status == "CHARGING":
            self.battery += CARGA_POR_CICLO
        self.battery = round(max(MIN_BATERIA, min(MAX_BATERIA, self.battery)), 2)

    def actualizar_temperatura(self):
        if self.status == "MOVING":
            objetivo = TEMP_OBJETIVO_MOVING
        else:
            objetivo = TEMP_OBJETIVO_REPOSO
        self.temp_motor += TEMP_INERCIA * (objetivo -self.temp_motor)
        self.temp_motor += random.gauss(0, TEMP_RUIDO)
        if self.status == "MOVING" and random.random() < PROB_SOBRECARGA:
            self.temp_motor += PICO_SOBRECARGA

    def step(self):
        self.seq += 1
        self.actualizar_estado()
        self.mover()
        self.actualizar_bateria()
        self.actualizar_temperatura()
        return self.trama()


def run_udp_sensor(port=3000, iterations=360, scada_port=0, period=0.5):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        agv = AGVSimulator()
        enviadas = 0
        while iterations == 0 or enviadas < iterations:
            trama = agv.step()
            datos = json.dumps(trama).encode("utf-8")
            sock.sendto(datos, (HOST,port))
            if scada_port != 0:
                sock.sendto(datos,(HOST, scada_port))
            print("Enviada trama seq = ", trama["seq"], "x =", trama["pos_x"], "bat =",trama["battery"], trama["status"], "temp =", trama["temp_motor"])
            enviadas += 1
            time.sleep(period)
        print("Sensor terminado:", enviadas, "tramas enviadas")

def main():
    parser = argparse.ArgumentParser(description="Sensor UDP simulado del AGV (EOII)")
    parser.add_argument("--port", type=int, default=3000, help="Puerto UDP de destino")
    parser.add_argument("--scada-port", type=int, default=0, help="Puerto UDP para la copia a Ignition (0 = no enviar)")
    parser.add_argument("--num-iter", type=int, default=360, help="Numero de tramas a enviar (0 = sin fin)")
    parser.add_argument("--period", type=float, default=0.5, help="Segundos entre envios")
        
    
    args = parser.parse_args()
    try:
        run_udp_sensor(port = args.port, iterations=args.num_iter,scada_port= args.scada_port,period=args.period) 
    except KeyboardInterrupt:
        print("Sensor detenido con Ctrl+C")


if __name__ == "__main__":
    main()
