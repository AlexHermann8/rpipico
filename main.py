# (C) Copyright Peter Hinch 2017-2019.
# Released under the MIT licence.

# This demo publishes to topic "result" and also subscribes to that topic.
# This demonstrates bidirectional TLS communication.
# You can also run the following on a PC to verify:
# mosquitto_sub -h test.mosquitto.org -t result
# To get mosquitto_sub to use a secure connection use this, offered by @gmrza:
# mosquitto_sub -h <my local mosquitto server> -t result -u <username> -P <password> -p 8883

# Public brokers https://github.com/mqtt/mqtt.github.io/wiki/public_brokers

# red LED: ON == WiFi fail
# green LED heartbeat: demonstrates scheduler is running.

from mqtt_as import MQTTClient
from mqtt_local import config
import uasyncio as asyncio
import dht, machine
import ubinascii
import ujson as json  # Importamos para el JSON
import os

# Obtención del ID único del dispositivo
id_disp = ubinascii.hexlify(machine.unique_id()).decode()
print("ID de dispositivo: {}".format(id_disp))

# Definición de Tópicos basados en el ID
TOPIC_ESTADO = id_disp
TOPIC_SETPOINT = "{}/setpoint".format(id_disp)
TOPIC_PERIODO  = "{}/periodo".format(id_disp)
TOPIC_DESTELLO = "{}/destello".format(id_disp)
TOPIC_MODO     = "{}/modo".format(id_disp)
TOPIC_RELE     = "{}/rele".format(id_disp)

# Variables de estado globales
setpoint = 25.0
periodo = 10
modo = 1  # 1: Auto, 0: Manual
rele_estado = 1 # 0: Encendido, 1: Apagado (inverso para el relé)

def guardar_configuracion():
    config_data = {
        "setpoint": setpoint,
        "periodo": periodo,
        "modo": modo,
        "rele_estado": rele_estado
    }
    with open('config.json', 'w') as f:
        json.dump(config_data, f)
    print("Configuración guardada en config.json")

def cargar_configuracion():
    global setpoint, periodo, modo, rele_estado
    if 'config.json' in os.listdir():
        with open('config.json', 'r') as f:
            config_data = json.load(f)
            setpoint = config_data.get("setpoint", setpoint)
            periodo = config_data.get("periodo", periodo)
            modo = config_data.get("modo", modo)
            rele_estado = config_data.get("rele_estado", rele_estado)
        print("Configuración cargada desde config.json")
    else:
        print("No se encontró config.json, usando valores por defecto")

# Cargar configuración al iniciar
cargar_configuracion()

#Configuracion del sensor DHT22 y el relé
sensor = dht.DHT22(machine.Pin(15))

# Configuramos el pin del relé
rele = machine.Pin(16, machine.Pin.OUT, value=rele_estado)

async def destello_led():
    # En la Pico W, el pin se identifica como "LED"
    led = machine.Pin("LED", machine.Pin.OUT)
    print("Ejecutando destello...")
    for _ in range(15): # Hará 15 ciclos (aprox 3 segundos)
        led.value(1)
        await asyncio.sleep_ms(100)
        led.value(0)
        await asyncio.sleep_ms(100)
    print("Fin destello.")

async def messages(client):  # Respond to incoming messages
    global setpoint, periodo, modo, rele_estado
    async for topic, msg, retained in client.queue:

        t = topic.decode()
        m = msg.decode().strip()
        print(f'MQTT -> Topic: {t}, Valor: {m}')

        # Validación de SETPOINT (Float)
        if t == TOPIC_SETPOINT:
            try:
                nuevo_val = float(m)
                setpoint = nuevo_val
                guardar_configuracion()
                print(f"Setpoint validado: {setpoint}")
                if modo == 1: # Si estamos en auto, re-evaluamos inmediatamente
                    sensor.measure() 
                    rele.value(0 if sensor.temperature() > setpoint else 1)
            except ValueError:
                print("Error: Setpoint debe ser un número decimal.")

        # Validación de PERIODO (Int positivo)
        elif t == TOPIC_PERIODO:
            try:
                nuevo_val = int(m)
                if nuevo_val > 0: # El periodo no puede ser 0 o negativo
                    periodo = nuevo_val
                    guardar_configuracion()
                    print(f"Periodo validado: {periodo}")
                else:
                    print("Error: Periodo debe ser mayor a 0.")
            except ValueError:
                print("Error: Periodo debe ser un número entero.")

        # Validación de MODO (0 o 1)
        elif t == TOPIC_MODO:
            try:
                nuevo_val = int(m)
                if nuevo_val in (0, 1):
                    modo = nuevo_val
                    guardar_configuracion()
                    print(f"Modo validado: {modo} ({'Manual' if modo == 0 else 'Automático'})")
                    if modo == 1: # Si estamos en auto, re-evaluamos inmediatamente
                        sensor.measure() 
                        rele.value(0 if sensor.temperature() > setpoint else 1)
                else:
                    print("Error: Modo debe ser 0 (Manual) o 1 (Auto).")
            except ValueError:
                print("Error: Modo inválido.")

        # Validación de RELE (0 o 1)
        elif t == TOPIC_RELE:
            if modo == 0: # Solo si estamos en manual
                try:
                    nuevo_val = int(m)
                    if nuevo_val in (0, 1):
                        rele_estado = nuevo_val
                        rele.value(rele_estado)
                        guardar_configuracion()
                        print(f"Relé manual validado: {rele_estado} ({'Encendido' if rele_estado == 0 else 'Apagado'})")
                    else:
                        print("Error: Relé debe ser 0 o 1.")
                except ValueError:
                    print("Error: Valor de relé no numérico.")
            else:
                print("Comando relé ignorado: Modo Automático activo.")

        # Validación de DESTELLO
        elif t == TOPIC_DESTELLO:
            if m == "destello":
                asyncio.create_task(destello_led())
                print("Comando 'destello' procesado en segundo plano")
            else:
                print("Error: Comando destello no reconocido.")
        

#Up se encarga de suscribirse a los topics cada vez que se restablece la conexión con el broker, lo que es necesario en caso de que se pierda la conexión y luego se vuelva a establecer.
async def up(client):  # Respond to connectivity being (re)established
    while True:
        await client.up.wait()  # Wait on an Event
        client.up.clear()
        # Suscripción a todos los tópicos
        await client.subscribe(TOPIC_SETPOINT, 1)
        await client.subscribe(TOPIC_PERIODO, 1)
        await client.subscribe(TOPIC_DESTELLO, 1)
        await client.subscribe(TOPIC_MODO, 1)
        await client.subscribe(TOPIC_RELE, 1)
        print("Suscrito a tópicos del dispositivo:", id_disp)

async def main(client):
    try:
        await client.connect()
        # Lanzamos las tareas de fondo
        for coroutine in (up, messages):
            asyncio.create_task(coroutine(client))
        
        while True:
            try:
                sensor.measure()
                t = sensor.temperature()
                h = sensor.humidity()
                
                if modo == 1:  # Modo Automático
                    # Si la temperatura supera el setpoint, encendemos (0)
                    nuevo_estado = 0 if t > setpoint else 1
                    if nuevo_estado != rele.value(): # Solo actuamos si hay cambio
                        rele.value(nuevo_estado)
                        rele_estado = nuevo_estado
                        print(f"Auto-Control: Relé {'Encendido' if rele_estado == 0 else 'Apagado'}")

                # Creamos el diccionario para el JSON
                valores = {
                    "temperatura": t,
                    "humedad": h,
                    "setpoint": setpoint,
                    "periodo": periodo,
                    "modo": 'Auto' if modo == 1 else 'Manual'
                }
                
                # Convertimos a string JSON y publicamos
                mensaje_json = json.dumps(valores)
                await client.publish(TOPIC_ESTADO, mensaje_json, qos=1)
                
                print("Publicado en {}: {}".format(TOPIC_ESTADO, mensaje_json))

            except OSError:
                print("Error leyendo sensor DHT22")

            # Esperamos el tiempo definido en 'periodo'
            await asyncio.sleep(periodo)
            
    except asyncio.CancelledError:
        pass

# Define configuration
config["queue_len"] = 3
config['ssl'] = True
config['client_id'] = id_disp # Usamos el ID real del chip

# Set up client
MQTTClient.DEBUG = True  # Optional
client = MQTTClient(config)

try:
    asyncio.run(main(client))
except KeyboardInterrupt:
    print("Programa detenido")
finally:
    client.close()
    asyncio.new_event_loop()