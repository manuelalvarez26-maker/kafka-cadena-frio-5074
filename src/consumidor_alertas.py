import json
import os
from kafka import KafkaConsumer

# 1. Constantes de configuración del consumidor y reglas de negocio
TOPIC = "telemetria-frio"
GROUP_ID = "grupo-alertas-frio"
UMBRAL_CRITICO = -18.0
RUTA_LOG = os.path.join("evidencias", "alertas_detectadas.log")

# Garantizamos que exista el directorio de evidencias antes de abrir el fichero
os.makedirs("evidencias", exist_ok=True)

# 2. Inicialización del cliente KafkaConsumer con semántica at-least-once
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="localhost:9092",
    group_id=GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)

print(f"Consumidor iniciado | Topic: '{TOPIC}' | Grupo: '{GROUP_ID}'")
print("Esperando mensajes de telemetría (Pulsa Ctrl+C para detener)...\n")

# 3. Bucle continuo de lectura, filtrado de alertas y confirmación manual de offsets
try:
    with open(RUTA_LOG, mode="a", encoding="utf-8", buffering=1) as log_file:
        for mensaje in consumer:
            datos = mensaje.value
            vehiculo = datos.get("vehiculo", mensaje.key)
            temp_c = datos.get("temp_c")
            particion = mensaje.partition
            offset = mensaje.offset

            # Trazabilidad en consola de cada lectura recibida
            print(
                f"[Partición: {particion} | Offset: {offset:>3}] "
                f"Vehículo: {vehiculo} | Temp: {temp_c:>5.1f} °C"
            )

            # Evaluación de rotura de cadena de frío (> -18.0 °C)
            if temp_c is not None and temp_c > UMBRAL_CRITICO:
                aviso = (
                    f"ALERTA CRÍTICA | Partición: {particion} | Offset: {offset} | "
                    f"Vehículo: {vehiculo} | Temp: {temp_c} °C | "
                    f"GPS: ({datos.get('lat')}, {datos.get('lon')}) | "
                    f"Timestamp: {datos.get('timestamp_iso')}"
                )
                print(f"  >>> {aviso} <<<")

                # Escritura persistente inmediata en disco
                log_file.write(aviso + "\n")
                log_file.flush()

            # Confirmación manual del offset tras procesar y guardar el evento
            consumer.commit()

except KeyboardInterrupt:
    print("\nDetención manual recibida (Ctrl+C). Cerrando consumidor...")
finally:
    consumer.close()
    print("Consumidor cerrado correctamente.")