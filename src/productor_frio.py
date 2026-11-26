import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

# Configuración del productor con máxima fiabilidad (acks="all")
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    acks="all",
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

TOPIC = "telemetria-frio"
VEHICULOS = ["CAM-01", "CAM-02", "CAM-03", "CAM-04"]
TOTAL_EVENTOS = 60

# Coordenadas base en torno a Sevilla (FríoSur Logística)
COORDENADAS_BASE = {
    "CAM-01": (37.3891, -5.9845),
    "CAM-02": (37.4100, -6.0020),
    "CAM-03": (37.3650, -5.9510),
    "CAM-04": (37.3980, -5.9200),
}

# Seleccionamos 8 índices aleatorios (entre 6 y 10) para inyectar anomalías térmicas
NUM_ANOMALIAS_OBJETIVO = 8
indices_anomalos = set(random.sample(range(TOTAL_EVENTOS), NUM_ANOMALIAS_OBJETIVO))
anomalias_emitidas = 0

print(f"Iniciando transmisión de telemetría hacia '{TOPIC}' ({TOTAL_EVENTOS} eventos)...\n")

try:
    for i in range(TOTAL_EVENTOS):
        # Rotamos entre los 4 vehículos de la flota
        vehiculo = VEHICULOS[i % len(VEHICULOS)]
        lat_base, lon_base = COORDENADAS_BASE[vehiculo]

        # Simulamos leve desplazamiento GPS
        lat = round(lat_base + random.uniform(-0.015, 0.015), 4)
        lon = round(lon_base + random.uniform(-0.015, 0.015), 4)

        # Inyección controlada de anomalía (> -18.0 °C) vs temperatura normal
        if i in indices_anomalos:
            temp_c = round(random.uniform(-17.5, -14.0), 1)
            anomalias_emitidas += 1
            etiqueta = " [ANOMALÍA]"
        else:
            temp_c = round(random.uniform(-22.0, -18.5), 1)
            etiqueta = ""

        evento = {
            "vehiculo": vehiculo,
            "temp_c": temp_c,
            "lat": lat,
            "lon": lon,
            "timestamp_iso": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }

        # Envío particionado por clave 'vehiculo' y espera de metadatos de confirmación
        future = producer.send(TOPIC, key=vehiculo, value=evento)
        record_metadata = future.get(timeout=10)

        print(
            f"[{i+1:02d}/{TOTAL_EVENTOS}] Vehículo: {vehiculo} | "
            f"Temp: {temp_c:>5.1f} °C{etiqueta:<11} | "
            f"Partición: {record_metadata.partition} | "
            f"Offset: {record_metadata.offset}"
        )

        time.sleep(0.5)

finally:
    producer.flush()
    producer.close()

print("\n" + "=" * 55)
print(f"Transmisión finalizada. Total eventos enviados: {TOTAL_EVENTOS}")
print(f"Total anomalías térmicas emitidas (> -18.0 °C): {anomalias_emitidas}")
print("=" * 55)