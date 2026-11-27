# FríoSur Logística S.L. — Monitorización de Cadena de Frío en Tiempo Real (Apache Kafka 4.0)

Arquitectura orientada a eventos sobre **Apache Kafka 4.0 (KRaft)** diseñada para sustituir la ingesta batch heredada de ficheros CSV en HDFS, erradicando el *Small Files Problem* y reduciendo el tiempo de detección de roturas de cadena de frío (`> -18.0 °C`) de horas a milisegundos.

---

## Estructura del Repositorio

```text
kafka-cadena-frio-5074/
├── docker-compose.yml                # Clúster Kafka 4.0 (KRaft), HDFS, Spark y bases de datos
├── requirements.txt                  # Dependencias Python (kafka-python-ng)
├── README.md                         # Guía de despliegue y análisis arquitectónico
├── src/
│   ├── productor_frio.py             # Simulador IoT de flota particionado por clave (vehiculo)
│   └── consumidor_alertas.py         # Consumidor en grupo con commit manual (at-least-once)
└── evidencias/
    ├── E1_topic_describe.png         # Metadatos y 3 particiones del topic telemetria-frio
    ├── E2_productor_salida.txt       # Trazabilidad de envíos, afinidad de clave y anomalías
    ├── E3A_group_antes_fallo.txt     # Reparto inicial de particiones entre 2 consumidores
    ├── E3B_group_despues_fallo.txt   # Reequilibrio automático tras caída y LAG = 0
    └── alertas_detectadas.log        # Registro persistente de excursiones térmicas (> -18.0 °C)
```

---

## Guía de Reproducción del Entorno

### 1. Requisitos previos y dependencias
* Docker Desktop activo y Python 3.10 o superior.
* Instalar el cliente de Kafka:
  ```bash
  pip install -r requirements.txt
  ```

### 2. Despliegue del clúster Kafka 4.0 y creación del Topic
```bash
# Levantar el servicio de Kafka en modo combinado KRaft
docker compose up -d kafka

# Crear el topic con 3 particiones y factor de replicación 1
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --topic telemetria-frio --partitions 3 --replication-factor 1
```

### 3. Ejecución del pipeline y prueba de resiliencia
1. **Arrancar dos instancias del consumidor** (en dos terminales distintas) dentro del grupo `grupo-alertas-frio`:
   ```bash
   python src/consumidor_alertas.py
   ```
2. **Inspeccionar el reparto de particiones** en una tercera terminal:
   ```bash
   docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh \
     --bootstrap-server localhost:9092 \
     --describe --group grupo-alertas-frio
   ```
3. **Ejecutar el productor de telemetría** (60 eventos, 4 camiones, pausa de 0.5 s):
   ```bash
   python src/productor_frio.py
   ```
   *(Opcional para prueba de reequilibrio: detener uno de los consumidores con `Ctrl + C` hacia la mitad de la emisión y verificar que el superviviente asume las 3 particiones con `LAG = 0`).*

---

## Análisis Arquitectónico (Fase 4)

### 1. HDFS frente a Kafka: Solución al *Small Files Problem*
El *NameNode* de HDFS mantiene en memoria RAM todo el árbol de directorios y los metadatos de cada fichero y bloque (~150 bytes por objeto). Cuando los camiones volcaban miles de CSV diminutos por minuto directamente a HDFS, la memoria del *NameNode* se saturaba gestionando metadatos en lugar de datos útiles, degradando todo el clúster.

Apache Kafka 4.0 elimina este cuello de botella desacoplando la ingesta mediante un **registro de eventos secuencial e inmutable (*append-only commit log*)**:
* **Concatenación en segmentos grandes:** En lugar de crear un fichero por lectura o por camión, cada una de las 3 particiones escribe secuencialmente todos los mensajes al final de grandes archivos de segmento en disco (por defecto de hasta 1 GB).
* **Compactación hacia HDFS:** En una arquitectura completa, un segundo grupo de consumidores independiente (como Spark Structured Streaming o Kafka Connect) lee el flujo de Kafka en micro-lotes y vuelca los datos acumulados hacia HDFS en **bloques grandes y columnares (Parquet/ORC)**, reduciendo miles de escrituras minúsculas a unos pocos ficheros óptimos por jornada.

### 2. Claves y paralelismo: Orden cronológico y límite de escalado
* **Eliminación del parámetro `key` en el productor:** Si no pasamos `key=vehiculo`, el particionador por defecto de Kafka reparte los mensajes entre las 3 particiones siguiendo una estrategia *round-robin* (o *sticky partitioning* por lotes). Dado que **Kafka solo garantiza el orden estricto de los mensajes dentro de una misma partición**, las lecturas de un mismo camión acabarían dispersas en particiones distintas y serían procesadas en paralelo a distinto ritmo por los consumidores, rompiendo la secuencia cronológica necesaria para analizar la evolución térmica de la carga.
* **Conexión de una 4.ª instancia en `grupo-alertas-frio`:** En Apache Kafka, la **partición es la unidad máxima de paralelismo dentro de un mismo *Consumer Group*** (una partición solo puede ser asignada a un consumidor activo del grupo a la vez). Al contar el topic `telemetria-frio` con **3 particiones**, tres consumidores se repartirán 1 partición cada uno y la **4.ª instancia quedará inactiva en reserva (*standby / idle*)** sin recibir mensajes, actuando únicamente como nodo de respaldo (*failover*) listo para asumir una partición si alguna de las tres instancias principales cae.

### 3. Puente hacia Apache Spark: Coexistencia de *Listeners* en Docker
Para que un contenedor de Apache Spark Structured Streaming ubicado en la misma red interna de Docker (`devbox-net`) lea de `telemetria-frio` mientras nuestros scripts locales en Python siguen conectando desde la máquina anfitriona (`localhost`), es necesario configurar **dos *listeners* diferenciados** en `KAFKA_ADVERTISED_LISTENERS` dentro de `docker-compose.yml`:

```yaml
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT'
KAFKA_LISTENERS: 'CONTROLLER://:29093,PLAINTEXT://:19092,PLAINTEXT_HOST://:9092'
KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT_HOST://localhost:9092,PLAINTEXT://kafka:19092'
KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
```

*(Nota: En el `docker-compose.yml` actual del proyecto ya se ha dejado preconfigurada esta doble exposición).* Con esta configuración, los clientes externos (nuestros scripts Python en el host) reciben la dirección anunciada `localhost:9092`, mientras que los contenedores internos de Docker (como `spark-master`/`spark-worker`) se conectan mediante el DNS interno de Docker a `kafka:19092`, evitando que Spark intente conectarse erróneamente a su propio `localhost` interno.
