#!/usr/bin/env bash
# Prueba de carga del productor (basada en prueba-carga.sh del curso, adaptada a 3 brokers).
#
# Compara dos configuraciones del productor con acks=all sobre un tópico de 3 particiones y
# 3 réplicas (como los de TecnoMarket):
#   A) batch.size=16 KB, linger.ms=0   -> envía cada mensaje apenas llega (menor latencia)
#   B) batch.size=64 KB, linger.ms=20  -> espera hasta 20 ms para agrupar (mayor throughput)
# Sirve para justificar con números el linger.ms y batch.size de los productores.
#
# Uso:  bash scripts/prueba-carga.sh
# El tópico de prueba se puede borrar al terminar:
#   DELETE /api/kafka/topics/tecnomarket.carga   (o la línea comentada al final)
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

BOOTSTRAP="kafka1:29092,kafka2:29092,kafka3:29092"
TOPIC="tecnomarket.carga"

kafka() {
  docker compose exec -T kafka1 "$@"
}

echo "Verificando conexión con Kafka..."
kafka kafka-topics --bootstrap-server "$BOOTSTRAP" --list

echo "Creando tópico para pruebas de carga (3 particiones, 3 réplicas)..."
kafka kafka-topics --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
  --topic "$TOPIC" --partitions 3 --replication-factor 3

echo "Configurando retención de 24 horas..."
kafka kafka-configs --bootstrap-server "$BOOTSTRAP" --entity-type topics --entity-name "$TOPIC" \
  --alter --add-config "retention.ms=86400000,cleanup.policy=delete,min.insync.replicas=2"

prueba() {
  local titulo="$1" batch="$2" linger="$3"
  echo ""
  echo "========================================"
  echo "$titulo (batch.size=$batch, linger.ms=$linger)"
  echo "========================================"
  kafka kafka-producer-perf-test \
    --topic "$TOPIC" \
    --num-records 5000 \
    --record-size 200 \
    --throughput 1000 \
    --producer-props \
    bootstrap.servers="$BOOTSTRAP" \
    acks=all \
    batch.size="$batch" \
    linger.ms="$linger" \
    buffer.memory=33554432
}

prueba "PRUEBA A - Configuración base" 16384 0
prueba "PRUEBA B - Configuración alternativa" 65536 20

echo ""
echo "========================================"
echo "PRUEBAS FINALIZADAS"
echo "Comparar 'records/sec' (throughput) y 'avg latency' / 'max latency'."
echo "Revisar en Kafka UI: Topics > $TOPIC > Messages / Statistics"
echo "========================================"

# Para borrar el tópico de prueba:
# kafka kafka-topics --bootstrap-server "$BOOTSTRAP" --delete --topic "$TOPIC"
