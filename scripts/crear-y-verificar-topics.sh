#!/usr/bin/env bash
# Crea y verifica los tópicos de TecnoMarket con la CLI de Kafka (alternativa al microservicio).
# Basado en crear-y-verificar-topics.sh del curso, adaptado al clúster de 3 brokers.
#
# Uso (desde cualquier carpeta):  bash scripts/crear-y-verificar-topics.sh
#
# Si el tópico ya existe, "--if-not-exists" no lo modifica; por eso después se aplica la
# configuración con kafka-configs --alter (lo mismo que hace el endpoint PATCH /config).
# Los valores deben coincidir con el bloque tecnomarket.kafka del application.yml.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

BOOTSTRAP="kafka1:29092,kafka2:29092,kafka3:29092"
REPLICAS=3
MIN_ISR=2
DLT_RETENCION=1209600000   # 14 días

# nombre:particiones:retención(ms)
TOPICOS=(
  "tecnomarket.pedidos.eventos:3:604800000"      # 7 días
  "tecnomarket.inventario.eventos:3:86400000"    # 24 horas
)

kafka() {
  docker compose exec -T kafka1 "$@"
}

echo "Levantando el clúster (si no está arriba)..."
docker compose up -d

echo "Esperando a que los 3 brokers respondan..."
for i in $(seq 1 30); do
  if kafka kafka-broker-api-versions --bootstrap-server "$BOOTSTRAP" 2>/dev/null | grep -c "id:" | grep -q 3; then
    break
  fi
  sleep 2
done

crear() {
  local topico="$1" particiones="$2" retencion="$3"
  echo ""
  echo "=== $topico ==="
  kafka kafka-topics --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$topico" --partitions "$particiones" --replication-factor "$REPLICAS"
  kafka kafka-configs --bootstrap-server "$BOOTSTRAP" --entity-type topics --entity-name "$topico" \
    --alter --add-config "retention.ms=$retencion,cleanup.policy=delete,min.insync.replicas=$MIN_ISR"
  # Leader, réplicas e ISR de cada partición
  kafka kafka-topics --bootstrap-server "$BOOTSTRAP" --describe --topic "$topico"
  kafka kafka-configs --bootstrap-server "$BOOTSTRAP" --entity-type topics --entity-name "$topico" --describe
}

for spec in "${TOPICOS[@]}"; do
  IFS=: read -r topico particiones retencion <<< "$spec"
  crear "$topico" "$particiones" "$retencion"
  # El DLT con las MISMAS particiones que su tópico (el error handler publica en la misma partición)
  crear "$topico.DLT" "$particiones" "$DLT_RETENCION"
done

echo ""
echo "Tópicos del clúster:"
kafka kafka-topics --bootstrap-server "$BOOTSTRAP" --list
