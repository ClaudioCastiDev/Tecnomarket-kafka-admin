#!/usr/bin/env bash
# Inspecciona los consumer groups con la CLI de Kafka: miembros, offsets confirmados y lag.
# (Lo mismo que GET /api/kafka/consumer-groups/{id}, pero desde la terminal de la EC2.)
#
# Uso:
#   bash scripts/consumer-groups.sh                  lista los grupos y describe todos
#   bash scripts/consumer-groups.sh pedidos-estado   describe solo ese grupo
#   bash scripts/consumer-groups.sh pedidos-estado --members   consumidores y particiones asignadas
#
# Columnas de --describe:
#   CURRENT-OFFSET  último offset confirmado por el grupo
#   LOG-END-OFFSET  offset del próximo mensaje que se escribirá
#   LAG             mensajes pendientes (LOG-END - CURRENT). Si crece sin parar, los consumidores
#                   no dan abasto o están detenidos.
# El lag depende de los offsets CONFIRMADOS: no equivale necesariamente a procesamiento de
# negocio terminado.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

BOOTSTRAP="kafka1:29092,kafka2:29092,kafka3:29092"
GRUPO="${1:-}"
EXTRA="${2:-}"

kafka() {
  docker compose exec -T kafka1 "$@"
}

if [[ -z "$GRUPO" ]]; then
  echo "Consumer groups:"
  kafka kafka-consumer-groups --bootstrap-server "$BOOTSTRAP" --list
  echo ""
  kafka kafka-consumer-groups --bootstrap-server "$BOOTSTRAP" --describe --all-groups
else
  kafka kafka-consumer-groups --bootstrap-server "$BOOTSTRAP" --describe --group "$GRUPO" $EXTRA
fi
