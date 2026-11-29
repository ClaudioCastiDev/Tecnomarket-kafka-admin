# Administración de Kafka en TecnoMarket

Este repositorio es el **dueño de la plataforma Kafka**: levanta el clúster, declara los tópicos base con sus parámetros y expone una API REST para administrarlos. Los demás servicios solo producen y consumen.

## Arquitectura del clúster

```
              ┌──────────────── ZooKeeper ensemble (quórum 2 de 3) ────────────────┐
              │   zookeeper1:2181        zookeeper2:2181        zookeeper3:2181     │
              └────────────────────────────────┬────────────────────────────────────┘
                                               │ metadatos: brokers vivos, controller,
                                               │ líderes de partición, config de tópicos
        ┌──────────────────────┬───────────────┴──────┬──────────────────────┐
     kafka1 (id 1)          kafka2 (id 2)          kafka3 (id 3)       kafka-ui :8090
  localhost:9092         localhost:9093         localhost:9094      (red interna 29092)
        └──────── réplicas de cada partición repartidas en los 3 brokers ────┘
```

| Componente | Rol | Tolerancia a fallos |
|---|---|---|
| **ZooKeeper (3 nodos)** | Guarda los metadatos del clúster y elige al *controller* | Funciona por mayoría: con 2 de 3 nodos vivos sigue operando |
| **Brokers (3)** | Guardan las particiones y atienden a productores y consumidores. Uno de ellos es el *controller*, que reasigna líderes cuando un broker cae | Con 3 réplicas por partición, si un broker cae, otra réplica del ISR pasa a ser líder |
| **Kafka UI** | Administración y monitoreo visual: brokers, tópicos, particiones, mensajes, consumer groups y lag | — |

Valores por defecto del clúster (`docker-compose.yml`): `default.replication.factor=3`, `min.insync.replicas=2`, `auto.create.topics.enable=false` y `unclean.leader.election.enable=false`.

## Tópicos base

Se declaran en `application.yml` (bloque `tecnomarket.kafka`) y los crea `KafkaTopicConfig` al arrancar.

| Tópico | Particiones / réplicas | `retention.ms` | `cleanup.policy` | `min.insync.replicas` | Productor | Key |
|---|---|---|---|---|---|---|
| `tecnomarket.pedidos.eventos` | 3 / 3 | 7 días | delete | 2 | pedidos | `pedidoId` |
| `tecnomarket.inventario.eventos` | 3 / 3 | 24 horas | delete | 2 | productos | producto |
| `*.DLT` (uno por tópico) | 3 / 3 | 14 días | delete | 2 | error handler de los consumidores | la del mensaje original |

**Por qué estos valores**

- **3 particiones:** hasta 3 consumidores de un mismo grupo procesan en paralelo, uno por partición. El orden se garantiza por key dentro de cada partición: todos los eventos de un mismo pedido (o de un mismo producto) llegan en orden.
- **3 réplicas + `min.insync.replicas=2` + `acks=all`:** una escritura se confirma cuando está en al menos 2 brokers. Si cae 1 broker, no se pierde nada confirmado y se puede seguir escribiendo. Si caen 2, Kafka rechaza las escrituras en vez de arriesgar datos (prioriza consistencia).
- **Retención distinta por flujo:**
  - pedidos (7 días): es historial para analítica, que se puede releer o reprocesar.
  - inventario (24 h): es operacional, se consume en segundos.
  - DLT (14 días): da tiempo para investigar los mensajes con error.
- **`cleanup.policy=delete`:** los eventos son hechos que ocurrieron, no el "último estado" de algo. Por eso no se compactan.
- **DLT con las mismas particiones:** el error handler publica el mensaje fallido en la misma partición de origen, que debe existir en el DLT.

## API REST (solo grupo `admin` de Cognito)

| Método | Ruta | Qué hace | Respuestas |
|---|---|---|---|
| GET | `/api/kafka/cluster` | Brokers vivos y controller | 200 |
| GET | `/api/kafka/topics` | Lista los tópicos | 200 |
| GET | `/api/kafka/topics/{nombre}` | Configuración y, por partición, leader, réplicas e ISR | 200, 404 |
| POST | `/api/kafka/topics` | Crea un tópico | 201, 400, 409 |
| PATCH | `/api/kafka/topics/{nombre}/config` | Modifica `retentionMs`, `cleanupPolicy` y/o `minInsyncReplicas` | 204, 400, 404, 409 |
| PATCH | `/api/kafka/topics/{nombre}/partitions` | Aumenta particiones (y las de su DLT) | 204, 400, 404, 409 |
| DELETE | `/api/kafka/topics/{nombre}` | Elimina un tópico | 204, 404, 409 |
| GET | `/api/kafka/consumer-groups` | Lista los consumer groups y su estado | 200 |
| GET | `/api/kafka/consumer-groups/{id}` | Miembros, offsets, log-end y lag por partición | 200, 404 |
| POST | `/api/kafka/consumer-groups/{id}/reset-offsets` | Mueve los offsets a `EARLIEST` o `LATEST` | 200, 400, 404, 409 |

Además: sin token responde **401**, sin rol admin **403**, con Kafka caído **503** y sin respuesta a tiempo **504**.

### Reglas y validaciones

| Situación | Respuesta |
|---|---|
| Campo inválido: nombre vacío o con espacios, `cleanupPolicy` desconocida, retención menor a 1 minuto | 400 con el detalle de cada campo |
| Nombre que empieza con `__` (reservado para tópicos internos) | 400 |
| **Más réplicas que brokers vivos** | 400 con el motivo |
| **`minInsyncReplicas` mayor que las réplicas** (ningún productor con `acks=all` podría escribir) | 400 |
| **Reducir o mantener el número de particiones** (Kafka solo permite aumentarlas) | 400 |
| `PATCH /config` sin ninguna configuración | 400 |
| Eliminar un tópico base o su DLT | 409 |
| Modificar o eliminar un tópico interno (`__consumer_offsets`) | 409 |
| Crear un tópico que ya existe | 409 |
| Reiniciar offsets de un grupo con consumidores activos | 409 |

### Ejemplos

```bash
TOKEN="<access token de un usuario del grupo admin>"
API="https://<api-gateway>/test"     # o http://localhost:8084 en local

# Estado del clúster y detalle de un tópico (leader, réplicas, ISR)
curl -H "Authorization: Bearer $TOKEN" $API/api/kafka/cluster
curl -H "Authorization: Bearer $TOKEN" $API/api/kafka/topics/tecnomarket.pedidos.eventos

# Crear un tópico
curl -X POST -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"nombre":"lab-auditoria","particiones":3,"replicas":3,"retentionMs":3600000,"cleanupPolicy":"delete","minInsyncReplicas":2}' \
  $API/api/kafka/topics

# Cambiar la retención
curl -X PATCH -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"retentionMs":7200000}' $API/api/kafka/topics/lab-auditoria/config

# Lag de un consumer group
curl -H "Authorization: Bearer $TOKEN" $API/api/kafka/consumer-groups/pedidos-estado

# Reprocesar todo el historial de un grupo (con sus consumidores detenidos)
curl -X POST -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"topico":"tecnomarket.pedidos.eventos","destino":"EARLIEST"}' \
  $API/api/kafka/consumer-groups/mensajeria-analitica/reset-offsets
```

## Scripts de infraestructura (CLI)

Alternativa a la API, ejecutada en la EC2 desde la carpeta del repositorio:

| Script | Qué hace |
|---|---|
| `scripts/crear-y-verificar-topics.sh` | Crea los tópicos base y sus DLT con `kafka-topics`, aplica la configuración con `kafka-configs --alter` y muestra el detalle |
| `scripts/consumer-groups.sh [grupo] [--members]` | Lista y describe los consumer groups: offsets, log-end y lag |
| `scripts/prueba-carga.sh` | `kafka-producer-perf-test`: compara `linger.ms=0` contra `linger.ms=20` (throughput vs latencia) |

## Monitoreo: offsets y lag

| Métrica | Significado | Qué anticipa |
|---|---|---|
| **Offset confirmado** | Hasta dónde procesó el grupo en cada partición | — |
| **Log-end offset** | Dónde está el último mensaje escrito | — |
| **Lag** = log-end − confirmado | Mensajes pendientes del grupo | Si **crece de forma sostenida**, los consumidores están caídos o no dan abasto: hay que revisar el servicio o escalar consumidores (hasta 3, una por partición) |
| **Lag desparejo entre particiones** | Una partición acumula y otras no | Una key "caliente" (por ejemplo, un producto muy vendido) o un consumidor lento |
| **Particiones sub-replicadas** (ISR < réplicas) | Un broker cayó o está atrasado | Se sigue operando, pero con un margen menor: si cae otro broker, se dejará de escribir |

El lag se calcula con los offsets **confirmados**: no equivale necesariamente a procesamiento de negocio terminado.

## Demostración de tolerancia a fallos

```bash
docker stop kafka2                                   # simula la caída de un broker
curl -H "Authorization: Bearer $TOKEN" $API/api/kafka/topics/tecnomarket.pedidos.eventos
#   -> particionesSubReplicadas = 3; el ISR ya no incluye al broker 2;
#      las particiones que lideraba kafka2 ahora tienen otro leader
#   -> los pedidos se siguen creando: con min.insync.replicas=2 bastan 2 brokers
docker start kafka2                                  # vuelve, se pone al día y reingresa al ISR
```

**Limitación conocida:** los 3 brokers y los 3 ZooKeeper corren en la misma EC2. Toleran la caída de un *nodo* (proceso o contenedor), pero no la de la *máquina*. En producción irían en 3 instancias distintas, idealmente en 3 zonas de disponibilidad (`broker.rack`), o se usaría Amazon MSK.
