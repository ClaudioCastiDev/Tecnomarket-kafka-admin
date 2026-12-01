# TecnoMarket · Administración de Kafka

Microservicio de administración de **Kafka** de **TecnoMarket**, una tienda en línea de productos tecnológicos construida con arquitectura de microservicios en AWS. Tiene dos responsabilidades:

1. **Infraestructura de streaming:** los `docker-compose` del clúster Kafka (3 ZooKeeper y 3 brokers) y de Kafka UI.
2. **Administración de la plataforma:** declara los tópicos base con sus parámetros y expone una **API REST protegida** para crear, modificar, inspeccionar y eliminar tópicos, y para supervisar los consumer groups (offsets y lag).

Proyecto académico · Desarrollo Cloud Native I (Duoc UC).

## Repositorios del proyecto

| Componente | Repositorio |
| --- | --- |
| Pedidos | [Tecnomarket-backend](https://github.com/ClaudioCastiDev/Tecnomarket-backend) |
| Productos y stock | [Tecnomarket-productos](https://github.com/ClaudioCastiDev/Tecnomarket-productos) |
| Mensajería y administración de RabbitMQ | [Tecnomarket-mensajeria](https://github.com/ClaudioCastiDev/Tecnomarket-mensajeria) |
| **Administración de Kafka** (este repositorio) | [Tecnomarket-kafka-admin](https://github.com/ClaudioCastiDev/Tecnomarket-kafka-admin) |
| Frontend (Angular) | [Tecnomarket-frontend](https://github.com/ClaudioCastiDev/Tecnomarket-frontend) |

## Cómo complementa Kafka a RabbitMQ

RabbitMQ y Kafka conviven, cada uno en lo que hace mejor. **Ninguna integración de RabbitMQ cambia.**

| | RabbitMQ (EV2) | Kafka (EV3) |
|---|---|---|
| Uso en TecnoMarket | **Tareas**: descontar stock, generar el ticket, notificar | **Streaming de eventos**: resultado del inventario y ciclo de vida de los pedidos |
| Qué pasa con un mensaje procesado | Se elimina de la cola al confirmarlo (ACK) | Se conserva según la retención: se puede **releer o reprocesar** |
| Varios interesados en lo mismo | Una cola por consumidor (bindings) | Cada **consumer group** lee el tópico completo de forma independiente |
| Paralelismo | Consumidores compitiendo por una cola | Una partición por consumidor del grupo, con orden por key |

## Estructura

```
docker-compose.yml             Clúster: zookeeper1..3 + kafka1..3 (Confluent 7.5.0)
docker-compose.kafka-ui.yml    Kafka UI (se une a la red del clúster)
scripts/                       Creación de tópicos, consumer groups y prueba de carga (CLI)
src/main/java/.../kafkaadmin/
  config/    KafkaAdminConfig (AdminClient), KafkaTopicConfig (tópicos base),
             TecnomarketKafkaProperties (YAML tipado), seguridad Cognito
  admin/     controller/ · service/ · dto/ · error/
```

| Clase | Responsabilidad |
|---|---|
| `admin/controller/KafkaTopicController` | Solo HTTP: clúster y tópicos |
| `admin/controller/ConsumerGroupController` | Solo HTTP: consumer groups |
| `admin/service/KafkaTopicService` | Administración de tópicos y validación de coherencia |
| `admin/service/ConsumerGroupService` | Offsets, lag y reinicio de offsets |
| `admin/service/KafkaFutures` | Espera las operaciones de Kafka y traduce sus errores |
| `admin/error/AdminExceptionHandler` | Errores en JSON (400, 404, 409, 503, 504) |
| `config/KafkaTopicConfig` | Beans `NewTopic` de los tópicos base y sus DLT |
| `config/TecnomarketKafkaProperties` | Nombres y parámetros leídos desde `application.yml` |

El detalle de los tópicos, la API, las validaciones y el monitoreo está en **[KAFKA.md](KAFKA.md)**.

## Seguridad

Igual que el administrador de RabbitMQ: es un *resource server* OAuth 2.0 que valida los tokens de Amazon Cognito (firma, emisor, vigencia, `token_use` y `client_id`). Toda la API `/api/**` exige el grupo `admin` (rol `ADMIN`).

- Token ausente, alterado o vencido → **401**.
- Token válido sin el grupo `admin` → **403**.

Kafka no se expone a internet: los brokers publican sus puertos solo en `127.0.0.1` de la EC2. Kafka UI no tiene login, así que también queda en `127.0.0.1` y se abre con un túnel SSH.

## Stack

Java 17 · Spring Boot 4.1 · Spring for Apache Kafka (AdminClient) · Spring Security (OAuth 2.0 Resource Server) · Confluent Platform 7.5.0 (Kafka 3.5 + ZooKeeper) · Kafka UI · Maven

## Ejecución local

Requisitos: Java 17 y Docker.

```bash
# 1. Clúster Kafka (3 ZooKeeper + 3 brokers)
docker compose up -d
docker compose ps

# 2. Kafka UI -> http://localhost:8090
docker compose -f docker-compose.kafka-ui.yml up -d

# 3. Microservicio (puerto 8084). Al arrancar crea los tópicos base si no existen.
./mvnw spring-boot:run
```

La conexión a los brokers se puede cambiar con la variable `KAFKA_BOOTSTRAP_SERVERS` (por defecto `localhost:9092,localhost:9093,localhost:9094`).

## Pruebas

```bash
./mvnw test
```

55 pruebas con JUnit 5, Mockito y Spring Security Test. No necesitan un Kafka real: el `AdminClient` se simula. Cubren:

- la seguridad (401 y 403) y la matriz de respuestas de la API (400, 404, 409, 503 y 504),
- las validaciones de coherencia (réplicas contra brokers, min ISR contra réplicas, particiones que solo aumentan, DLT que acompaña al tópico),
- la protección de los tópicos base e internos,
- el cálculo del lag y el reinicio de offsets,
- la traducción de cada error de Kafka a su código HTTP,
- los parámetros de los tópicos base.

Resultado conjunto de los cinco repositorios: 195 pruebas automatizadas, 0 fallos.

## Despliegue

- El clúster Kafka (3 ZooKeeper y 3 brokers) y Kafka UI se levantan con **Docker Compose** en la misma instancia **Amazon EC2** (t3.large) del proyecto, junto al clúster de RabbitMQ. Los puertos de los brokers y de Kafka UI quedan solo en `127.0.0.1`. Los contenedores tienen `restart: unless-stopped` y vuelven solos tras un reinicio de la instancia.
- El microservicio corre como servicio de `systemd` (`pedidos360-kafka-admin`, puerto 8084), igual que pedidos, productos y mensajería. Al arrancar crea los 4 tópicos (los brokers tienen `auto.create.topics.enable=false`).
- En **AWS API Gateway**, la ruta `ANY /api/kafka/{proxy+}` lleva todas las operaciones de la API a este servicio, con el autorizador JWT de Cognito.
- Kafka UI se abre desde el computador con un túnel SSH (se usa el puerto local 8091 para no chocar con un Kafka UI local):

```bash
ssh -i labsuser.pem -N -L 8091:localhost:8090 ec2-user@<IP-elástica>
# luego http://localhost:8091
```

> Los heaps están limitados (256 MB por ZooKeeper, 512 MB por broker y 256 MB para Kafka UI), por eso la instancia es t3.large (8 GB): el clúster de Kafka comparte la máquina con RabbitMQ y los cuatro microservicios.

## Limitaciones conocidas y mejoras propuestas

| Limitación | Mejora propuesta |
| --- | --- |
| Los 3 brokers y los 3 ZooKeeper corren en una sola EC2: toleran la caída de un nodo, no la de la máquina. | Un broker por instancia en 3 zonas de disponibilidad (`broker.rack`), o Amazon MSK. |
| ZooKeeper está obsoleto desde Kafka 4.0 (se mantiene por ser la arquitectura del curso). | Migrar a modo KRaft. |
| La comunicación con los brokers es PLAINTEXT dentro de la instancia. | TLS y autenticación SASL entre clientes y brokers. |
| Kafka UI no tiene login (se protege con túnel SSH). | Autenticación OAuth en Kafka UI con el mismo User Pool de Cognito. |
| El puerto 8084 está abierto en el Security Group para que API Gateway llegue a la EC2 (el servicio igual valida el JWT). | VPC Link de API Gateway hacia un balanceador privado, sin puertos públicos. |

## Autores

Claudio Castillo · [GitHub](https://github.com/ClaudioCastiDev) · [LinkedIn](https://www.linkedin.com/in/claudiocastillo-)
Santiago Lopez