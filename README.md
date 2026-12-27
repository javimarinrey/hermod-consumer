# hermod-consumer

Consumidor Kafka que lee mensajes del topic `HERMOD` y reenvía su contenido por HTTP al servicio indicado en cada mensaje. Si el servicio no responde, reintenta a los 1, 5 y 10 minutos. Si sigue sin responder, guarda el mensaje en `HERMOD-dlt`, desde donde se puede reenviar o eliminar manualmente.

**Tecnología:** Java 21, Spring Boot 4.2.0, Spring for Apache Kafka, RestClient, Jackson 3, Actuator y Micrometer (Prometheus).

## Índice

- [Flujo](#flujo)
- [Formato del mensaje](#formato-del-mensaje)
- [Topics](#topics)
- [Clasificación de errores](#clasificación-de-errores)
- [Arranque](#arranque)
- [Configuración](#configuración)
- [Endpoints](#endpoints)
- [Métricas y alertas](#métricas-y-alertas)
- [Operación: qué hacer cuando hay mensajes en la DLT](#operación-qué-hacer-cuando-hay-mensajes-en-la-dlt)
- [Comandos útiles de Kafka](#comandos-útiles-de-kafka)
- [Estructura del código](#estructura-del-código)
- [Decisiones de diseño](#decisiones-de-diseño)
- [Limitaciones y seguridad](#limitaciones-y-seguridad)

## Flujo

```
              ┌────────────── POST /dlt/replay ──────────────┐
              ▼                                              │
           HERMOD ──> HermodListener ──> POST url ──OK──> fin│
                          │        │                         │
        no responde / 5xx │        │ JSON inválido / 4xx     │
                          ▼        └──────────────┐          │
                    HERMOD-retry                  │          │
           partición 0:  1 min                    │          │
           partición 1:  5 min                    │          │
           partición 2: 10 min                    │          │
                          │                       │          │
                          ▼                       ▼          │
                  HermodRetryListener ───────> HERMOD-dlt ───┘
                          │   agota los 3 reintentos, o 4xx
                          └── OK ──> fin
```

Cada espera cuenta desde el fallo anterior. Un mensaje cuyo servicio no se recupera llega a la DLT unos 16 minutos después del primer fallo, más el tiempo de las llamadas y de la cola.

## Formato del mensaje

```json
{
  "url": "http://localhost:8081/api/pedidos",
  "body": { "id": 1, "producto": "A-100" }
}
```

| Campo | Obligatorio | Descripción |
|---|---|---|
| `url` | Sí | URL completa del servicio, `http` o `https` |
| `body` | Sí | Contenido que se envía. Puede ser JSON o un texto que ya contenga el JSON |

La llamada es siempre `POST` con `Content-Type: application/json`. Incluye una cabecera `Idempotency-Key`, igual en todos los intentos del mismo mensaje, para que el servicio de destino pueda descartar duplicados.

## Topics

| Topic | Particiones | Uso | Grupo de consumo |
|---|---|---|---|
| `HERMOD` | 3 | Entrada | `hermod-main` |
| `HERMOD-retry` | 3 (una por espera) | Reintentos | `hermod-retry` |
| `HERMOD-dlt` | 1, sin caducidad | Mensajes no entregados | `hermod-dlt-replay` |

La aplicación crea los topics que no existan, con factor de réplica 1. Si ya existen, añade las particiones que falten, pero no las reduce ni cambia la caducidad.

> `HERMOD-retry` debe tener **exactamente** tantas particiones como esperas haya en `hermod.retry-delays`.

### Cabeceras

El JSON original no se modifica. El estado se guarda en cabeceras de Kafka:

| Cabecera | Presente en | Contenido |
|---|---|---|
| `hermod-message-id` | retry, dlt y mensajes reenviados | Id original: `topic-partición-offset` |
| `hermod-attempt` | retry | Número de reintento (1, 2 o 3) |
| `hermod-not-before` | retry | Momento a partir del cual reintentar (epoch en ms) |
| `hermod-error` | retry, dlt | Descripción del último error |
| `hermod-reason` | dlt | `unavailable` (reintentos agotados) o `rejected` (rechazado) |

## Clasificación de errores

| Situación | Resultado |
|---|---|
| Conexión rechazada, timeout, fallo de DNS | Reintento |
| HTTP 5xx, 408 y 429 | Reintento |
| Resto de HTTP 4xx | DLT directa, `rejected` |
| JSON inválido, falta `url` o `body`, URL inválida | DLT directa, `rejected` |
| No se puede publicar en Kafka | No se confirma el mensaje; se repite cada 5 s sin límite |

## Arranque

**Requisitos:** JDK 21, Maven y un Kafka accesible.

```bash
mvn package
java -jar target/hermod-consumer-0.0.1-SNAPSHOT.jar
```

Con otro servidor de Kafka:

```bash
KAFKA_BOOTSTRAP_SERVERS=mi-kafka:9092 java -jar target/hermod-consumer-0.0.1-SNAPSHOT.jar
```

Para pruebas, con esperas cortas:

```bash
mvn spring-boot:run -Dspring-boot.run.arguments="--hermod.retry-delays=10s,20s,30s"
```

Si Kafka está en Docker y la aplicación fuera, el contenedor debe publicar el puerto 9092 y anunciar una dirección accesible, por ejemplo `KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092`.

## Configuración

En `src/main/resources/application.yml`:

| Propiedad | Valor | Descripción |
|---|---|---|
| `spring.kafka.bootstrap-servers` | `localhost:9092` | Se puede cambiar con `KAFKA_BOOTSTRAP_SERVERS` |
| `spring.kafka.consumer.max-poll-records` | `10` | Mensajes por lectura |
| `spring.http.clients.connect-timeout` | `2s` | Tiempo máximo para conectar |
| `spring.http.clients.read-timeout` | `10s` | Tiempo máximo de espera de la respuesta |
| `server.port` / `server.address` | `8085` / `127.0.0.1` | Endpoints de la DLT, solo desde la propia máquina |
| `management.server.port` / `management.server.address` | `8086` / `0.0.0.0` | Métricas y salud |
| `hermod.topic` | `HERMOD` | Topic de entrada |
| `hermod.retry-topic` | `HERMOD-retry` | Topic de reintentos |
| `hermod.dlt-topic` | `HERMOD-dlt` | Topic de mensajes no entregados |
| `hermod.retry-delays` | `1m, 5m, 10m` | Una espera por reintento |
| `hermod.retry-concurrency` | `3` | Hilos de reintento; debe coincidir con el número de esperas |
| `hermod.dlt-check-interval` | `30s` | Cada cuánto se actualiza la métrica de la DLT |

`max-poll-records` × (`connect-timeout` + `read-timeout`) debe quedar por debajo de `max.poll.interval.ms` (5 minutos por defecto). Con los valores actuales son 2 minutos como máximo.

## Endpoints

### Gestión de la DLT (puerto 8085)

| Método y ruta | Qué hace | Modifica |
|---|---|---|
| `GET /dlt/pending` | Cuenta los mensajes pendientes | No |
| `GET /dlt/rejected` | Lista los mensajes rechazados | No |
| `POST /dlt/replay` | Mueve todos los mensajes a `HERMOD` | Sí |
| `DELETE /dlt/rejected` | Elimina los rechazados y conserva el resto | Sí, **irreversible** |

#### `GET /dlt/pending`

```bash
curl http://localhost:8085/dlt/pending
```

```json
{"pendientes": 3}
```

#### `GET /dlt/rejected`

```bash
curl http://localhost:8085/dlt/rejected
```

```json
[
  {
    "id": "HERMOD-0-42",
    "error": "HTTP 400 de http://localhost:8081/api/pedidos",
    "message": "{\"url\":\"http://localhost:8081/api/pedidos\",\"body\":{\"id\":1}}"
  }
]
```

#### `POST /dlt/replay`

```bash
curl -X POST http://localhost:8085/dlt/replay
```

```json
{"reenviados": 12}
```

- Reenvía **toda** la DLT, incluidos los rechazados.
- Los mensajes empiezan de cero los reintentos y conservan su id original.
- Lo que entre en la DLT durante el proceso queda para la siguiente ejecución.

#### `DELETE /dlt/rejected`

```bash
curl -X DELETE http://localhost:8085/dlt/rejected -o eliminados.json
```

Devuelve los mensajes eliminados con el mismo formato que `GET /dlt/rejected`. Conviene guardar la respuesta: es la única copia del contenido. En el log solo quedan el id y el error.

### Actuator (puerto 8086)

| Ruta | Qué devuelve |
|---|---|
| `GET /actuator/health` | Estado de la aplicación |
| `GET /actuator/prometheus` | Métricas en formato Prometheus |

## Métricas y alertas

| Métrica | Tipo | Descripción |
|---|---|---|
| `hermod_dlt_pending` | Gauge | Mensajes en la DLT sin reenviar. `NaN` si no se pudo consultar Kafka o la aplicación acaba de arrancar |

También se publican las métricas estándar de Spring Boot, como las de la JVM.

```bash
curl -s http://localhost:8086/actuator/prometheus | grep hermod_dlt
```

### Prometheus

En `prometheus.yml`:

```yaml
scrape_configs:
  - job_name: hermod-consumer
    metrics_path: /actuator/prometheus
    static_configs:
      - targets: ["<ip-de-la-app>:8086"]
```

### Alerta en Grafana

| Campo | Valor |
|---|---|
| Consulta | `max(hermod_dlt_pending)` |
| Condición | Mayor que `0` |
| Evaluación | Cada 1 min, durante 1 min |
| Sin datos | `Alerting` |

Se usa `max` y no `sum` porque todas las instancias publican el mismo valor.

## Operación: qué hacer cuando hay mensajes en la DLT

1. **Revisa los rechazados** con `GET /dlt/rejected`.
2. **Decide según el error:**
   - El mensaje está mal (JSON inválido, 400): elimínalo con `DELETE /dlt/rejected`.
   - El problema es del servicio (401 por credencial caducada, 404 por una ruta mal desplegada): corrígelo y **no** elimines el mensaje.
   - El borrado afecta a **todos** los rechazados, no a uno concreto.
3. **Comprueba que el servicio de destino está levantado.**
4. **Reenvía** con `POST /dlt/replay`.
5. **Confirma** con `GET /dlt/pending` que queda a 0. Si un servicio sigue caído, sus mensajes volverán unos 16 minutos después.

No ejecutes operaciones que modifican la DLT en dos instancias a la vez: podrían duplicarse mensajes. Dentro de una misma instancia se ejecutan de una en una.

## Comandos útiles de Kafka

Las rutas son las de la imagen `apache/kafka`.

Enviar un mensaje de prueba a un servicio que no existe:

```bash
docker exec -it <contenedor> /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic HERMOD
> {"url":"http://localhost:9999/api/pedidos","body":{"id":1}}
```

Ver el contenido de la DLT con sus cabeceras, sin consumirlo:

```bash
docker exec <contenedor> /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic HERMOD-dlt --from-beginning \
  --property print.headers=true --property print.timestamp=true --timeout-ms 10000
```

No añadas `--group hermod-dlt-replay`: los mensajes se darían por procesados.

Quitar la caducidad si `HERMOD-dlt` ya existía antes de arrancar la aplicación:

```bash
docker exec <contenedor> /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 \
  --alter --entity-type topics --entity-name HERMOD-dlt --add-config retention.ms=-1
```

## Estructura del código

```
com.example.hermod
├── HermodApplication                  Arranque
├── config
│   ├── HermodProperties               Propiedades hermod.*
│   └── KafkaConfig                    Creación de topics y gestión de errores
├── listener
│   ├── HermodListener                 Lee HERMOD
│   └── HermodRetryListener            Lee HERMOD-retry y respeta las esperas
├── model
│   ├── HermodMessage                  Mensaje de entrada (url, body)
│   └── DltMessage                     Respuesta de /dlt/rejected
├── service
│   ├── MessageForwarder               Valida el mensaje, hace el POST y clasifica el error
│   ├── MessagePublisher               Publica en los topics y gestiona las cabeceras
│   ├── DltReplayService               Consulta, reenvía y elimina mensajes de la DLT
│   ├── DltMetrics                     Métrica hermod_dlt_pending
│   ├── ServiceUnavailableException    Error que se reintenta
│   └── MessageRejectedException       Error que va directo a la DLT
└── web
    └── DltController                  Endpoints /dlt/*
```

## Decisiones de diseño

- **Una partición por espera.** Kafka lee cada partición en orden. Si las esperas compartieran partición, un mensaje de 10 minutos bloquearía a los de 1 minuto que van detrás.
- **`nack` en lugar de `Thread.sleep`.** Dormir el hilo 10 minutos superaría `max.poll.interval.ms` y Kafka expulsaría al consumidor. `nack` pausa la lectura y vuelve a entregar el mensaje después.
- **Confirmación manual.** Un mensaje solo se confirma cuando se ha entregado o cuando Kafka confirma su copia en retry o en la DLT. Así no se pierde si la aplicación se cae.
- **Borrado en la DLT.** Kafka solo permite borrar desde el principio de una partición. Para eliminar los rechazados, la aplicación vuelve a guardar el resto al final y borra la parte antigua.
- **Dos puertos.** Prometheus accede al 8086 desde otra máquina sin que los endpoints que modifican la DLT queden expuestos.

## Limitaciones y seguridad

- **Entrega al menos una vez.** Un servicio puede recibir el mismo mensaje más de una vez, por ejemplo si procesa la petición pero responde tarde. Debe usar `Idempotency-Key` para descartar duplicados.
- **Sin orden garantizado.** Un mensaje que se reintenta se entrega después que otros posteriores.
- **Un servicio lento afecta al resto.** Cada hilo procesa los mensajes de uno en uno, y cada espera tiene un solo hilo.
- **URL de destino sin restricciones.** Quien pueda escribir en `HERMOD` decide a qué URL llama la aplicación. En producción, añade una lista de hosts permitidos.
- **Endpoints sin autenticación.** El 8085 solo escucha en la propia máquina; si cambias `server.address`, protégelo. Limita el 8086 en el firewall a la IP de Prometheus.
- **Réplica 1.** Los topics se crean con una sola copia. En un clúster, aumenta el valor en `KafkaConfig`.