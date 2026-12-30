# Applications that take their work from a queue

A consumer of Kafka or RabbitMQ gets no requests. But its work arrives as so many messages per second, and that is all this
autoscaler needs. This page has the queries. Each takes the place of the block `source` in the autoscaler of
[Getting started](getting-started.md); the rest is as described there. How a query has to look in general:
[the query](predictive-scaling.md#the-query).

In the examples the namespace is `shop` and the Deployment is `billing`. With Kafka, the topic is `orders` with 12 partitions,
and the consumer group is `billing`. With RabbitMQ, the queue is `mail`.

All of it was tried on a test cluster (kind, Kubernetes 1.35) with kube-prometheus-stack 96.13.1 and its default settings: Kafka
4.4.0 with kafka-exporter 1.12.0, and RabbitMQ 4.4.2, one broker each. The consumers were small Python programs that needed 50
ms for each message, so one pod finished 20 per second. The messages were spread evenly over the partitions. Not tried: clusters
of several brokers, keys that fill some partitions more than others, a group that reads several topics, and a Java client.

## What the queries ask

```
what arrives per second + what waits / 300
```

- **What arrives** is the work of this moment.
- **What waits** is the backlog. Divided by 300, it is the extra work per second that clears it in about 300 seconds.
- **`capacityPerReplica`** is the number of messages that one pod finishes per second when it always has work.

**Do not leave out the second part.** In our test all consumers of a Kafka topic were away for five minutes, and 20,000 messages
waited. With the second part the autoscaler then asked for 12 pods, and the backlog was gone after 3 minutes. With the arrivals
alone it kept the 4 pods that these need, and it took 17 minutes. After 250,000 messages at once it took 25 minutes with the
second part, and 56 without. And when the pods were a little too slow for what arrived, the arrivals alone never asked for one
more: the backlog grew for as long as we watched.

## Three things first

1. **Prometheus has to read the numbers.** Each section says what to switch on. kube-prometheus-stack reads only objects with
   the label `release: <name of its Helm release>`; `helm list -A` shows this name. In the examples it is `kps`.
2. **`namespace` and `service` in these series are those of the exporter or the broker**, not of your application. So the
   queries name the topic and the group, or the queue. Do not add `{{ .Namespace }}`.
3. **The two times depend on how often Prometheus reads.** Every 30 seconds: `[2m]` and `[1m]`. Every 15 seconds: `[2m]` and
   `[30s]`. The examples have the right ones for what they switch on. [VictoriaMetrics](#with-victoriametrics) needs another line.

## Kafka

**Switch on:** [kafka-exporter](https://github.com/danielqsj/kafka_exporter). These are the values of the chart
`prometheus-community/prometheus-kafka-exporter`:

```yaml
kafkaServer: ["kafka-0.kafka.kafka.svc.cluster.local:9092"]   # your brokers
kafkaBrokerVersion: "4.0.0"                                    # for Kafka 4; leave this line out for an older one
prometheus:
  serviceMonitor:
    enabled: true
    additionalLabels: {release: kps}
```

Without `kafkaBrokerVersion` the exporter shows nothing of a group that uses the new protocol of Kafka 4
(`group.protocol=consumer`). Run one exporter only: with two, everything counts twice.

**The query:**

```yaml
source:
  preset: prometheus
  query: >-
    240 / clamp_min(floor(240 / (
    sum(rate(kafka_topic_partition_current_offset{topic="orders"}[2m]))
    + sum(clamp_min(kafka_consumergroup_lag{consumergroup="billing",topic="orders"}, 0)) / 300
    )), 1)
    and count(last_over_time(kafka_consumergroup_lag{consumergroup="billing",topic="orders"}[1m]))
```

**Change** three things: `orders` and `billing` in every line, and `240`, twice. It is the number of partitions times
`capacityPerReplica`, here 12 x 20.

**Why the 240?** The two lines in the middle are the messages per second. The rest rounds them up to whole partitions, because
Kafka gives a partition to one pod only. With 12 partitions and 10 pods, two pods get two partitions, and eight pods get one. In
our test, with 160 messages per second, these two got 27 each and could finish 20. They fell behind more and more, while the
others waited for work. All 10 together finished 146 per second. With this query the autoscaler asked for 12 pods, one for each
partition, and three minutes after the rise nothing was left. It never asks for more pods than partitions.

**Are there at least ten partitions for each pod, also at `maxReplicas`?** Then the split is even enough, and the middle lines
alone will do:

```yaml
source:
  preset: prometheus
  query: >-
    sum(rate(kafka_topic_partition_current_offset{topic="orders"}[2m]))
    + sum(clamp_min(kafka_consumergroup_lag{consumergroup="billing",topic="orders"}, 0)) / 300
    and count(last_over_time(kafka_consumergroup_lag{consumergroup="billing",topic="orders"}[1m]))
```

With 120 partitions, 10 pods finished all 160 messages per second. **Do not use this form with few partitions.** With 12 of them
and a constant 130 messages per second it ran 9 or 10 pods, and the status said that all was well. After half an hour 14,000
messages waited, the oldest for almost four minutes.

**It counts** each message of the topic when it arrives, also when nobody reads it. Every group on the topic has its own query.

**Keep `clamp_min(..., 0)`.** The exporter says -1 for a partition from which the group has never read, and a large negative
number after a topic was deleted and made again. Without `clamp_min` the sum can fall below 0. The operator takes no such
number, and holds the count.

**`maxReplicas`: at most the number of partitions.** More pods get no partition and do nothing. When the autoscaler says
`ScalingLimited` at that count, a higher `maxReplicas` does not help. Add partitions, or make the consumer faster.

## RabbitMQ

**Switch on:** you need RabbitMQ 4.0 or later. Its plugin `rabbitmq_prometheus` is on in the official image. Prometheus needs
this object. It is taken from the one in RabbitMQ's documentation, which lacks the family `queue_exchange_metrics`:

```yaml
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata: {name: rabbitmq, namespace: rabbitmq, labels: {release: kps}}
spec:
  selector: {matchLabels: {app.kubernetes.io/component: rabbitmq}}   # a label of the Service in front of RabbitMQ
  endpoints:
    - port: prometheus                                               # the name of its port 15692
      path: /metrics/detailed
      params:
        family: [queue_coarse_metrics, queue_exchange_metrics, queue_delivery_metrics]
      interval: 15s
      scrapeTimeout: 14s
```

**The query:**

```yaml
source:
  preset: prometheus
  query: >-
    (sum(rate(rabbitmq_detailed_queue_exchange_messages_published_total{queue="mail",vhost="/"}[2m]))
    or 0 * sum(rabbitmq_detailed_queue_messages{queue="mail",vhost="/"}))
    + sum(rabbitmq_detailed_queue_messages{queue="mail",vhost="/"}) / 300
    and count(last_over_time(rabbitmq_detailed_queue_messages{queue="mail",vhost="/"}[30s]))
```

**Change** `mail` in every line, and `/` if your queue is in another virtual host. Do not add `exchange=""`: the operator
refuses a label without a value.

**What the second line is for:** the counter in the first line begins with the first message, and again after a restart of
RabbitMQ. Until then the second line says 0, as long as the queue is there.

**It counts** messages that are published with AMQP 0-9-1. `rabbitmqctl list_connections name protocol`, run where RabbitMQ
runs, shows `{0,9,1}` for such a client. **It does not count** messages that come by AMQP 1.0 or MQTT, or that another queue
hands on (dead-lettering). It sees them only once they wait. If much of your work comes like that, do not rely on it: with the
length of the queue alone, the count went up and down between 1 and 5 pods under a constant load, and messages waited for up to
a minute.

**There are no partitions here.** RabbitMQ gives the next message to any pod that is free. 10 pods finished all 160 messages per
second, and 9 messages waited.

## With VictoriaMetrics

The queries above are for Prometheus. VictoriaMetrics counts double for about a minute when the pod of the exporter or of
RabbitMQ is replaced ([why](configuration.md#the-request-rate-query)). In our test the first Kafka query then said 240 in place
of 120: 12 pods for the work of 6. So replace the line that has `rate` in it. For Kafka, read every 30 seconds:

```promql
sum(rate(kafka_topic_partition_current_offset{topic="orders"}[2m])
* clamp_max(lifetime(kafka_topic_partition_current_offset{topic="orders"}[2m]) / 90, 1))
```

For RabbitMQ, read every 15 seconds:

```promql
(sum(rate(rabbitmq_detailed_queue_exchange_messages_published_total{queue="mail",vhost="/"}[2m])
* clamp_max(lifetime(rabbitmq_detailed_queue_exchange_messages_published_total{queue="mail",vhost="/"}[2m]) / 105, 1))
```

We tried the queries on VictoriaMetrics 1.116.0 and 1.153.0, with the same samples that Prometheus had. Under a constant load
all of them gave the same number. The autoscaler itself read from Prometheus only.

## Choose the numbers

### `capacityPerReplica`

You need no load test. While messages wait, every pod works as fast as it can. If you have no backlog, make one at a time when
that does no harm: scale the Deployment to 0 for some minutes, which the operator takes for a pause, and back again. In mode
`Recommend` the number of pods then stays as you set it. When it has not changed for five minutes, this is what one pod finishes
per second. For Kafka:

```promql
sum(rate(kafka_consumergroup_current_offset{consumergroup="billing",topic="orders"}[5m]))
  / max(kube_deployment_status_replicas_ready{namespace="shop",deployment="billing"})
```

It is right only while messages wait in **every** partition, and with no more pods than partitions. Then it was 1 % off, and
otherwise 15 to 25 % too low. This has to be above 0:

```promql
min(min_over_time(kafka_consumergroup_lag{consumergroup="billing",topic="orders"}[5m]))
```

For RabbitMQ, while `rabbitmq_detailed_queue_messages_ready` stays above 0:

```promql
sum(rate(rabbitmq_detailed_queue_messages_acked_total{queue="mail",vhost="/"}[5m]))
  / max(kube_deployment_status_replicas_ready{namespace="shop",deployment="billing"})
```

### The 300 seconds

They are the time in which a backlog has to be gone. Less means more pods for a shorter time. With the first Kafka query, 20,000
waiting messages and 60 per second still arriving:

| Seconds in the query | Pods | Back to normal after |
|---|---|---|
| 300 | 12 | 3 minutes |
| 600 | 6 | 7 minutes |
| 1200 | 4 | 17 minutes |

Without the rounding to whole partitions, 300 gave 7 pods and 6 minutes.

A Kafka client commits what it has finished only every few seconds, and until then that counts as waiting. With 60 messages per
second and the usual 5 seconds this added less than 1 message per second at 300, and 5 at 60.

### `minReplicas`

At least 1. The operator does not scale to 0, and it does not wake a Deployment that is at 0 when messages arrive. A consumer that
has to go to 0 is a case for KEDA.

## What your consumer needs

- **A readiness probe that succeeds when the consumer has joined its group, or reads its queue.** Two things go by it. A rollout
  ends an old pod when a new one is Ready: without a probe all pods were replaced within seconds, and for 25 seconds nobody
  worked. And the operator measures how long a pod takes to start: without a probe it measured 2 seconds instead of 24.
- **On the stop signal, finish the message and close the consumer.** Then the others take over within seconds. When a pod ended
  without closing, nobody read its partitions for 45 seconds. With Kafka's default assignor the whole group stood still for 17
  of them.
- **Little work for each poll (Kafka).** At every change of the count some partitions move, and a pod hands one over only
  between two polls. With one message for each poll that took 5 seconds at the most. With 500, the default of the Java client
  (`max.poll.records`), it took up to 25 seconds, as long as 500 messages take. Which assignor it was made little difference.
- **No pause before its end.** A `preStop` pause is for applications that answer requests. [The
  check](user-guide.md#ask-before-the-switch-the-check) says `LOOK` at "Pods that go" all the same.

## What to expect

- **Before the group has committed anything, the Kafka query answers nothing.** `TelemetryAvailable` is False and the count is
  held. Afterwards it answers 0 when nothing arrives.
- **A sudden rise is seen late.** The rate is an average over two minutes. From 60 to 160 messages per second, the first new
  pods were asked for after 30 to 60 seconds, and the last after one to two and a half minutes. 20,000 messages at once, on top
  of 60 per second, were gone after about three minutes.
- **After a fall the pods go slowly, and nothing piles up.** From 160 to 20 messages per second, the first two pods went after
  11 to 16 minutes, and the last after 18 to 24. No message waited longer than 6 seconds.
- **While the exporter is away, the query answers nothing, and the count is held.** When it is back, the rate is too low for two
  minutes. No pod goes for that.
- **When the broker restarts, the count stays**, if the group has kept up before. All consumers of Kafka stood still for 35
  seconds, those of RabbitMQ for 12.
- **A rollout of the consumers does not change the rate.** It is counted at the broker.
- **With the first Kafka query the autoscaler shows steps, not messages:** 240, 120, 80, 60 per second. That is the rounding.
- **The forecast works with these queries, too.** With nine recorded days that had a steep rise each morning, the evidence let it
  in, and the autoscaler used it.
