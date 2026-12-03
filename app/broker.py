from queue import Empty, Queue
from time import monotonic

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from app.config import BROKERS, GROUP, TOPIC


def reader():
    return Consumer({
        "bootstrap.servers": BROKERS, "group.id": GROUP, "enable.auto.commit": False,
        "enable.auto.offset.store": False, "auto.offset.reset": "earliest",
        "allow.auto.create.topics": False, "socket.timeout.ms": 7000, "session.timeout.ms": 10000,
    })


def writer():
    return Producer({"bootstrap.servers": BROKERS, "enable.idempotence": True,
                     "acks": "all", "delivery.timeout.ms": 10000})


def publish(producer, topic, key, value, partition=-1):
    result = Queue(maxsize=1)
    producer.produce(topic, key=key, value=value, partition=partition,
                     on_delivery=lambda err, msg: result.put((err, msg)))
    deadline = monotonic() + 12
    while monotonic() < deadline:
        producer.poll(0.1)
        try:
            err, message = result.get_nowait()
        except Empty:
            continue
        if err:
            raise KafkaException(err)
        return {"partition": message.partition(), "offset": message.offset()}
    raise TimeoutError(f"Kafka не подтвердила запись в {topic}")


def commit_offset(consumer, message):
    offsets = consumer.commit(message=message, asynchronous=False)
    for offset in offsets:
        if offset.error:
            raise KafkaException(offset.error)


def lag_by_partition(consumer):
    metadata = consumer.list_topics(TOPIC, timeout=3).topics[TOPIC]
    if metadata.error:
        raise KafkaException(metadata.error)
    partitions = [TopicPartition(TOPIC, i) for i in sorted(metadata.partitions)]
    offsets = consumer.committed(partitions, timeout=4)
    result = {}
    for part in offsets:
        if part.error:
            raise KafkaException(part.error)
        low, high = consumer.get_watermark_offsets(part, timeout=3, cached=False)
        start = max(low, part.offset) if part.offset >= 0 else low
        result[part.partition] = max(0, high - start)
    return result
