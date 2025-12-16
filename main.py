#!/usr/bin/env python3
"""RabbitMQ DLQ Handler - Process and requeue dead letter messages."""
import json
import signal
import time
from dataclasses import dataclass
from typing import Callable
import pika

@dataclass
class DLQConfig:
    host: str = "localhost"
    port: int = 5672
    username: str = "guest"
    password: str = "guest"
    dlq_name: str = "my-queue.dlq"
    target_queue: str = "my-queue"
    max_retries: int = 3
    retry_delay_seconds: int = 5

class DLQHandler:
    def __init__(self, config: DLQConfig):
        self.config = config
        self.running = True
        self.stats = {"processed": 0, "requeued": 0, "discarded": 0}

        credentials = pika.PlainCredentials(config.username, config.password)
        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(
                host=config.host,
                port=config.port,
                credentials=credentials
            )
        )
        self.channel = self.connection.channel()

        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)

    def _shutdown(self, *args):
        print("\nShutting down...")
        self.running = False

    def _get_death_count(self, properties) -> int:
        """Extract x-death count from message headers."""
        if not properties.headers:
            return 0
        x_death = properties.headers.get('x-death', [])
        if x_death:
            return x_death[0].get('count', 1)
        return 0

    def _requeue_message(self, body: bytes, properties):
        """Requeue message to original queue with delay."""
        time.sleep(self.config.retry_delay_seconds)

        self.channel.basic_publish(
            exchange='',
            routing_key=self.config.target_queue,
            body=body,
            properties=pika.BasicProperties(
                delivery_mode=2,
                headers=properties.headers
            )
        )
        self.stats["requeued"] += 1

    def _handle_message(self, ch, method, properties, body):
        """Process a dead letter message."""
        self.stats["processed"] += 1
        death_count = self._get_death_count(properties)

        try:
            data = json.loads(body.decode('utf-8'))
            msg_id = data.get('id', 'unknown')
        except:
            msg_id = 'unknown'
            data = body.decode('utf-8')

        print(f"Processing DLQ message: {msg_id} (death_count: {death_count})")

        if death_count < self.config.max_retries:
            print(f"  -> Requeuing to {self.config.target_queue}")
            self._requeue_message(body, properties)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        else:
            print(f"  -> Discarding (max retries exceeded)")
            self._log_discarded(data, death_count)
            self.stats["discarded"] += 1
            ch.basic_ack(delivery_tag=method.delivery_tag)

    def _log_discarded(self, data, death_count: int):
        """Log discarded messages for manual review."""
        log_entry = {
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
            "death_count": death_count,
            "data": data
        }
        with open("discarded_messages.log", "a") as f:
            f.write(json.dumps(log_entry) + "\n")

    def run(self):
        """Start processing DLQ messages."""
        self.channel.basic_qos(prefetch_count=1)
        self.channel.basic_consume(
            queue=self.config.dlq_name,
            on_message_callback=self._handle_message
        )

        print(f"Processing DLQ: {self.config.dlq_name}")
        print(f"Target queue: {self.config.target_queue}")
        print(f"Max retries: {self.config.max_retries}")

        while self.running:
            self.connection.process_data_events(time_limit=1)

        print(f"\nStats: {self.stats}")
        self.connection.close()


def main():
    config = DLQConfig(
        dlq_name="orders.dlq",
        target_queue="orders",
        max_retries=3,
        retry_delay_seconds=5
    )

    handler = DLQHandler(config)
    handler.run()


if __name__ == "__main__":
    main()
