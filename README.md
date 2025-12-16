# RabbitMQ DLQ Handler

Process and requeue dead letter messages with retry logic.

## Quick Start

```bash
pip install -r requirements.txt
python main.py
```

## Features

- Automatic retry with configurable max attempts
- Delay between retries
- Discarded message logging
- Death count tracking via x-death header
- Graceful shutdown

## Config

| Option | Description |
|--------|-------------|
| `dlq_name` | Dead letter queue name |
| `target_queue` | Original queue to requeue to |
| `max_retries` | Max retry attempts |
| `retry_delay_seconds` | Delay between retries |

## Flow

```
DLQ Message -> Check death count -> Requeue or Discard
                    |                    |
              < max_retries        >= max_retries
                    |                    |
              Requeue to           Log to file
              target queue
```

## Discarded Messages

Messages exceeding max retries are logged to `discarded_messages.log` for manual review.
