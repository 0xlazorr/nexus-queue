# nexus-queue

Asynchronous distributed task queue and job runner built with Python `asyncio` and Redis.

## Architecture

Uses Redis priority queues (`high`, `default`, `low`), sorted sets for delayed execution, atomic Lua lease scripts to avoid duplicate runs, exponential backoff retries with jitter, and a dead-letter queue for exhausted jobs.

## Usage

Start workers:
```bash
nexus worker --concurrency 8 --queues high,default,low
```

Inspect queue metrics:
```bash
nexus status
```

See `examples/workflow_demo.py` for task definitions and dispatch examples.

## License

MIT License. Maintained by [0xlazorr](https://github.com/0xlazorr).
