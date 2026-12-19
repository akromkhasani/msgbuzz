# Msgbuzz

Generic message bus abstraction. Supported implementation: RabbitMQ (default), Supabase Queue, PgMQ, Redis.

## Installation

Install using `pip` directly from GitHub (requires Python >= 3.11):

```bash
pip install git+https://github.com/akromkhasani/msgbuzz.git
```

To install a specific version (tag, branch, or commit), append `@<version>` to the URL, e.g. `@v0.6.0`:

```bash
pip install git+https://github.com/akromkhasani/msgbuzz.git@v0.6.0
```

To install with optional backend dependencies (`supabase`, `pgmq`, or `redis`):

```bash
pip install "msgbuzz[supabase] @ git+https://github.com/akromkhasani/msgbuzz.git@v0.6.0"
pip install "msgbuzz[pgmq] @ git+https://github.com/akromkhasani/msgbuzz.git@v0.6.0"
pip install "msgbuzz[redis] @ git+https://github.com/akromkhasani/msgbuzz.git@v0.6.0"
```

Or install all optional backends at once:

```bash
pip install "msgbuzz[all] @ git+https://github.com/akromkhasani/msgbuzz.git@v0.6.0"
```

## Usage

See folder: `examples`

## Scaling Consumers

Increase the number of consumers of each subscription to improve performance.

You could do this by:
1. Running the consumer file (e.g.: `receive.py` in the examples folder) multiple times.
2. Use Supervisor and set numprocs to a number larger than one.
