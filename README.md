# Redis Connection Tester

A simple Go utility to test Redis connections and rate limiters.

## Usage

```bash
go run main.go [flags]
```

## Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--redis-addr` | localhost:6379 | Redis server address |
| `--redis-pass` | "" | Redis password |
| `--redis-db` | 0 | Redis database |
| `--list-keys` | false | List all keys matching the pattern |
| `--key-pattern` | * | Pattern for listing keys |
| `--test-rate-limit` | false | Test rate limiter |
| `--rate-limit` | 5.0 | Rate limit (requests per second) |
| `--target` | test-target | Target identifier for rate limiting |
| `--num-requests` | 20 | Number of requests to test rate limiter |

## Examples

Basic connection test:

```bash
go run main.go
```

List all Redis keys:

```bash
go run main.go --list-keys
```

List keys with specific pattern:

```bash
go run main.go --list-keys --key-pattern="*"
```

Test rate limiter:

```bash
go run main.go --test-rate-limit --target="myapp" --rate-limit=5 --num-requests=20
```

Connect to remote Redis:

```bash
go run main.go --redis-addr="10.0.0.1:6379" --redis-pass="password" --list-keys
```
