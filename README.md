# gRPC Microservices: Load Balancing and API Gateway

This project demonstrates a Venmo-style fintech API using gRPC and Protocol Buffers.
All balances and transactions are stored in memory for educational purposes.

## Architecture

```text
Internet
   |
   v
External Load Balancer
   |
   v
API Gateway
   |
   v
Internal Load Balancer
   |
   v
Payments microservice instances
```

gRPC uses HTTP/2 for transport and Protocol Buffers for binary serialization. It is
commonly used for internal service-to-service communication.

## Contract

The `fintech.proto` file defines the `PaymentService` contract:

- Unary request / unary response: `SendPayment`, `GetBalance`, `GetTransaction`
- Client streaming: `SendPayments`
- Server streaming: `WatchTransactions`
- Bidirectional streaming: `PaymentChat`

Monetary values use `int64` cents to avoid decimal rounding errors.

`build.sh` installs the locked dependencies and generates `fintech_pb2.py` plus
`fintech_pb2_grpc.py` from `fintech.proto`.

## Run the demo

Install dependencies and generate the gRPC bindings:

```bash
bash build.sh
```

The original insecure server listens on port `50051`:

```bash
uv run python server.py
```

In another terminal, run the original client:

```bash
uv run python client.py
```

### Optional TLS version

The TLS server listens on port `50052`, separately from the insecure server.
For local development, create a self-signed certificate with `localhost` in its
subject alternative names. The private key and certificate are ignored by Git:

```bash
mkdir -p certs
openssl req -x509 -newkey rsa:2048 -nodes \
  -keyout certs/server.key \
  -out certs/server.crt \
  -days 365 \
  -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"
```

In one terminal, start the TLS server:

```bash
uv run python server_secure.py
```

In another terminal, run the TLS client, which trusts `certs/server.crt` and
connects to port `50052`:

```bash
uv run python client_secure.py
```

### Managing certificates in production

Do not use the self-signed development certificate or commit certificates/private
keys to source control, container images, or logs. In production, obtain the
server certificate from a trusted public CA or your organization's PKI, with
the service DNS name in its Subject Alternative Name (SAN). Keep the private
key in a secrets manager or platform secret store, grant access only to the
service identity, and mount/inject it at runtime as a read-only secret. Protect
it at rest and in transit, rotate it automatically before expiry, and monitor
renewal failures and expiration.

Configure clients to trust the issuing CA (or an explicitly managed trust
bundle), not the server's private key. Keep trust bundles separate from private
keys and update them through your normal deployment/configuration process.
Restrict production network access to the TLS listener; use a TLS-capable
load balancer or ingress only when its TLS termination and any upstream
encryption are part of the security design. For mutual TLS, configure and
validate client certificates on the server as well.

The demo users are `alex`, `sam`, and `jordan`.

## Testing the four gRPC modes

The demo client exercises all four gRPC communication patterns. No implementation
changes are needed; start the server and run the client.

```bash
uv run python server.py
```

In a second terminal:

```bash
uv run python client.py
```

The output demonstrates each mode:

1. **Unary request, unary response:** Shows Alex's initial balance, sends one payment,
   retrieves that transaction, and prints both final balances.
2. **Client streaming, unary response:** Sends eight payment requests, one at a time,
   then prints the single batch summary response.
3. **Bidirectional streaming:** Sends eight payments and prints each response as it
   arrives, while the server logs each incoming request.
4. **Unary request, server streaming:** Requests Alex's transaction history and prints
   each payment message returned by the server.

The server terminal also prints detailed RPC logs:

- Unary RPCs show the received request and returned response.
- Client streaming shows each request as it arrives and the final batch result.
- Server streaming shows the filter, number of matches, and each streamed response.
- Bidirectional streaming shows each request and response while the stream is open.

The client pauses briefly between streamed requests, and the server pauses between
server-streamed responses so the message-by-message flow is easier to observe. Each
client run uses fresh idempotency keys, so running it again creates a new set of demo
transactions.

## gRPC Load Balancing and Long-Lived Connections

gRPC runs over HTTP/2. A single long-lived connection can carry many RPC calls at
once, so a TCP (Layer 4) load balancer distributes connections, not individual RPCs.
If a client or API Gateway keeps one connection to a backend instance, that instance
may receive most or all of the calls on that connection while other replicas remain
underused.

Streaming makes this affinity more visible: a stream is tied to the backend selected
when the RPC starts and remains there until it ends. A load balancer cannot move an
active stream to another instance.

### How to distribute traffic

- Use a gRPC-aware Layer 7 proxy or gateway that terminates HTTP/2 and routes new RPCs
  to healthy backend instances. This can distribute unary calls individually; each
  streaming RPC still stays on its selected backend for its lifetime.
- Use client-side load balancing with service discovery that returns all backend
  addresses. A policy such as `round_robin` can distribute new RPCs across instances;
  long-lived streams remain pinned to the selected instance.
- Apply health checks and graceful shutdown so an instance being removed stops
  receiving new RPCs while existing calls are allowed to finish when possible.
- Bound stream and connection lifetimes when appropriate. For reconnects, implement
  application-level resume (for example, a last-seen transaction ID or cursor), since
  gRPC does not migrate an active stream automatically.

In short, balance at the RPC level when routing new calls, and design long-running
streams to reconnect and resume if their backend becomes unavailable.


## 7. gRPC Infrastructure and Load Balancing

### A. NGINX as a Reverse Proxy / Layer 7 Load Balancer (`nginx.conf`)
NGINX sits in front of the microservice instances, receives HTTP/2 traffic, and
distributes incoming gRPC calls across available replicas.

```nginx
events {
    worker_connections 1024;
}

http {
    # Define the payment service replica group
    upstream payments_backend {
        # Load-balancing strategy (least_conn or round_robin by default)
        least_conn;

        server payments-1:50051;
        server payments-2:50051;
        server payments-3:50051;
        server payments-4:50051;
        server payments-5:50051;
    }

    server {
        # Listen for HTTP/2 gRPC traffic
        listen 50051 http2;

        location / {
            # Forward gRPC traffic to the backend group
            grpc_pass grpc://payments_backend;

            # Timeouts for long-running calls
            grpc_read_timeout 60s;
            grpc_send_timeout 60s;
        }
    }
}
```

---

### B. Local Setup with Five Replicas (`docker-compose.yml`)
Run NGINX as a load balancer and scale the payment microservice to five instances
with one command: `docker compose up --scale payments-service=5`.

```yaml
version: '3.8'

services:
  # Layer 7 load balancer
  nginx-lb:
    image: nginx:alpine
    ports:
      - "50051:50051"
    volumes:
      - ./nginx.conf:/etc/nginx/nginx.conf:ro
    depends_on:
      - payments-service

  # Horizontally scalable gRPC microservice
  payments-service:
    build: ./payments
    command: python server.py
    deploy:
      replicas: 5
    expose:
      - "50051"
```

*(Note: With Docker Compose's internal DNS, use `server payments-service:50051;` in the
NGINX `upstream` instead of fixed names such as `payments-1` through `payments-5`.
Docker will resolve the service name to the available container IPs.)*

### C. Production Scaling with Kubernetes (`payments-k8s.yaml`)
In Kubernetes, a **Headless Service** (`clusterIP: None`) can expose the replica
addresses for gRPC clients to discover and use with client-side load balancing.

```yaml
# 1. Deployment with five initial replicas
apiVersion: apps/v1
kind: Deployment
metadata:
  name: payments-deployment
spec:
  replicas: 5
  selector:
    matchLabels:
      app: payments
  template:
    metadata:
      labels:
        app: payments
    spec:
      containers:
      - name: payments-grpc
        image: your-user/payments-grpc:latest
        ports:
        - containerPort: 50051
---
# 2. Headless Service (returns replica IPs through internal DNS)
apiVersion: v1
kind: Service
metadata:
  name: payments-service
spec:
  clusterIP: None  # Required for client-side gRPC load balancing
  selector:
    app: payments
  ports:
  - port: 50051
    targetPort: 50051
---
# 3. Horizontal Pod Autoscaler (HPA): scale from 5 to 15 replicas based on CPU
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: payments-hpa
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: payments-deployment
  minReplicas: 5
  maxReplicas: 15
  metrics:
  - type: Resource
    resource:
      name: cpu
      target:
        type: Utilization
        averageUtilization: 70
```

#### Connecting a Python client to this Kubernetes service
In the API Gateway or client, use the `dns:///` target so gRPC can resolve the
Headless Service addresses and apply `round_robin` as the HPA scales the pods:

```python
options = [('grpc.lb_policy_name', 'round_robin')]
channel = grpc.insecure_channel(
    'dns:///payments-service:50051',
    options=options,
)
```

## Next steps

- Replace the synchronous gRPC server with `grpc.aio` and use `asyncpg` for
  non-blocking PostgreSQL access.
- Run PostgreSQL in a container for local development and testing.
- Persist balances and transactions in PostgreSQL, using database transactions and
  idempotency constraints for payment safety.
