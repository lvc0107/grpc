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

Start the server:

```bash
uv run python server.py
```

In another terminal, run the client:

```bash
uv run python client.py
```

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

## Next steps

- Replace the synchronous gRPC server with `grpc.aio` and use `asyncpg` for
  non-blocking PostgreSQL access.
- Run PostgreSQL in a container for local development and testing.
- Persist balances and transactions in PostgreSQL, using database transactions and
  idempotency constraints for payment safety.
