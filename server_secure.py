from concurrent import futures
from pathlib import Path

import grpc
import fintech_pb2_grpc
from server import PaymentServiceServicer, log

CERT_DIR = Path(__file__).resolve().parent / "certs"


def start_server():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    fintech_pb2_grpc.add_PaymentServiceServicer_to_server(
        PaymentServiceServicer(), server
    )

    private_key = (CERT_DIR / "server.key").read_bytes()
    certificate = (CERT_DIR / "server.crt").read_bytes()
    credentials = grpc.ssl_server_credentials(
        ((private_key, certificate),)
    )
    if server.add_secure_port("[::]:50052", credentials) == 0:
        raise RuntimeError("Could not bind TLS gRPC server to port 50052")
    server.start()
    log("Venmo gRPC demo running with TLS on port 50052...")
    server.wait_for_termination()


if __name__ == "__main__":
    start_server()
