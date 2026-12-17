from pathlib import Path

import grpc

from client import test_payments as run_payment_demo

SERVER_CERT = Path(__file__).resolve().parent / "certs" / "server.crt"


def test_payments():
    credentials = grpc.ssl_channel_credentials(
        root_certificates=SERVER_CERT.read_bytes()
    )
    run_payment_demo(
        lambda target: grpc.secure_channel(target, credentials),
        target="localhost:50052",
    )


if __name__ == "__main__":
    test_payments()
