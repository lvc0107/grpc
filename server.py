from concurrent import futures
import threading
import time
import uuid

import grpc
import fintech_pb2
import fintech_pb2_grpc


def log(message):
    print(message, flush=True)


class PaymentServiceServicer(fintech_pb2_grpc.PaymentServiceServicer):
    def __init__(self):
        self._lock = threading.RLock()
        self.balances = {
            "alex": 50000,
            "sam": 25000,
            "jordan": 10000,
        }
        self.transactions = {}
        self.idempotency = {}

    def SendPayment(self, request, context):
        log(
            "[Unary -> Unary] SendPayment "
            f"request: {request.sender_id} -> {request.receiver_id}, "
            f"amount={request.amount_cents} cents"
        )
        payment = self._send_payment(request, context)
        log(f"[Unary -> Unary] response: transaction_id={payment.transaction_id}")
        return payment

    def GetBalance(self, request, context):
        log(f"[Unary -> Unary] GetBalance request: user_id={request.user_id}")
        with self._lock:
            if request.user_id not in self.balances:
                context.abort(grpc.StatusCode.NOT_FOUND, "User not found")
            response = fintech_pb2.BalanceResponse(
                user_id=request.user_id,
                balance_cents=self.balances[request.user_id],
                currency="USD",
            )
            log(
                f"[Unary -> Unary] GetBalance response: "
                f"balance={response.balance_cents} cents"
            )
            return response

    def GetTransaction(self, request, context):
        log(
            "[Unary -> Unary] GetTransaction "
            f"request: transaction_id={request.transaction_id}"
        )
        with self._lock:
            if not request.transaction_id:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "transaction_id is required")
            if request.transaction_id not in self.transactions:
                context.abort(grpc.StatusCode.NOT_FOUND, "Transaction not found")
            response = self.transactions[request.transaction_id]
            log(
                "[Unary -> Unary] GetTransaction "
                f"response: status={fintech_pb2.PaymentStatus.Name(response.status)}"
            )
            return response

    def SendPayments(self, request_iterator, context):
        payments = []
        errors = []
        request_count = 0

        log("[Client stream -> Unary] SendPayments: waiting for request stream")
        for request in request_iterator:
            request_count += 1
            log(
                f"[Client stream -> Unary] received request #{request_count}: "
                f"{request.sender_id} -> {request.receiver_id}, "
                f"{request.amount_cents} cents"
            )
            payment = self._send_payment(request, context)
            payments.append(payment)
            log(
                f"[Client stream -> Unary] processed request #{request_count}: "
                f"transaction_id={payment.transaction_id}"
            )

        response = fintech_pb2.BatchPaymentResponse(
            processed_count=len(payments),
            failed_count=len(errors),
            payments=payments,
            errors=errors,
        )
        log(
            "[Client stream -> Unary] SendPayments: stream complete, "
            f"processed={response.processed_count}, "
            f"failed={response.failed_count}"
        )
        return response

    def WatchTransactions(self, request, context):
        log(
            "[Unary -> Server stream] WatchTransactions "
            f"request: user_id={request.user_id}, limit={request.limit}"
        )
        with self._lock:
            limit = request.limit if request.limit > 0 else 10
            transactions = [
                payment
                for payment in self.transactions.values()
                if payment.sender_id == request.user_id
                or payment.receiver_id == request.user_id
            ]

        selected = transactions[-limit:]
        log(
            "[Unary -> Server stream] WatchTransactions "
            f"found={len(transactions)}, streaming={len(selected)}"
        )
        for index, payment in enumerate(selected, start=1):
            if context.is_active():
                log(
                    f"[Unary -> Server stream] sending response #{index}: "
                    f"{payment.sender_id} -> {payment.receiver_id}, "
                    f"{payment.amount_cents} cents, "
                    f"transaction_id={payment.transaction_id}"
                )
                yield payment
                time.sleep(0.2)
        log("[Unary -> Server stream] WatchTransactions: stream complete")

    def PaymentChat(self, request_iterator, context):
        log(
            "[Bidirectional stream] PaymentChat: channel opened "
            f"(peer={context.peer()})"
        )
        request_count = 0
        for request in request_iterator:
            request_count += 1
            log(
                f"[Bidirectional stream] received request #{request_count}: "
                f"{request.sender_id} -> {request.receiver_id}, "
                f"{request.amount_cents} cents"
            )
            payment = self._send_payment(request, context)
            log(
                f"[Bidirectional stream] sent response #{request_count}: "
                f"transaction_id={payment.transaction_id}"
            )
            yield payment
        log(
            "[Bidirectional stream] PaymentChat: request stream complete "
            f"(processed={request_count})"
        )

    def _send_payment(self, request, context):
        if not request.sender_id or not request.receiver_id:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "sender_id and receiver_id are required")
        if request.amount_cents <= 0:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "Amount must be greater than zero")

        with self._lock:
            if request.sender_id not in self.balances:
                context.abort(grpc.StatusCode.NOT_FOUND, "Sender not found")
            if request.receiver_id not in self.balances:
                context.abort(grpc.StatusCode.NOT_FOUND, "Receiver not found")
            if request.sender_id == request.receiver_id:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "You cannot pay yourself")

            if request.idempotency_key and request.idempotency_key in self.idempotency:
                return self.transactions[self.idempotency[request.idempotency_key]]

            if self.balances[request.sender_id] < request.amount_cents:
                context.abort(grpc.StatusCode.FAILED_PRECONDITION, "Insufficient balance")

            transaction_id = str(uuid.uuid4())
            self.balances[request.sender_id] -= request.amount_cents
            self.balances[request.receiver_id] += request.amount_cents

            payment = fintech_pb2.PaymentResponse(
                transaction_id=transaction_id,
                sender_id=request.sender_id,
                receiver_id=request.receiver_id,
                amount_cents=request.amount_cents,
                note=request.note,
                status=fintech_pb2.PAYMENT_STATUS_COMPLETED,
            )
            self.transactions[transaction_id] = payment
            if request.idempotency_key:
                self.idempotency[request.idempotency_key] = transaction_id
            return payment


def start_server():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    fintech_pb2_grpc.add_PaymentServiceServicer_to_server(
        PaymentServiceServicer(), server
    )
    server.add_insecure_port("[::]:50051")
    server.start()
    log("Venmo gRPC demo running on port 50051...")
    server.wait_for_termination()


if __name__ == "__main__":
    start_server()
