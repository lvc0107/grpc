import time
import uuid

import grpc
import fintech_pb2
import fintech_pb2_grpc


def format_money(amount_cents):
    return f"${amount_cents / 100:.2f}"


def stream_requests(mode, requests):
    for index, request in enumerate(requests, start=1):
        print(
            f"[CLIENT][{mode}] Sending request #{index}: "
            f"{request.sender_id} -> {request.receiver_id}, "
            f"{format_money(request.amount_cents)} ({request.note})",
            flush=True,
        )
        yield request
        time.sleep(0.25)
    print(f"[CLIENT][{mode}] Finished sending requests", flush=True)


def test_payments(channel_factory=grpc.insecure_channel, target="localhost:50051"):
    run_id = uuid.uuid4().hex[:8]
    print("=" * 60)
    print("UNARY REQUEST -> UNARY RESPONSE")
    print("=" * 60)
    with channel_factory(target) as channel:
        stub = fintech_pb2_grpc.PaymentServiceStub(channel)

        print("[CLIENT] Sending GetBalance for alex")
        alex = stub.GetBalance(fintech_pb2.GetBalanceRequest(user_id="alex"))
        print(f"Alex's initial balance: {format_money(alex.balance_cents)}")

        print("[CLIENT] Sending one SendPayment request")
        payment = stub.SendPayment(
            fintech_pb2.SendPaymentRequest(
                sender_id="alex",
                receiver_id="sam",
                amount_cents=1250,
                note="Dinner last night",
                idempotency_key=f"{run_id}-unary",
            )
        )
        print(
            f"Payment sent: {payment.transaction_id} | "
            f"{payment.sender_id} -> {payment.receiver_id} | "
            f"{format_money(payment.amount_cents)}"
        )

        print("[CLIENT] Sending GetTransaction for the returned transaction ID")
        transaction = stub.GetTransaction(
            fintech_pb2.GetTransactionRequest(transaction_id=payment.transaction_id)
        )
        status = fintech_pb2.PaymentStatus.Name(transaction.status)
        print(
            f"Transaction retrieved: {status} | "
            f"Note: {transaction.note}"
        )

        alex = stub.GetBalance(fintech_pb2.GetBalanceRequest(user_id="alex"))
        sam = stub.GetBalance(fintech_pb2.GetBalanceRequest(user_id="sam"))
        print(f"Alex's final balance: {format_money(alex.balance_cents)}")
        print(f"Sam's final balance: {format_money(sam.balance_cents)}")

        print("=" * 60)
        print("CLIENT STREAMING -> UNARY RESPONSE")
        print("=" * 60)
        batch_requests = [
            fintech_pb2.SendPaymentRequest(
                sender_id="alex",
                receiver_id="jordan",
                amount_cents=100 + index * 25,
                note=f"Client stream payment {index}",
                idempotency_key=f"{run_id}-batch-{index}",
            )
            for index in range(1, 9)
        ]
        print("[CLIENT] Opening SendPayments request stream (8 payments)")
        batch = stub.SendPayments(stream_requests("CLIENT STREAM", batch_requests))
        print(
            f"Batch result: {batch.processed_count} processed, "
            f"{batch.failed_count} failed"
        )

        print("=" * 60)
        print("BIDIRECTIONAL STREAMING")
        print("=" * 60)
        chat_requests = [
            fintech_pb2.SendPaymentRequest(
                sender_id="jordan" if index % 2 else "sam",
                receiver_id="sam" if index % 2 else "jordan",
                amount_cents=100 + index * 10,
                note=f"Bidirectional payment {index}",
                idempotency_key=f"{run_id}-chat-{index}",
            )
            for index in range(1, 9)
        ]
        print("[CLIENT] Opening PaymentChat stream (8 payments)")
        for index, chat_payment in enumerate(
            stub.PaymentChat(stream_requests("BIDIRECTIONAL", chat_requests)),
            start=1,
        ):
            print(
                f"[CLIENT][BIDIRECTIONAL] Received response #{index}: "
                f"{chat_payment.sender_id} -> {chat_payment.receiver_id} | "
                f"{format_money(chat_payment.amount_cents)} | "
                f"transaction_id={chat_payment.transaction_id}",
                flush=True,
            )
        print("[CLIENT] PaymentChat stream complete")

        print("=" * 60)
        print("UNARY REQUEST -> SERVER STREAMING")
        print("=" * 60)
        print("[CLIENT] Sending one WatchTransactions request")
        print("[CLIENT] Receiving up to 20 transaction messages:")
        for index, streamed_payment in enumerate(
            stub.WatchTransactions(
                fintech_pb2.WatchTransactionsRequest(user_id="alex", limit=20)
            ),
            start=1,
        ):
            print(
                f"[CLIENT][SERVER STREAM] Received message #{index}: "
                f"{streamed_payment.sender_id} -> {streamed_payment.receiver_id} | "
                f"{format_money(streamed_payment.amount_cents)} | "
                f"transaction_id={streamed_payment.transaction_id}",
                flush=True,
            )
        print("[CLIENT] WatchTransactions stream complete")


if __name__ == "__main__":
    test_payments()
