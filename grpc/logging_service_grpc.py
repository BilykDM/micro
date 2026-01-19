from concurrent import futures
import grpc
import logging_pb2
import logging_pb2_grpc

messages_store = {}

class LoggingService(logging_pb2_grpc.LoggingServiceServicer):
    def AddLog(self, request, context):
        msg_uuid = request.uuid
        msg = request.msg

        if msg_uuid in messages_store:
            print(f"[logging-grpc] DUPLICATE ignored: UUID={msg_uuid}, msg={msg}")
            return logging_pb2.LogResponse(status="duplicate")

        messages_store[msg_uuid] = msg
        print(f"[logging-grpc] STORED: UUID={msg_uuid}, msg={msg}")
        return logging_pb2.LogResponse(status="stored")

    def GetLogs(self, request, context):
        msgs = list(messages_store.values())
        print(f"[logging-grpc] Returning messages: {msgs}")
        return logging_pb2.LogsResponse(messages=msgs)


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    logging_pb2_grpc.add_LoggingServiceServicer_to_server(LoggingService(), server)
    server.add_insecure_port("[::]:5201")
    print("[logging-grpc] Server started on port 5201")
    server.start()
    server.wait_for_termination()

    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        print("\n[logging-grpc] Stopped by user")
        server.stop(0)


if __name__ == "__main__":
    serve()
