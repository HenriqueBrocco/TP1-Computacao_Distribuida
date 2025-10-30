import time
import argparse
from concurrent import futures
import grpc

import printing_pb2 as pb2
import printing_pb2_grpc as pb2_grpc

# Classe para realizar a impressão da mensagem simulando uma latência
class PrintingService(pb2_grpc.PrintingServiceServicer):
    def SendToPrinter(self, request, context):
        time.sleep(3)  # simula latência
        line = f"[TimeStamp:{request.lamport_timestamp}] Cliente {request.client_id} -> {request.message_content} (Req #{request.request_number})"
        print(line, flush=True)
        return pb2.PrintResponse(
            success=True,
            confirmation_message=f"Impresso: {line}",
            lamport_timestamp=request.lamport_timestamp,
        )

# Cria o servidor gRPC
def serve(port: int):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
    pb2_grpc.add_PrintingServiceServicer_to_server(PrintingService(), server)
    server.add_insecure_port(f"[::]:{port}")
    server.start()
    print(f"Printer server on :{port}")
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        server.stop(0)

# Para permitir a chamada inicializadora sem especificar a porta
if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=50051)
    args = parser.parse_args()
    serve(args.port)