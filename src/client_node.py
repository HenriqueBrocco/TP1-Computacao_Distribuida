import argparse
import asyncio
import random
import grpc

import printing_pb2 as pb2
import printing_pb2_grpc as pb2_grpc
from ricart_agrawala import RicartAgrawalaNode
from lamport import LamportClock
from google.protobuf import empty_pb2

# Classe que representa um cliente
class ClientApp:
    
    # Inicializa a classe
    def __init__(self, client_id: int, printer_addr: str, listen_port: int, peers: list[str]):
        self.id = client_id
        self.printer_addr = printer_addr
        self.listen_port = listen_port
        self.listen_host = "localhost"
        self.peers = peers
        self.clock = LamportClock()
        self.ra = RicartAgrawalaNode(client_id, self.listen_host, listen_port, peers)
        self.req_no = 0

    # Inicializa a execução do cliente
    async def run(self):
        # Inicia servidor RA
        server = await self.ra.start()

        # Canal para o servidor burro
        printer_ch = grpc.aio.insecure_channel(self.printer_addr)
        printer = pb2_grpc.PrintingServiceStub(printer_ch)

        # Loop de trabalho
        try:
            while True:
                # Exibe uma mensagem simples
                print(f"[Cliente {self.id}] estado={self.ra.state} clock={self.clock.now()} waiting={len(self.ra.waiting_grants_from)}")
                await asyncio.sleep(random.uniform(1.0, 2.5))
                # Pedir acesso a seção crítica
                await self.ra.request_cs()
                # Entrou na seção crítica
                self.req_no += 1
                ts = self.clock.on_send()
                msg = f"Olá! Sou o cliente {self.id} (RA)"
                try:
                    resp = await printer.SendToPrinter(pb2.PrintRequest(
                        client_id=self.id,
                        message_content=msg,
                        lamport_timestamp=ts,
                        request_number=self.req_no
                    ), timeout=5.0)
                    self.clock.on_receive(resp.lamport_timestamp)
                    print(f"[Cliente {self.id}] print ok ts_local={self.clock.now()} req#{self.req_no}")
                except Exception as e:
                    print(f"[Cliente {self.id}] print erro: {e}")
                # Libera a seção crítica
                await self.ra.release_cs()
        except KeyboardInterrupt:
            pass
        finally:
            await printer_ch.close()
            await server.stop(0)

# Para associar corretamente
orig_notify = RicartAgrawalaNode.NotifyGrant
async def _notify_patch(self, request, context):
    self.clock.on_receive(request.lamport_timestamp)
    
    # Remove quem concedeu
    granter_id = request.client_id
    try:
        granter_addr = getattr(self, "id_to_addr", {}).get(granter_id)
        if granter_addr and granter_addr in self.waiting_grants_from:
            self.waiting_grants_from.remove(granter_addr)
        else:
            self.consume_one_grant()
    except Exception:
        self.consume_one_grant()
    return empty_pb2.Empty()
RicartAgrawalaNode.NotifyGrant = _notify_patch

# Para permitir a chamada inicializadora
if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", type=int, required=True)
    ap.add_argument("--server", type=str, default="localhost:50051")
    ap.add_argument("--port", type=int, required=True)  # porta onde este cliente ouvirá outros
    ap.add_argument("--clients", type=str, required=True, help="lista separada por vírgula de host:port de TODOS os clientes (incluindo este)")
    args = ap.parse_args()

    peers = [p.strip() for p in args.clients.split(",") if p.strip()]

    id_to_addr = {1: "localhost:50052", 2: "localhost:50053", 3: "localhost:50054"}

    app = ClientApp(args.id, args.server, args.port, peers)

    app.ra.id_to_addr = id_to_addr
    asyncio.run(app.run())