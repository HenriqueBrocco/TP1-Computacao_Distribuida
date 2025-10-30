import asyncio
import grpc
from typing import Dict, Set, List, Tuple

import printing_pb2 as pb2
import printing_pb2_grpc as pb2_grpc
from lamport import LamportClock
from google.protobuf import empty_pb2

RELEASED = "RELEASED"
WANTED = "WANTED"
HELD = "HELD"

# Verifica quem tem a prioridade
def _priority(a_ts: int, a_id: int, b_ts: int, b_id: int) -> bool:
    """True se (a_ts, a_id) < (b_ts, b_id)."""
    if a_ts != b_ts:
        return a_ts < b_ts
    return a_id < b_id

class RicartAgrawalaNode(pb2_grpc.MutualExclusionServiceServicer):
    
    # Inicializa a classe
    def __init__(self, node_id: int, listen_host: str, listen_port: int, peers: List[str]):
        self.id = node_id
        self.host = listen_host
        self.port = listen_port
        self.addr = f"{listen_host}:{listen_port}"

        self.clock = LamportClock()
        self.state = RELEASED
        self.request_ts = None  # timestamp do pedido atual
        self.request_number = 0

        # Cria canais para comunicar com os outros nós
        self.peer_addrs = [p for p in peers if not p.endswith(f":{self.port}")]
        self.peer_channels: Dict[str, grpc.aio.Channel] = {}
        self.peer_stubs: Dict[str, pb2_grpc.MutualExclusionServiceStub] = {}

        # Para RA
        self.waiting_grants_from: Set[str] = set()  # de quem ainda espero permissão
        self.deferred_requests: List[Tuple[int, int, str]] = []  # (ts, client_id, callback_addr)

    # Solicita o acesso
    async def RequestAccess(self, request: pb2.AccessRequest, context) -> pb2.AccessReply:
        # Atualiza clock ao receber
        self.clock.on_receive(request.lamport_timestamp)
        requester = request.client_id
        req_ts = request.lamport_timestamp
        cb_addr = request.callback_address

        grant_now = False
        if self.state == RELEASED:
            grant_now = True
        elif self.state == HELD:
            grant_now = False
        elif self.state == WANTED:
            # Prioridade por (ts, id)
            assert self.request_ts is not None
            grant_now = _priority(self.request_ts, self.id, req_ts, requester)

        if grant_now:
            # Concede imediatamente
            self.clock.tick_local()
            return pb2.AccessReply(granted=True, receiver_lamport=self.clock.now())
        else:
            # Deferir: guardo para avisar mais tarde via NotifyGrant
            self.deferred_requests.append((req_ts, requester, cb_addr))
            self.clock.tick_local()
            return pb2.AccessReply(granted=False, receiver_lamport=self.clock.now())

    # Quando terminar o acesso, verifica se tem alguem esperando e libera
    async def ReleaseAccess(self, request: pb2.AccessRelease, context):
        # Atualiza clock e processa fila deferida (se houver)
        self.clock.on_receive(request.lamport_timestamp)
        await self._flush_deferred()
        return empty_pb2.Empty()

    # Notificação dizendo: "pode entrar"
    async def NotifyGrant(self, request: pb2.GrantNotice, context):
        self.clock.on_receive(request.lamport_timestamp)
        return empty_pb2.Empty()

    # Cria clientes para falar com os outros e servidor para falarem com ele
    async def start(self):
        # Cria canais para peers
        for addr in self.peer_addrs:
            ch = grpc.aio.insecure_channel(addr)
            self.peer_channels[addr] = ch
            self.peer_stubs[addr] = pb2_grpc.MutualExclusionServiceStub(ch)

        # Cria o servidor que os outros vão chamar
        server = grpc.aio.server()
        pb2_grpc.add_MutualExclusionServiceServicer_to_server(self, server)
        server.add_insecure_port(f"[::]:{self.port}")
        await server.start()
        print(f"[Node {self.id}] RA server on {self.addr}")
        return server
    
    # RA do lado de quem está pedindo
    async def request_cs(self):
        # Quero entrar na seção crítica
        self.state = WANTED
        self.request_number += 1
        ts = self.clock.on_send()
        self.request_ts = ts

        # Espera a resposta de todos
        self.waiting_grants_from = set(self.peer_addrs)

        req = pb2.AccessRequest(
            client_id=self.id,
            lamport_timestamp=ts,
            request_number=self.request_number,
            callback_address=self.addr,
        )

        async def ask(addr: str):
            for _ in range(3):
                try:
                    reply = await self.peer_stubs[addr].RequestAccess(req, timeout=5.0)
                    self.clock.on_receive(reply.receiver_lamport)
                    if reply.granted and addr in self.waiting_grants_from:
                        self.waiting_grants_from.remove(addr)
                    return
                except Exception as e:
                    await asyncio.sleep(0.3)
            print(f"[Node {self.id}] RequestAccess to {addr} failed after retries.")

        await asyncio.gather(*(ask(a) for a in self.peer_addrs))

        # Espera callbacks (NotifyGrant) dos que negaram
        try:
            await asyncio.wait_for(self._wait_until_all_granted(), timeout=30.0)
        except asyncio.TimeoutError:
            print(f"[Node {self.id}] Timeout esperando grants restantes: {self.waiting_grants_from}")

        self.state = HELD
        print(f"[Node {self.id}] ENTER CS (ts={self.request_ts})")

    # RA do lado de quem está saindo
    async def release_cs(self):
        # Ao sair da seção crítica, avisa e libera os deferidos
        self.state = RELEASED
        ts = self.clock.on_send()
        rel = pb2.AccessRelease(client_id=self.id, lamport_timestamp=ts, request_number=self.request_number)

        async def tell(addr: str):
            try:
                await self.peer_stubs[addr].ReleaseAccess(rel, timeout=5.0)
            except Exception as e:
                print(f"[Node {self.id}] ReleaseAccess to {addr} failed: {e}")

        await asyncio.gather(*(tell(a) for a in self.peer_addrs))
        await self._flush_deferred()
        print(f"[Node {self.id}] LEAVE CS")
        self.request_ts = None

    # Libera a fila, falando que podem acessar
    async def _flush_deferred(self):
        # Ordena por (ts, id) e concede para todos que estavam deferidos
        if not self.deferred_requests:
            return
        self.deferred_requests.sort(key=lambda t: (t[0], t[1]))
        grants = list(self.deferred_requests)
        self.deferred_requests.clear()

        async def call_notify(item):
            req_ts, requester_id, cb_addr = item
            ch = grpc.aio.insecure_channel(cb_addr)
            stub = pb2_grpc.MutualExclusionServiceStub(ch)
            ts = self.clock.on_send()
            notice = pb2.GrantNotice(client_id=self.id, target_client_id=requester_id, lamport_timestamp=ts)
            try:
                await stub.NotifyGrant(notice, timeout=5.0)
            except Exception as e:
                print(f"[Node {self.id}] NotifyGrant to {cb_addr} failed: {e}")
            await ch.close()

        await asyncio.gather(*(call_notify(it) for it in grants))

    # Aguarda a fila ser esvaziada
    async def _wait_until_all_granted(self):
        while self.waiting_grants_from:
            await asyncio.sleep(0.1)

    # Método auxiliar para ser chamado quando recebemos NotifyGrant
    def consume_one_grant(self):
        if self.waiting_grants_from:
            self.waiting_grants_from.pop()