class LamportClock:
    # Inicializador
    def __init__(self, start=0):
        self.clock = int(start)

    # Atualiza o valor do tick
    def tick_local(self):
        self.clock += 1
        return self.clock

    # Ao enviar a mensagem, atualiza o valor do time stamp e retorna ao cliente
    def on_send(self):
        self.clock += 1
        return self.clock

    # Ao receber uma mensagem, compara o tempo da mensagem recebida com o dele e pega o maior +1, para garantir a ordem
    def on_receive(self, ts_remote: int):
        self.clock = max(self.clock, int(ts_remote)) + 1
        return self.clock

    # Pega o valor do relogio atual
    def now(self):
        return self.clock