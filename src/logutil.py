import os, threading, time


class DeliveryLog:
    def __init__(self, path, ident):
        # O enunciado garante que a diretoria existe; criamo-la na mesma
        # para os testes manuais no CORE não falharem por falta dela.
        os.makedirs(os.path.dirname(path), exist_ok=True)
        # Cada execução começa com um log novo. Se usássemos append,
        # as linhas de execuções anteriores pareciam mensagens duplicadas.
        self.f = open(path, "w", buffering=1)
        self.ident = ident
        # O publicador escreve a partir de uma thread por fluxo: o lock
        # impede que duas linhas se misturem no ficheiro.
        self.lock = threading.Lock()
        
    def write(self, topic, msg_id):
        # timestamp_ms é o relógio do sistema (tempo Unix), como pede o
        # enunciado; os intervalos e prazos usam time.monotonic().
        line = "%d %s %s %s\n" % (int(time.time() * 1000), self.ident, topic, msg_id)
        with self.lock:
            self.f.write(line)
            # O log fica disponível logo a seguir a cada entrega, sem esperar
            # que o processo termine.
            self.f.flush()