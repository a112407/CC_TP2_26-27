from collections import deque

# Nº máximo de chaves recordadas por tabela de duplicados.
# Um duplicado só aparece por retransmissão, ou seja, dentro de poucos RTO
# depois do original: bem dentro desta janela. Por outro lado, 65536 é muito
# menor do que 2**32, por isso um número de sequência já foi esquecido muito
# antes de o contador dar a volta e o reutilizar. Dar a volta é inofensivo.
DEDUP_WINDOW = 65536


class BoundedSet:
    # Conjunto de capacidade fixa. Quando enche, esquece a chave mais antiga
    # (FIFO), por isso a memória nunca cresce com a duração da execução.

    def __init__(self, capacity=DEDUP_WINDOW):
        self.cap = capacity
        self.keys = set()
        self.order = deque()

    def __len__(self):
        return len(self.keys)

    def __contains__(self, key):
        return key in self.keys

    def add_new(self, key):
        # Devolve True se a chave é nova (e regista-a) e False se já estava.
        if key in self.keys:
            return False
        self.keys.add(key)
        self.order.append(key)
        if len(self.order) > self.cap:
            self.keys.discard(self.order.popleft())
        return True