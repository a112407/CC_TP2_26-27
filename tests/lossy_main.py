#!/usr/bin/env python3
# Arranca um papel (broker/publisher/subscriber) a deitar fora, ao acaso, uma
# fração dos datagramas UDP que ele envia, e/ou a contá-los. Serve para testar
# a fiabilidade e medir o custo por ligação sem tc/netem e sem tocar no código
# do sistema. Só usa variáveis de ambiente:
#   CC_LOSS   probabilidade de perda (0..1)       CC_SEED   semente
#   CC_COUNT  ficheiro onde, no fim, escreve "porta_destino tipo n" por linha
#             (tipo 1 = DATA, tipo 2 = ACK), contando os datagramas enviados
import atexit, os, random, runpy, socket, sys

SRC = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
loss = float(os.environ.get("CC_LOSS", "0"))
rng = random.Random(int(os.environ.get("CC_SEED", "1")))
count_path = os.environ.get("CC_COUNT")
counts = {}
_Real = socket.socket


class Lossy(_Real):
    def sendto(self, data, *args):
        if self.type == socket.SOCK_DGRAM:
            if count_path and data:
                key = (args[-1][1], data[0])
                counts[key] = counts.get(key, 0) + 1
            if rng.random() < loss:
                return len(data)
        return super().sendto(data, *args)


def write_counts():
    if count_path:
        with open(count_path, "w") as f:
            for (port, typ), n in sorted(counts.items()):
                f.write("%d %d %d\n" % (port, typ, n))


atexit.register(write_counts)
socket.socket = Lossy
sys.path.insert(0, SRC)
sys.argv = [os.path.join(SRC, "main.py")] + sys.argv[1:]
runpy.run_path(sys.argv[0], run_name="__main__")