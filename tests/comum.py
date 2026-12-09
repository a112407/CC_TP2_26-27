# Infraestrutura partilhada pelos testes de sistema: arranca brokers,
# publicadores e subscritores como processos reais (pelo run.sh, ou pelo
# lossy_main.py quando é preciso perder ou contar datagramas) e lê os registos.
# Com n brokers, cada um tem o seu endereço de loopback (127.0.0.1, .2, .3) e
# ficam ligados em linha pelas chaves peer: b1 - b2 - b3.
import os, signal, socket, subprocess, sys, tempfile, time, unittest
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUN = str(ROOT / "run.sh")
LOSSY = str(ROOT / "tests" / "lossy_main.py")
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))
from topics import matches          # noqa: E402
from verify_logs import load        # noqa: E402


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def ler(path):
    # Usa o mesmo parser do verify_logs: uma linha fora do formato
    # '<ms> <id> <tópico> <message_id>' faz falhar o teste.
    entradas, invalidas, _ = load(path)
    if invalidas:
        raise AssertionError("%s: linha fora do formato: %r" % (path, invalidas[0]))
    return entradas


class Sistema:
    def __init__(self, n_brokers=1):
        self.tmp = tempfile.mkdtemp(prefix="cc_tp2_")
        self.procs = {}
        nomes = ["b%d" % i for i in range(1, n_brokers + 1)]
        self.b = {n: ("127.0.0.%d" % i, free_port(), free_port()) for i, n in enumerate(nomes, 1)}
        self.vizinhos = {n: [v for v in nomes if abs(nomes.index(v) - nomes.index(n)) == 1]
                         for n in nomes}

    def ctrl(self, broker):
        ip, c, _ = self.b[broker]
        return "%s:%d" % (ip, c)

    def log(self, ident):
        return os.path.join(self.tmp, ident + ".log")

    def _conf(self, ident, texto):
        path = os.path.join(self.tmp, ident + ".conf")
        with open(path, "w") as f:
            f.write(texto)
        return path

    def start(self, role, ident, conf, loss=0.0, count=False):
        env = dict(os.environ, CC_LOSS=str(loss), CC_SEED=str(sum(map(ord, ident))))
        if count:
            env["CC_COUNT"] = os.path.join(self.tmp, ident + ".count")
        cmd = ([sys.executable, LOSSY] if loss > 0 or count else [RUN]) \
            + [role, "--id", ident, "--config", conf]
        err = open(os.path.join(self.tmp, ident + ".err"), "w")
        # Grupo de processos próprio, para o SIGSTOP/SIGCONT ao grupo (secção 5.2).
        p = subprocess.Popen(cmd, cwd="/", env=env, stdin=subprocess.DEVNULL,
                             stdout=subprocess.DEVNULL, stderr=err, start_new_session=True)
        err.close()
        self.procs[ident] = p
        return p

    def brokers(self, duration, evict_after=5, loss=0.0, count=False):
        for n, (ip, c, d) in self.b.items():
            peers = "".join("peer = %s\n" % self.ctrl(v) for v in self.vizinhos[n])
            self.start("broker", n, self._conf(n, "bind = %s\ncontrol_port = %d\ndata_port = %d\n"
                                                  "duration = %s\nevict_after = %s\n%s"
                                               % (ip, c, d, duration, evict_after, peers)),
                       loss, count)
        # Tempo para os brokers ficarem à escuta e, com vários, para as sessões entre eles.
        time.sleep(0.5 if len(self.b) == 1 else 1.0)

    def cliente(self, role, ident, broker, corpo, loss=0.0):
        texto = "broker_control = %s\nlog = %s\n%s" % (self.ctrl(broker), self.log(ident), corpo)
        return self.start(role, ident, self._conf(ident, texto), loss)

    def subscritor(self, ident, broker, duration, linhas, loss=0.0):
        # linhas: valores das chaves subscribe/at, ex. ["subscribe = north/* qos=2"]
        return self.cliente("subscriber", ident, broker,
                            "duration = %s\n%s\n" % (duration, "\n".join(linhas)), loss)

    def publicador(self, ident, broker, start_after, drain, fluxos, loss=0.0):
        # fluxos: valores da chave publish, ex. ["north/s1/pm qos=2 count=40 rate=20"]
        corpo = "start_after = %s\ndrain = %s\n" % (start_after, drain) \
            + "".join("publish = %s\n" % f for f in fluxos)
        return self.cliente("publisher", ident, broker, corpo, loss)

    def datagramas(self, origem, destino, tipo=1):
        # Datagramas (tipo 1 = DATA) que o broker `origem` enviou para a porta
        # de dados do broker `destino`. Exige brokers(count=True).
        alvo, total = self.b[destino][2], 0
        with open(os.path.join(self.tmp, origem + ".count")) as f:
            for line in f:
                porta, typ, n = map(int, line.split())
                if porta == alvo and typ == tipo:
                    total += n
        return total

    def wait_all(self, timeout=60):
        end = time.time() + timeout
        for ident, p in self.procs.items():
            try:
                p.wait(max(0.1, end - time.time()))
            except subprocess.TimeoutExpired:
                raise AssertionError("o processo %s não terminou sozinho" % ident)

    def cleanup(self):
        for p in self.procs.values():
            for sig in (signal.SIGCONT, signal.SIGKILL):
                try:
                    os.killpg(p.pid, sig)
                except (ProcessLookupError, PermissionError):
                    pass
            try:
                p.wait(2)
            except subprocess.TimeoutExpired:
                pass


class TesteSistema(unittest.TestCase):
    # Base dos testes de sistema: self.rede(n) cria o sistema e garante a limpeza.

    def rede(self, n_brokers=1):
        self.s = Sistema(n_brokers)
        self.addCleanup(self.s.cleanup)
        return self.s

    def entregas(self, ident):
        # (tópico, message_id) -> nº de vezes que ficou no registo de `ident`.
        return Counter((t, m) for _, _, t, m in ler(self.s.log(ident)))

    def esperado(self, filtros, pubs):
        # O que os publicadores dizem ter publicado e corresponde a algum filtro.
        return Counter((t, m) for p in pubs for _, _, t, m in ler(self.s.log(p))
                       if any(matches(f, t) for f in filtros))

    def confere(self, subs, pubs):
        # subs: id -> linhas "subscribe = <filtro> qos=<n>". Cada subscritor tem
        # exatamente uma cópia de cada publicação que os seus filtros pedem.
        for ident, linhas in subs.items():
            filtros = [x.split("=", 1)[1].split()[0] for x in linhas]
            self.assertEqual(self.entregas(ident), self.esperado(filtros, pubs),
                             "%s: o registo não coincide com o esperado" % ident)