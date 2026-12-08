#!/usr/bin/env python3
# Testes de sistema da fase 4: três brokers em linha (b1 - b2 - b3), cada um
# com o seu endereço de loopback, ligados pelas chaves peer.
#   python3 -m unittest tests/test_fase4.py -v       (demora cerca de 1 minuto e meio)
import os, sys, time, unittest
from collections import Counter

from tests.test_fase3 import Sistema, free_port, ler
from topics import matches

IPS = {"b1": "127.0.0.1", "b2": "127.0.0.2", "b3": "127.0.0.3"}
VIZINHOS = {"b1": ["b2"], "b2": ["b1", "b3"], "b3": ["b2"]}


class Rede(Sistema):
    def __init__(self):
        super().__init__()
        self.b = {n: (ip, free_port(), free_port()) for n, ip in IPS.items()}

    def ctrl(self, n):
        return "%s:%d" % (self.b[n][0], self.b[n][1])

    def brokers(self, duration, evict_after=5, loss=0.0, count=False):
        for n, (ip, c, d) in self.b.items():
            peers = "".join("peer = %s\n" % self.ctrl(v) for v in VIZINHOS[n])
            conf = self.conf(n, """
                bind = %s
                control_port = %d
                data_port = %d
                duration = %s
                evict_after = %s
                """ % (ip, c, d, duration, evict_after) + peers)
            self.start("broker", n, conf, loss, count)

    def start(self, role, ident, conf, loss=0.0, count=False):
        env = dict(os.environ, CC_LOSS=str(loss), CC_SEED=str(sum(map(ord, ident))))
        if count:
            env["CC_COUNT"] = os.path.join(self.tmp, ident + ".count")
        import subprocess
        usar_wrapper = loss > 0 or count
        from tests.test_fase3 import LOSSY, RUN
        cmd = ([sys.executable, LOSSY] if usar_wrapper else [RUN]) + [role, "--id", ident, "--config", conf]
        err = open(os.path.join(self.tmp, ident + ".err"), "w")
        p = subprocess.Popen(cmd, cwd="/", env=env, stdin=subprocess.DEVNULL,
                             stdout=subprocess.DEVNULL, stderr=err, start_new_session=True)
        err.close()
        self.procs[ident] = p
        return p

    def cliente(self, role, ident, broker, corpo, loss=0.0):
        conf = self.conf(ident, """
            broker_control = %s
            log = {tmp}/%s.log
            """ % (self.ctrl(broker), ident) + corpo)
        return self.start(role, ident, conf, loss)

    def datagramas(self, broker, destino, tipo=1):
        # Datagramas que `broker` enviou para a porta de dados de `destino`.
        path = os.path.join(self.tmp, broker + ".count")
        alvo = self.b[destino][2]
        total = 0
        with open(path) as f:
            for line in f:
                porta, typ, n = map(int, line.split())
                if porta == alvo and typ == tipo:
                    total += n
        return total


class TesteFase4(unittest.TestCase):
    def setUp(self):
        self.r = Rede()
        self.addCleanup(self.r.cleanup)

    def esperado(self, filtros, pubs):
        c = Counter()
        for p in pubs:
            for _, _, t, m in ler(self.r.log(p)):
                if any(matches(f, t) for f in filtros):
                    c[(t, m)] += 1
        return c

    def entregas(self, ident):
        return Counter((t, m) for _, _, t, m in ler(self.r.log(ident)))

    # --- entrega a 0, 1 e 2 brokers de distância, nos dois sentidos -----------
    def test_cadeia_entrega_e_subscricao_tardia(self):
        r = self.r
        r.brokers(duration=24)
        time.sleep(1.0)                       # tempo para as sessões entre brokers
        subs = {
            "s1": ("b1", ["south/* qos=2"]),
            "s2": ("b2", ["north/* qos=2", "south/s1/* qos=1"]),   # filtros sobrepostos
            "s3": ("b3", ["north/station7/* qos=2", "north/station7/temperature qos=1"]),
            "s5": ("b1", ["east/* qos=2"]),                         # ninguém publica
        }
        for ident, (b, fl) in subs.items():
            r.cliente("subscriber", ident, b, "duration = 16\n" + "".join("subscribe = %s\n" % x for x in fl))
        t0 = time.time()
        r.cliente("subscriber", "s4", "b3", """
            duration = 16
            at = 6 subscribe=north/station7/humidity qos=2
            """)
        r.cliente("publisher", "p1", "b1", """
            start_after = 3
            drain = 4
            publish = north/station7/temperature qos=1 count=60 rate=10
            publish = north/station7/humidity qos=2 count=60 rate=10
            publish = north/s2/pm qos=2 count=30 rate=10
            """)
        r.cliente("publisher", "p2", "b3", """
            start_after = 3
            drain = 4
            publish = south/s1/pm qos=2 count=40 rate=10
            """)
        r.wait_all(timeout=60)
        for ident, (b, fl) in subs.items():
            filtros = [x.split()[0] for x in fl]
            self.assertEqual(self.entregas(ident), self.esperado(filtros, ["p1", "p2"]),
                             "%s: registo diferente do esperado" % ident)
        self.assertEqual(len(self.entregas("s5")), 0)

        # s4 subscreveu a meio, num broker a dois saltos do publicador
        pub = {m: ts for ts, _, t, m in ler(r.log("p1")) if t.endswith("humidity")}
        got = {m for _, _, t, m in ler(r.log("s4"))}
        quando = (t0 + 6) * 1000
        antes = {m for m, ts in pub.items() if ts < quando - 300}
        depois = {m for m, ts in pub.items() if ts > quando + 1500}
        self.assertTrue(antes and depois)
        self.assertEqual(antes & got, set(), "entrega anterior à subscrição")
        self.assertTrue(depois <= got, "faltam publicações depois da subscrição")
        self.assertEqual(len(ler(r.log("s4"))), len(got), "s4 com repetidos")

    # --- custo por ligação: com flooding, tudo passa em todas as ligações -----
    def test_custo_por_ligacao_flooding(self):
        r = self.r
        r.brokers(duration=16, count=True)
        time.sleep(1.0)
        r.cliente("subscriber", "s1", "b3", "duration = 12\nsubscribe = north/station7/* qos=2\n")
        r.cliente("publisher", "p1", "b1", """
            start_after = 2
            drain = 3
            publish = north/station7/temperature qos=2 count=40 rate=20
            publish = west/w1/pm qos=2 count=40 rate=20
            """)
        r.wait_all(timeout=40)
        self.assertEqual(self.entregas("s1"), self.esperado(["north/station7/*"], ["p1"]))
        l12 = r.datagramas("b1", "b2")
        l23 = r.datagramas("b2", "b3")
        print("\n  DATA b1->b2: %d, b2->b3: %d (publicadas: 80, subscritas: 40)" % (l12, l23))
        # seguem as 80, mesmo as 40 que ninguém subscreveu; nada volta para trás
        self.assertTrue(80 <= l12 <= 84, l12)
        self.assertTrue(80 <= l23 <= 84, l23)
        self.assertEqual(r.datagramas("b2", "b1"), 0)
        self.assertEqual(r.datagramas("b3", "b2"), 0)

    # --- depois de um cancelamento, o subscritor deixa de receber -------------
    def test_cancelamento_num_broker_distante(self):
        r = self.r
        r.brokers(duration=18, count=True)
        time.sleep(1.0)
        r.cliente("subscriber", "s1", "b3", """
            duration = 14
            subscribe = north/station7/humidity qos=2
            at = 6 unsubscribe=north/station7/humidity
            """)
        r.cliente("publisher", "p1", "b1", """
            start_after = 3
            drain = 3
            publish = north/station7/humidity qos=2 count=80 rate=10
            """)
        r.wait_all(timeout=40)
        entregues = len(ler(r.log("s1")))
        l12 = r.datagramas("b1", "b2")
        print("\n  entregues: %d de 80; DATA b1->b2: %d" % (entregues, l12))
        self.assertGreater(entregues, 5)
        self.assertLess(entregues, 70)
        # com flooding, os brokers continuam a trocar as 80
        self.assertTrue(80 <= l12 <= 84, l12)

    # --- G1 e G2 através de três brokers com perda de pacotes -----------------
    def test_tres_brokers_com_perda(self):
        r = self.r
        r.brokers(duration=36, loss=0.10)
        time.sleep(1.0)
        r.cliente("subscriber", "s1", "b3", "duration = 30\nsubscribe = north/station7/* qos=2\n", loss=0.10)
        r.cliente("publisher", "p1", "b1", """
            start_after = 3
            drain = 15
            publish = north/station7/temperature qos=1 count=100 rate=20
            publish = north/station7/humidity qos=2 count=100 rate=20
            """, loss=0.10)
        r.wait_all(timeout=80)
        got = self.entregas("s1")
        esp = self.esperado(["north/station7/*"], ["p1"])
        self.assertEqual(set(got), set(esp), "falta alguma publicação")
        g2 = [n for (t, m), n in got.items() if t.endswith("humidity")]
        self.assertEqual(len(g2), 100)
        self.assertTrue(all(n == 1 for n in g2), "G2 com duplicados")
        dup = sum(n - 1 for (t, m), n in got.items() if t.endswith("temperature"))
        print("\n  G1 através de 3 brokers: %d repetições em 100" % dup)


if __name__ == "__main__":
    unittest.main()