#!/usr/bin/env python3
# Testes de sistema da fase 3. Cada teste lança o broker, o publicador e os
# subscritores como processos reais (pelo run.sh, ou pelo lossy_main.py quando
# é preciso perder datagramas) e verifica os registos, como o banco de testes.
#   python3 -m unittest tests/test_fase3.py -v       (demora cerca de 1 minuto e meio)
import os, random, signal, socket, subprocess, sys, tempfile, textwrap, time, unittest
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUN = str(ROOT / "run.sh")
LOSSY = str(ROOT / "tests" / "lossy_main.py")
sys.path.insert(0, str(ROOT / "src"))
from topics import matches


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


class Sistema:
    def __init__(self):
        self.tmp = tempfile.mkdtemp(prefix="cc_tp2_")
        self.cport, self.dport = free_port(), free_port()
        self.procs = {}

    def conf(self, name, text):
        path = os.path.join(self.tmp, name + ".conf")
        with open(path, "w") as f:
            f.write(textwrap.dedent(text).format(tmp=self.tmp, c=self.cport, d=self.dport))
        return path

    def log(self, ident):
        return os.path.join(self.tmp, ident + ".log")

    def broker(self, duration, evict_after=5, loss=0.0):
        c = self.conf("broker", """
            bind = 127.0.0.1
            control_port = {c}
            data_port = {d}
            duration = %s
            evict_after = %s
            """ % (duration, evict_after))
        return self.start("broker", "b1", c, loss)

    def start(self, role, ident, conf, loss=0.0):
        env = dict(os.environ, CC_LOSS=str(loss), CC_SEED=str(sum(map(ord, ident))))
        cmd = ([sys.executable, LOSSY] if loss > 0 else [RUN]) + [role, "--id", ident, "--config", conf]
        err = open(os.path.join(self.tmp, ident + ".err"), "w")
        p = subprocess.Popen(cmd, cwd="/", env=env, stdin=subprocess.DEVNULL,
                             stdout=subprocess.DEVNULL, stderr=err, start_new_session=True)
        err.close()
        self.procs[ident] = p
        return p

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


def ler(path):
    out = []
    with open(path) as f:
        for line in f:
            ts, ident, topic, mid = line.split()
            out.append((int(ts), ident, topic, mid))
    return out


class TesteSistema(unittest.TestCase):
    def setUp(self):
        self.s = Sistema()
        self.addCleanup(self.s.cleanup)

    def entregas(self, ident):
        return Counter((t, m) for _, _, t, m in ler(self.s.log(ident)))

    def esperado(self, filtros, pub="p1"):
        return Counter((t, m) for _, _, t, m in ler(self.s.log(pub))
                       if any(matches(f, t) for f in filtros))

    # --- fan-out, seletividade e uma só cópia com filtros sobrepostos ---------
    def test_fanout_seletividade_copia_unica(self):
        s = self.s
        s.broker(duration=14)
        time.sleep(0.5)
        subs = {
            # filtros sobrepostos, qos misto: cada publicação uma só vez
            "s1": ["north/station7/temperature qos=1", "north/station7/* qos=1", "north/* qos=2"],
            "s2": ["south/s1/* qos=2"],
            "s3": ["east/* qos=2"],                      # ninguém publica aqui
            "s4": ["north/station7/humidity qos=2"],     # um só tópico
        }
        for ident, fl in subs.items():
            body = "\n".join("subscribe = " + x for x in fl)
            s.start("subscriber", ident, s.conf(ident, """
                broker_control = 127.0.0.1:{c}
                log = {tmp}/%s.log
                duration = 10
                """ % ident + body + "\n"))
        s.start("publisher", "p1", s.conf("p1", """
            broker_control = 127.0.0.1:{c}
            log = {tmp}/p1.log
            start_after = 2
            drain = 3
            publish = north/station7/temperature qos=1 count=60 rate=20
            publish = north/station7/humidity qos=2 count=40 rate=20
            publish = south/s1/pm qos=2 count=40 rate=20
            publish = west/w1/pm qos=1 count=20 rate=20
            """))
        s.wait_all()
        for ident, fl in subs.items():
            filtros = [x.split()[0] for x in fl]
            esp = self.esperado(filtros)
            got = self.entregas(ident)
            self.assertEqual(got, esp, "%s: o registo não coincide com o esperado" % ident)
        self.assertEqual(len(self.entregas("s3")), 0)
        self.assertEqual(sum(self.entregas("s2").values()), 40)  # nada de north/west

    # --- G1 vs G2 numa rede que perde pacotes ---------------------------------
    def test_g1_g2_com_perda(self):
        s = self.s
        s.broker(duration=24, loss=0.15)
        time.sleep(0.5)
        s.start("subscriber", "s1", s.conf("s1", """
            broker_control = 127.0.0.1:{c}
            log = {tmp}/s1.log
            duration = 20
            subscribe = north/station7/* qos=2
            """), loss=0.15)
        s.start("publisher", "p1", s.conf("p1", """
            broker_control = 127.0.0.1:{c}
            log = {tmp}/p1.log
            start_after = 2
            drain = 10
            publish = north/station7/temperature qos=1 count=150 rate=30
            publish = north/station7/humidity qos=2 count=150 rate=30
            """), loss=0.15)
        s.wait_all(timeout=70)
        got = self.entregas("s1")
        esp = self.esperado(["north/station7/*"])
        # completude nos dois níveis
        self.assertEqual(set(got), set(esp), "falta alguma publicação")
        # G2: nunca repetida
        g2 = [n for (t, m), n in got.items() if t.endswith("humidity")]
        self.assertEqual(len(g2), 150)
        self.assertTrue(all(n == 1 for n in g2), "G2 com duplicados")
        # G1: com perda, acaba por haver pelo menos uma repetição
        dup_g1 = sum(n - 1 for (t, m), n in got.items() if t.endswith("temperature"))
        self.assertGreater(dup_g1, 0, "G1 sem nenhuma repetição: está a eliminar duplicados?")
        print("\n  G1: %d entregas repetidas em 150 publicações" % dup_g1)

    # --- um subscritor que deixa de responder não atrasa os outros -----------
    def test_subscritor_parado_e_expulso(self):
        s = self.s
        evict = 3
        s.broker(duration=26, evict_after=evict)
        time.sleep(0.5)
        for ident in ("s1", "s2"):
            s.start("subscriber", ident, s.conf(ident, """
                broker_control = 127.0.0.1:{c}
                log = {tmp}/%s.log
                duration = 22
                subscribe = north/station7/temperature qos=2
                """ % ident))
        t0 = time.time()
        s.start("publisher", "p1", s.conf("p1", """
            broker_control = 127.0.0.1:{c}
            log = {tmp}/p1.log
            start_after = 2
            drain = 4
            publish = north/station7/temperature qos=2 count=200 rate=20
            """))
        time.sleep(max(0, t0 + 5.0 - time.time()))
        t_stop = time.time()
        os.killpg(s.procs["s2"].pid, signal.SIGSTOP)
        time.sleep(max(0, t_stop + 9.0 - time.time()))
        os.killpg(s.procs["s2"].pid, signal.SIGCONT)
        s.wait_all(timeout=60)

        pub = {(t, m): ts for ts, _, t, m in ler(s.log("p1"))}
        s1 = ler(s.log("s1"))
        # s1 recebeu tudo, uma vez, e sem atraso por causa do s2
        self.assertEqual(Counter((t, m) for _, _, t, m in s1), Counter(pub.keys()))
        atraso = max(ts - pub[(t, m)] for ts, _, t, m in s1)
        self.assertLess(atraso, 1500, "s1 atrasado %d ms por causa do s2" % atraso)

        # s2: nada publicado depois da expulsão (+margem), nenhuma repetição
        s2 = ler(s.log("s2"))
        self.assertGreater(len(s2), 20, "s2 devia ter recebido o que veio antes de parar")
        self.assertLess(len(s2), 200, "s2 recebeu tudo: não foi expulso")
        self.assertEqual(len(s2), len({(t, m) for _, _, t, m in s2}))
        limite = t_stop * 1000 + evict * 1000 + 1500
        tarde = [m for _, _, t, m in s2 if pub[(t, m)] > limite]
        self.assertEqual(tarde, [], "s2 recebeu publicações posteriores à expulsão")
        print("\n  s2 recebeu %d/200; atraso máximo de s1: %d ms" % (len(s2), atraso))

    # --- subscrição e cancelamento durante a execução (at) -------------------
    def test_at_subscribe_unsubscribe(self):
        s = self.s
        s.broker(duration=20)
        time.sleep(0.5)
        t0 = time.time()
        s.start("subscriber", "s1", s.conf("s1", """
            broker_control = 127.0.0.1:{c}
            log = {tmp}/s1.log
            duration = 15
            subscribe = north/station7/humidity qos=2
            at = 6 unsubscribe=north/station7/humidity
            at = 10 subscribe=north/station7/humidity qos=2
            """))
        s.start("publisher", "p1", s.conf("p1", """
            broker_control = 127.0.0.1:{c}
            log = {tmp}/p1.log
            start_after = 2
            drain = 3
            publish = north/station7/humidity qos=2 count=120 rate=10
            """))
        s.wait_all()
        pub = {m: ts for ts, _, t, m in ler(s.log("p1"))}
        got = {m for _, _, t, m in ler(s.log("s1"))}
        u, r = (t0 + 6) * 1000, (t0 + 10) * 1000
        margem = 800
        antes = {m for m, ts in pub.items() if ts < u - margem}
        dentro = {m for m, ts in pub.items() if u + margem < ts < r - margem}
        depois = {m for m, ts in pub.items() if ts > r + margem}
        self.assertTrue(antes and dentro and depois)
        self.assertTrue(antes <= got, "faltam publicações anteriores ao cancelamento")
        self.assertEqual(dentro & got, set(), "entregas com a subscrição cancelada")
        self.assertTrue(depois <= got, "faltam publicações depois de voltar a subscrever")


if __name__ == "__main__":
    unittest.main()