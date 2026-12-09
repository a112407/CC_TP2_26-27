#!/usr/bin/env python3
# Condições adversas (secção 2 do enunciado): G1 e G2 numa rede que perde
# pacotes, com um e com três brokers; e um subscritor que deixa de responder
# sem fechar a sessão, que é expulso sem atrasar os outros.
#   python3 -m unittest tests.test_adversas -v       (cerca de 1 min e meio)
import os, signal, time, unittest
from collections import Counter

from comum import TesteSistema, ler


class CondicoesAdversas(TesteSistema):

    def g1_g2_com_perda(self, n_brokers, loss, count, rate, broker_dur, sub_dur, drain):
        # Publicador no primeiro broker, subscritor no último (a n-1 saltos).
        s = self.rede(n_brokers)
        ultimo = "b%d" % n_brokers
        s.brokers(duration=broker_dur, loss=loss)
        s.subscritor("s1", ultimo, sub_dur, ["subscribe = north/station7/* qos=2"], loss=loss)
        s.publicador("p1", "b1", 3, drain, [
            "north/station7/temperature qos=1 count=%d rate=%d" % (count, rate),
            "north/station7/humidity qos=2 count=%d rate=%d" % (count, rate),
        ], loss=loss)
        s.wait_all(timeout=broker_dur + 45)
        got = self.entregas("s1")
        # Completude nos dois níveis.
        self.assertEqual(set(got), set(self.esperado(["north/station7/*"], ["p1"])),
                         "falta alguma publicação")
        # G2: nunca repetida.
        g2 = [n for (t, m), n in got.items() if t.endswith("humidity")]
        self.assertEqual(len(g2), count)
        self.assertTrue(all(n == 1 for n in g2), "G2 com duplicados")
        # G1: com perda, acaba por haver pelo menos uma repetição (secção 4).
        dup = sum(n - 1 for (t, m), n in got.items() if t.endswith("temperature"))
        self.assertGreater(dup, 0, "G1 sem nenhuma repetição: está a eliminar duplicados?")
        print("\n  %d broker(s): G1 com %d entregas repetidas em %d" % (n_brokers, dup, count), end="")

    def test_g1_g2_com_perda_um_broker(self):
        self.g1_g2_com_perda(1, loss=0.15, count=150, rate=30, broker_dur=24, sub_dur=20, drain=10)

    def test_g1_g2_com_perda_tres_brokers(self):
        self.g1_g2_com_perda(3, loss=0.10, count=100, rate=20, broker_dur=36, sub_dur=30, drain=15)

    def test_subscritor_parado_e_expulso(self):
        s = self.rede(1)
        evict = 3
        s.brokers(duration=26, evict_after=evict)
        for ident in ("s1", "s2"):
            s.subscritor(ident, "b1", 22, ["subscribe = north/station7/temperature qos=2"])
        t0 = time.time()
        s.publicador("p1", "b1", 2, 4, ["north/station7/temperature qos=2 count=200 rate=20"])
        time.sleep(max(0, t0 + 5.0 - time.time()))
        t_stop = time.time()
        os.killpg(s.procs["s2"].pid, signal.SIGSTOP)
        time.sleep(max(0, t_stop + 9.0 - time.time()))
        os.killpg(s.procs["s2"].pid, signal.SIGCONT)
        s.wait_all()

        pub = {(t, m): ts for ts, _, t, m in ler(s.log("p1"))}
        s1 = ler(s.log("s1"))
        # s1 recebeu tudo, uma vez, e sem atraso por causa do s2.
        self.assertEqual(Counter((t, m) for _, _, t, m in s1), Counter(pub.keys()))
        atraso = max(ts - pub[(t, m)] for ts, _, t, m in s1)
        self.assertLess(atraso, 1500, "s1 atrasado %d ms por causa do s2" % atraso)

        # s2: nada publicado depois da expulsão (+margem), nenhuma repetição.
        s2 = ler(s.log("s2"))
        self.assertGreater(len(s2), 20, "s2 devia ter recebido o que veio antes de parar")
        self.assertLess(len(s2), 200, "s2 recebeu tudo: não foi expulso")
        self.assertEqual(len(s2), len({(t, m) for _, _, t, m in s2}))
        limite = t_stop * 1000 + evict * 1000 + 1500
        tarde = [m for _, _, t, m in s2 if pub[(t, m)] > limite]
        self.assertEqual(tarde, [], "s2 recebeu publicações posteriores à expulsão")
        print("\n  s2 recebeu %d/200; atraso máximo de s1: %d ms" % (len(s2), atraso), end="")


if __name__ == "__main__":
    unittest.main()