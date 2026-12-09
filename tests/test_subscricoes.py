#!/usr/bin/env python3
# Subscrições e cancelamentos durante a execução (chave at): com um broker, e
# num broker a dois saltos do publicador (secção 3.5: o que um broker sabe
# sobre os outros não é construído só no arranque).
#   python3 -m unittest tests.test_subscricoes -v       (cerca de 45 s)
import time, unittest

from comum import TesteSistema, ler


class SubscricoesDinamicas(TesteSistema):

    def janelas(self, pub, t, margem_antes, margem_depois):
        # Divide as publicações em antes e depois do instante t (em s), com margens.
        ms = t * 1000
        antes = {m for m, ts in pub.items() if ts < ms - margem_antes}
        depois = {m for m, ts in pub.items() if ts > ms + margem_depois}
        self.assertTrue(antes and depois, "o teste não tem publicações dos dois lados")
        return antes, depois

    def publicadas(self, ident="p1"):
        return {m: ts for ts, _, t, m in ler(self.s.log(ident))}

    def recebidas(self, ident):
        entradas = ler(self.s.log(ident))
        got = {m for _, _, t, m in entradas}
        self.assertEqual(len(entradas), len(got), "%s com repetidos" % ident)
        return got

    def test_um_broker_cancela_e_volta_a_subscrever(self):
        s = self.rede(1)
        s.brokers(duration=20)
        t0 = time.time()
        s.subscritor("s1", "b1", 15, ["subscribe = north/station7/humidity qos=2",
                                      "at = 6 unsubscribe=north/station7/humidity",
                                      "at = 10 subscribe=north/station7/humidity qos=2"])
        s.publicador("p1", "b1", 2, 3, ["north/station7/humidity qos=2 count=120 rate=10"])
        s.wait_all()
        pub, got = self.publicadas(), self.recebidas("s1")
        antes, _ = self.janelas(pub, t0 + 6, 800, 800)
        _, depois = self.janelas(pub, t0 + 10, 800, 800)
        dentro = {m for m, ts in pub.items() if (t0 + 6) * 1000 + 800 < ts < (t0 + 10) * 1000 - 800}
        self.assertTrue(dentro)
        self.assertTrue(antes <= got, "faltam publicações anteriores ao cancelamento")
        self.assertEqual(dentro & got, set(), "entregas com a subscrição cancelada")
        self.assertTrue(depois <= got, "faltam publicações depois de voltar a subscrever")

    def test_broker_distante_subscreve_e_cancela(self):
        # Publicador em b1; em b3 (dois saltos), s4 subscreve a meio e s1 cancela a meio.
        s = self.rede(3)
        s.brokers(duration=24)
        t0 = time.time()
        s.subscritor("s4", "b3", 16, ["at = 6 subscribe=north/station7/humidity qos=2"])
        s.subscritor("s1", "b3", 16, ["subscribe = north/station7/humidity qos=2",
                                      "at = 6 unsubscribe=north/station7/humidity"])
        s.publicador("p1", "b1", 3, 4, ["north/station7/humidity qos=2 count=100 rate=10"])
        s.wait_all()
        pub = self.publicadas()
        antes, depois = self.janelas(pub, t0 + 6, 800, 1500)

        s4 = self.recebidas("s4")
        self.assertEqual(antes & s4, set(), "s4: entrega anterior à subscrição")
        self.assertTrue(depois <= s4, "s4: faltam publicações depois da subscrição")

        s1 = self.recebidas("s1")
        self.assertTrue(antes <= s1, "s1: faltam publicações anteriores ao cancelamento")
        self.assertEqual(depois & s1, set(), "s1: entregas depois do cancelamento")
        print("\n  s4 recebeu %d, s1 recebeu %d, de %d" % (len(s4), len(s1), len(pub)), end="")


if __name__ == "__main__":
    unittest.main()