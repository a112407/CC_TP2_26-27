#!/usr/bin/env python3
# Entrega sem perdas: fan-out, seletividade (só o que os filtros pedem) e uma
# só cópia com filtros sobrepostos, com um broker e com três brokers em linha;
# e, com três brokers, o custo de cada ligação entre brokers com flooding.
#   python3 -m unittest tests.test_entrega -v       (cerca de 40 s)
import unittest

from comum import TesteSistema


class Entrega(TesteSistema):

    def test_um_broker_fanout_seletividade_copia_unica(self):
        s = self.rede(1)
        s.brokers(duration=14)
        subs = {
            # filtros sobrepostos, qos misto: cada publicação uma só vez
            "s1": ["subscribe = north/station7/temperature qos=1",
                   "subscribe = north/station7/* qos=1", "subscribe = north/* qos=2"],
            "s2": ["subscribe = south/s1/* qos=2"],
            "s3": ["subscribe = east/* qos=2"],                     # ninguém publica aqui
            "s4": ["subscribe = north/station7/humidity qos=2"],    # um só tópico
        }
        for ident, linhas in subs.items():
            s.subscritor(ident, "b1", 10, linhas)
        s.publicador("p1", "b1", 2, 3, [
            "north/station7/temperature qos=1 count=60 rate=20",
            "north/station7/humidity qos=2 count=40 rate=20",
            "south/s1/pm qos=2 count=40 rate=20",
            "west/w1/pm qos=1 count=20 rate=20",
        ])
        s.wait_all()
        self.confere(subs, ["p1"])
        self.assertEqual(len(self.entregas("s3")), 0)
        self.assertEqual(sum(self.entregas("s2").values()), 40)   # nada de north/west

    def test_tres_brokers_entrega_e_custo_por_ligacao(self):
        # Publicadores nas duas pontas (b1 e b3), subscritores a 0, 1 e 2 saltos.
        s = self.rede(3)
        s.brokers(duration=24, count=True)
        subs = {
            "s1": ("b1", ["subscribe = south/* qos=2"]),
            "s2": ("b2", ["subscribe = north/* qos=2", "subscribe = south/s1/* qos=1"]),
            "s3": ("b3", ["subscribe = north/station7/* qos=2",
                          "subscribe = north/station7/temperature qos=1"]),   # sobrepostos
            "s5": ("b1", ["subscribe = east/* qos=2"]),                       # ninguém publica
        }
        for ident, (b, linhas) in subs.items():
            s.subscritor(ident, b, 16, linhas)
        s.publicador("p1", "b1", 3, 4, [
            "north/station7/temperature qos=1 count=60 rate=10",
            "north/station7/humidity qos=2 count=60 rate=10",
            "north/s2/pm qos=2 count=30 rate=10",
            "west/w1/pm qos=2 count=20 rate=10",          # ninguém subscreve
        ])
        s.publicador("p2", "b3", 3, 4, ["south/s1/pm qos=2 count=40 rate=10"])
        s.wait_all()
        self.confere({i: l for i, (_, l) in subs.items()}, ["p1", "p2"])
        self.assertEqual(len(self.entregas("s5")), 0)

        # Flooding com split horizon: cada publicação atravessa a linha inteira,
        # mesmo a que ninguém subscreve (west), e nunca volta para trás.
        n1, n2 = 170, 40                     # publicadas em b1 e em b3
        ligacoes = {("b1", "b2"): n1, ("b2", "b3"): n1, ("b3", "b2"): n2, ("b2", "b1"): n2}
        for (o, d), n in ligacoes.items():
            got = s.datagramas(o, d)
            print("\n  DATA %s->%s: %d (publicadas %d)" % (o, d, got, n), end="")
            self.assertTrue(n <= got <= n * 1.05, "%s->%s: %d DATA" % (o, d, got))


if __name__ == "__main__":
    unittest.main()