#!/usr/bin/env python3
# Cabeçalho do EventCast: números de sequência (volta dos 32 bits), tabela de
# duplicados e o que o broker faz com cabeçalhos truncados ou inválidos.
#   python3 -m unittest tests.test_protocolo -v
import os, socket, subprocess, tempfile, unittest

from comum import RUN, free_port
import wire
from dedup import BoundedSet


class NumerosDeSequencia(unittest.TestCase):

    def test_seq_next_comeca_em_zero_e_da_a_volta(self):
        self.assertEqual(wire.seq_next(0), 1)
        self.assertEqual(wire.seq_next(1), 2)
        self.assertEqual(wire.seq_next(2**32 - 1), 0)

    def test_volta_do_contador_sem_falsos_duplicados(self):
        # Sequências a atravessar 2**32 -> 0, geradas pelo próprio seq_next.
        s, seq = BoundedSet(100), 2**32 - 150
        for _ in range(300):
            self.assertTrue(s.add_new(seq))
            seq = wire.seq_next(seq)


class TabelaDeDuplicados(unittest.TestCase):

    def test_detecta_duplicado(self):
        s = BoundedSet(10)
        self.assertTrue(s.add_new(5))
        self.assertFalse(s.add_new(5))

    def test_memoria_limitada(self):
        s = BoundedSet(100)
        for k in range(10_000):
            s.add_new(k)
        self.assertEqual(len(s), 100)
        self.assertEqual(len(s.order), 100)

    def test_recorda_os_recentes_esquece_os_antigos(self):
        s = BoundedSet(100)
        for k in range(1000):
            s.add_new(k)
        self.assertFalse(s.add_new(999))
        self.assertTrue(s.add_new(0))


class CabecalhoTruncado(unittest.TestCase):
    # Abre uma sessão SubControl como publicador, regista um tópico e envia, do
    # socket UDP anunciado no HELLO, datagramas mal formados: nenhum pode ser
    # confirmado. No fim, um DATA válido tem de o ser (o teste está bem montado).

    def setUp(self):
        tmp = tempfile.mkdtemp(prefix="cc_cab_")
        cport, dport = free_port(), free_port()
        conf = os.path.join(tmp, "broker.conf")
        with open(conf, "w") as f:
            f.write("bind = 127.0.0.1\ncontrol_port = %d\ndata_port = %d\n"
                    "duration = 10\nevict_after = 5\n" % (cport, dport))
        self.broker = subprocess.Popen([RUN, "broker", "--id", "b1", "--config", conf],
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp.bind(("127.0.0.1", 0))
        self.udp.settimeout(0.5)
        self.tcp = wire.connect_retry("127.0.0.1", cport)
        rdr = wire.FrameReader(self.tcp)
        self.tcp.sendall(wire.enc_hello(wire.ROLE_PUB, self.udp.getsockname()[1], "teste"))
        m = rdr.read()
        self.assertEqual(m[0], wire.T_WELCOME)
        self.data = ("127.0.0.1", wire.dec_welcome(m[2]))
        self.tcp.sendall(wire.enc_reg("north/station7/temperature", 1))
        self.assertEqual(rdr.read()[2][0], 0)

    def tearDown(self):
        self.tcp.close()
        self.udp.close()
        self.broker.terminate()
        self.broker.wait()

    def ack_para(self, datagrama):
        # Envia o datagrama e devolve o ACK recebido, ou None se não vier nenhum.
        self.udp.sendto(datagrama, self.data)
        try:
            resposta, _ = self.udp.recvfrom(65535)
        except socket.timeout:
            return None
        return wire.dec_udp_ack(resposta)

    def test_truncados_nao_sao_confirmados(self):
        valido = wire.enc_data(1, 7, 0, "north/station7/temperature", b"x")
        casos = {
            "vazio": b"",
            "só o tipo": b"\x01",
            "5 bytes": valido[:5],
            "10 bytes (falta o comprimento do tópico)": valido[:10],
            "tópico cortado a meio": valido[:20],
            "tipo desconhecido": b"\x09" + valido[1:],
            "tópico com UTF-8 inválido": valido[:11] + b"\xff" * (len(valido) - 12),
            "tópico com 2 níveis": wire.enc_data(1, 8, 0, "north/station7"),
        }
        for nome, d in casos.items():
            with self.subTest(nome):
                self.assertIsNone(self.ack_para(d), "o broker confirmou: " + nome)
        self.assertEqual(self.ack_para(valido), 7)


if __name__ == "__main__":
    unittest.main()