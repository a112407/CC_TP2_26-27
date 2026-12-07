#!/usr/bin/env python3
# Testa o que o broker faz com cabeçalhos EventCast truncados ou inválidos.
# Abre uma sessão SubControl como publicador, regista um tópico e envia, do
# socket UDP anunciado no HELLO, vários datagramas mal formados: nenhum pode
# ser confirmado. No fim envia um DATA válido, que tem de ser confirmado
# (prova que o teste está bem montado).
#   python3 -m unittest tests/test_cabecalho.py -v
import os, socket, subprocess, sys, tempfile, time, unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
import wire


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


class CabecalhoTruncado(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="cc_cab_")
        cport, dport = free_port(), free_port()
        conf = os.path.join(self.tmp, "broker.conf")
        with open(conf, "w") as f:
            f.write("bind = 127.0.0.1\ncontrol_port = %d\ndata_port = %d\n"
                    "duration = 10\nevict_after = 5\n" % (cport, dport))
        self.broker = subprocess.Popen([str(ROOT / "run.sh"), "broker", "--id", "b1", "--config", conf],
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp.bind(("127.0.0.1", 0))
        self.udp.settimeout(0.5)
        self.tcp = wire.connect_retry("127.0.0.1", cport)
        rdr = wire.FrameReader(self.tcp)
        self.tcp.sendall(wire.enc_hello(wire.ROLE_PUB, self.udp.getsockname()[1], "teste"))
        m = rdr.read()
        self.assertEqual(m[0], wire.T_WELCOME)
        self.data = ("127.0.0.1", wire.dec_welcome(m[2])[0])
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
        # Controlo: um DATA válido é confirmado com o seu tx_seq.
        self.assertEqual(self.ack_para(valido), 7)


if __name__ == "__main__":
    unittest.main()