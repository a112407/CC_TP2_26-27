# Estimativa do RTT e do timeout, como nos slides do módulo de Transporte:
#   EstimatedRTT    = (1-ALPHA)*EstimatedRTT + ALPHA*SampleRTT
#   DevRTT          = (1-BETA)*DevRTT + BETA*|SampleRTT - EstimatedRTT|
#   TimeoutInterval = EstimatedRTT + 4*DevRTT   (4*DevRTT é a margem de segurança)

ALPHA = 0.125   # valor típico dos slides
BETA = 0.25     # valor típico dos slides


class RttEstimator:
    def __init__(self, initial, lo, hi):
        self.estimated_rtt = None          # ainda sem amostras
        self.dev_rtt = 0.0
        self.lo, self.hi = lo, hi          # limites do TimeoutInterval (s)
        self.timeout_interval = initial    # usado até chegar a 1.ª amostra

    def sample(self, sample_rtt):
        # sample_rtt: tempo desde o envio de um DATA até ao seu ACK.
        # Só recebe pacotes nunca retransmitidos (algoritmo de Karn).
        if self.estimated_rtt is None:
            # 1.ª amostra: ainda não há média (inicialização do RFC 6298).
            self.estimated_rtt = sample_rtt
            self.dev_rtt = sample_rtt / 2
        else:
            self.dev_rtt = (1 - BETA) * self.dev_rtt + BETA * abs(sample_rtt - self.estimated_rtt)
            self.estimated_rtt = (1 - ALPHA) * self.estimated_rtt + ALPHA * sample_rtt
        self.timeout_interval = min(self.hi, max(self.lo, self.estimated_rtt + 4 * self.dev_rtt))

    def timeout(self, retx):
        # Recuo exponencial: cada retransmissão do mesmo pacote duplica o
        # prazo (até 16x), sem passar do limite superior.
        return min(self.hi, self.timeout_interval * (2 ** min(retx, 4)))