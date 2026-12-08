class RttEstimator:
    # EstimatedRTT = (1-a)*EstimatedRTT + a*SampleRTT        (a = 0.125)
    # DevRTT       = (1-b)*DevRTT + b*|SampleRTT-EstimatedRTT| (b = 0.25)
    # RTO          = EstimatedRTT + 4*DevRTT
    def __init__(self, initial, lo, hi):
        self.srtt = None
        self.dev = 0.0
        self.lo, self.hi = lo, hi
        self.rto = initial

    def sample(self, r):
        if self.srtt is None:
            self.srtt, self.dev = r, r / 2
        else:
            self.dev = 0.75 * self.dev + 0.25 * abs(r - self.srtt)
            self.srtt = 0.875 * self.srtt + 0.125 * r
        self.rto = min(self.hi, max(self.lo, self.srtt + 4 * self.dev))

    def keep_backoff(self, retx):
        # Se foi preciso reenviar, mantemos a espera maior até nova medição.
        self.rto = max(self.rto, self.timeout(retx))

    def timeout(self, retx):
        # Recuo exponencial: cada retransmissão do mesmo pacote duplica o prazo.
        return min(self.hi, self.rto * (2 ** min(retx, 4)))