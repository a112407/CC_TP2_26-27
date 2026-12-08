import socket, sys, threading, time
import wire
from rto import RttEstimator
from logutil import DeliveryLog


def run_publisher(cfg, ident):
    host, port = cfg.get_addr("broker_control")
    log = DeliveryLog(cfg.get("log"), ident)
    start_after = cfg.get_float("start_after")
    drain = cfg.get_float("drain")
    flows = []
    for topic, o in cfg.all("publish"):
        flows.append((topic, int(cfg.opt("publish", o, "qos")),
                      int(cfg.opt("publish", o, "count")), float(cfg.opt("publish", o, "rate"))))

    udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp.bind(("0.0.0.0", 0))
    tcp = wire.connect_retry(host, port)
    # Prazo para as respostas do broker durante o arranque da sessão: um broker
    # que aceita o TCP mas não responde não pode prender o publicador.
    tcp.settimeout(wire.HANDSHAKE_TIMEOUT)
    rdr = wire.FrameReader(tcp)
    try:
        tcp.sendall(wire.enc_hello(wire.ROLE_PUB, udp.getsockname()[1], ident))
        m = rdr.read()
        if m is None or m[0] != wire.T_WELCOME:
            raise SystemExit("sessão recusada")
        data_port, _ = wire.dec_welcome(m[2])
        # Antes de publicar, o broker tem de conhecer todos os fluxos deste
        # publicador.
        for topic, qos, _, _ in flows:
            tcp.sendall(wire.enc_reg(topic, qos))
            r = rdr.read()
            if r is None or r[0] != wire.T_ACK or not r[2] or r[2][0] != 0:
                raise SystemExit("registo recusado: " + topic)
    except OSError as e:
        raise SystemExit("sessão com o broker falhou: %r" % (e,))
    tcp.settimeout(None)
    broker_data = (host, data_port)

    est = RttEstimator(wire.RTO_INITIAL, wire.RTO_MIN, wire.RTO_MAX)
    pending = {}
    lock = threading.Lock()
    # Janela deslizante (selective repeat): no máximo WINDOW publicações por
    # confirmar. A thread dos ACKs avisa quando abre espaço na janela.
    window_open = threading.Condition(lock)
    stop = threading.Event()
    # Sessão perdida: o broker fechou o TCP (terminou, foi morto, expulsou-nos).
    # A partir daí não vale a pena esperar por ACKs.
    dead = threading.Event()

    def ack_loop():
        # Cada ACK tira um pacote da fila. Enquanto ele lá estiver,
        # a outra thread pode voltar a enviá-lo.
        udp.settimeout(0.2)
        while not stop.is_set():
            try:
                data, _ = udp.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                continue
            ack = wire.dec_udp_ack(data)
            if ack is None:
                continue
            with lock:
                st = pending.pop(ack, None)
                # Karn: só pacotes nunca retransmitidos dão amostras de RTT.
                if st is not None and st["retx"] == 0:
                    est.sample(time.monotonic() - st["first"])
                if st is not None:
                    window_open.notify()

    def resend_loop():
        # Os pacotes sem ACK ficam pendentes até serem confirmados ou até
        # acabar o tempo de espera do publicador.
        while not stop.is_set():
            now = time.monotonic()
            with lock:
                due = [(tx_seq, state) for tx_seq, state in pending.items()
                       if now - state["last"] >= est.timeout(state["retx"])]
            for tx_seq, state in due:
                try:
                    udp.sendto(state["pkt"], broker_data)
                except OSError:
                    pass
                with lock:
                    if tx_seq in pending and pending[tx_seq] is state:
                        state["last"] = now
                        state["retx"] += 1
            time.sleep(0.05)

    def tcp_watch():
        # Depois dos REG, o broker não envia nada a um publicador: ler aqui só
        # serve para detetar o fim da sessão (EOF ou erro).
        try:
            while rdr.read() is not None:
                pass
        except OSError:
            pass
        dead.set()
        with lock:
            window_open.notify_all()

    threads = [
        threading.Thread(target=ack_loop, daemon=True),
        threading.Thread(target=resend_loop, daemon=True),
    ]
    for t in threads:
        t.start()
    threading.Thread(target=tcp_watch, daemon=True).start()

    # A agenda guarda quando cada mensagem deve sair, contado desde o início
    # da publicação.
    sched = []
    for topic, qos, count, rate in flows:
        sched += [(k / rate, topic, qos, k) for k in range(count)]
    sched.sort()

    tx = 0
    # start_after conta a partir da sessão estabelecida (Tabela 4).
    time.sleep(start_after)
    t0 = time.time()
    # Prazo absoluto: hora da última publicação da agenda + drain. Mesmo com a
    # janela cheia e o broker parado, o publicador termina por si (secção 5.2).
    hard_end = time.monotonic() + (sched[-1][0] if sched else 0.0) + drain
    for rel, topic, qos, mid in sched:
        wait = t0 + rel - time.time()
        if wait > 0:
            time.sleep(wait)
        seq = tx
        pkt = wire.enc_data(qos, seq, mid, topic, b"synthetic")
        with lock:
            # Janela cheia: espera que um ACK liberte uma posição.
            while (len(pending) >= wire.WINDOW and not dead.is_set()
                   and time.monotonic() < hard_end):
                window_open.wait(0.1)
            if dead.is_set() or len(pending) >= wire.WINDOW:
                # Não chegou a ser publicada: não entra no registo.
                print("[publisher %s] sessão perdida ou janela sem ACKs; "
                      "a parar a publicação" % ident, file=sys.stderr, flush=True)
                break
            now = time.monotonic()
            pending[seq] = {"pkt": pkt, "last": now, "first": now, "retx": 0}
        tx = wire.seq_next(tx)
        # Registamos antes do sendto para a publicação nunca aparecer depois
        # da entrega no log do subscritor (os relógios são guardados em ms).
        log.write(topic, mid)
        try:
            udp.sendto(pkt, broker_data)
        except OSError as e:
            # A mensagem já ficou registada e continua pendente, por isso
            # a thread de retransmissão ainda pode tentar enviá-la.
            print("[publisher %s] sendto: %r" % (ident, e), file=sys.stderr, flush=True)

    # drain: no máximo drain segundos a retransmitir depois da última
    # publicação; termina antes se tudo foi confirmado ou se a sessão caiu.
    deadline = time.monotonic() + drain
    while time.monotonic() < deadline and not dead.is_set():
        with lock:
            if not pending:
                break
        time.sleep(0.02)
    stop.set()
    for t in threads:
        t.join(1)
    try:
        tcp.sendall(wire.enc_frame(wire.T_BYE))
    except OSError:
        pass
    tcp.close()