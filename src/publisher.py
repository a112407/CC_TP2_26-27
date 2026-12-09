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
        flows.append((topic,
                      cfg.opt_int("publish", o, "qos", allowed=(1, 2)),
                      cfg.opt_int("publish", o, "count"),
                      cfg.opt_float("publish", o, "rate", positive=True)))

    tcp = wire.connect_retry(host, port)
    # O broker identifica-nos pelo IP de origem do TCP e pela porta UDP do
    # HELLO: o UDP tem de sair pelo mesmo endereço que o TCP.
    udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp.bind((tcp.getsockname()[0], 0))
    # Prazo para as respostas do broker durante o arranque da sessão: um broker
    # que aceita o TCP mas não responde não pode prender o publicador.
    tcp.settimeout(wire.HANDSHAKE_TIMEOUT)
    rdr = wire.FrameReader(tcp)
    try:
        tcp.sendall(wire.enc_hello(wire.ROLE_PUB, udp.getsockname()[1], ident))
        m = rdr.read()
        if m is None or m[0] != wire.T_WELCOME:
            raise SystemExit("sessão recusada")
        data_port = wire.dec_welcome(m[2])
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
    pending = {}          # tx_seq -> estado; o estado diz a que fluxo pertence
    lock = threading.Lock()
    # Janela deslizante (selective repeat) por fluxo: no máximo WINDOW
    # publicações por confirmar em cada fluxo. Com uma janela só para o
    # publicador, um fluxo sem ACKs bloqueava os outros (head-of-line).
    # A thread dos ACKs avisa quando abre espaço numa janela.
    inflight = [0] * len(flows)
    window_open = threading.Condition(lock)
    # O tx_seq é um contador por salto (publicador -> broker), partilhado
    # pelos fluxos; o msg_id é por fluxo e viaja inalterado até ao subscritor.
    tx = [0]
    stop = threading.Event()
    # Instante do último ACK: diz se o broker continua a responder.
    last_ack = [time.monotonic()]
    # Sessão perdida: o broker fechou o TCP (terminou, foi morto, expulsou-nos).
    # A partir daí não vale a pena esperar por ACKs.
    dead = threading.Event()

    def ack_loop():
        # Cada ACK tira um pacote da fila. Enquanto ele lá estiver,
        # a outra thread pode voltar a enviá-lo.
        udp.settimeout(0.2)
        while not stop.is_set():
            try:
                data, src = udp.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                continue
            if src != broker_data:
                continue                    # só aceitamos ACKs do broker
            ack = wire.dec_udp_ack(data)
            if ack is None:
                continue
            with lock:
                st = pending.pop(ack, None)
                # Karn: só pacotes nunca retransmitidos dão amostras de RTT.
                if st is not None and st["retx"] == 0:
                    est.sample(time.monotonic() - st["first"])
                if st is not None:
                    inflight[st["flow"]] -= 1
                    last_ack[0] = time.monotonic()
                    # Cada fluxo espera pela sua janela: acordamos todos e
                    # cada um volta a verificar a sua.
                    window_open.notify_all()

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

    # start_after conta a partir da sessão estabelecida (Tabela 4).
    time.sleep(start_after)
    t0 = time.monotonic()      # instante de referência para o ritmo (rate) dos fluxos
    last_pub = [t0]            # instante da última publicação: o drain conta a partir daqui
    last_ack[0] = t0
    # Com a janela cheia, só desistimos se o broker não confirmar nada durante
    # este tempo: um broker parado não pode prender o publicador.
    stall = max(drain, 5.0)

    def flow_loop(i, topic, qos, count, rate):
        # Uma thread por fluxo: cada fluxo segue o seu próprio ritmo (rate)
        # e a sua própria janela, sem esperar pelos outros.
        for mid in range(count):
            # Intervalos com o relógio monotónico: não salta com acertos
            # da hora do sistema.
            wait = t0 + mid / rate - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            with lock:
                # Janela deste fluxo cheia: espera que um ACK liberte uma posição.
                while (inflight[i] >= wire.WINDOW and not dead.is_set()
                       and time.monotonic() - last_ack[0] < stall):
                    window_open.wait(0.1)
                if dead.is_set() or inflight[i] >= wire.WINDOW:
                    # Não chegou a ser publicada: não entra no registo.
                    print("[publisher %s] %s: sessão perdida ou janela sem ACKs; "
                          "a parar este fluxo" % (ident, topic), file=sys.stderr, flush=True)
                    return
                seq = tx[0]
                tx[0] = wire.seq_next(seq)
                pkt = wire.enc_data(qos, seq, mid, topic, b"synthetic")
                now = time.monotonic()
                pending[seq] = {"pkt": pkt, "last": now, "first": now, "retx": 0, "flow": i}
                inflight[i] += 1
            # Registamos antes do sendto para a publicação nunca aparecer depois
            # da entrega no log do subscritor (os relógios são guardados em ms).
            log.write(topic, mid)
            last_pub[0] = time.monotonic()
            try:
                udp.sendto(pkt, broker_data)
            except OSError as e:
                # A mensagem já ficou registada e continua pendente, por isso
                # a thread de retransmissão ainda pode tentar enviá-la.
                print("[publisher %s] sendto: %r" % (ident, e), file=sys.stderr, flush=True)

    workers = [threading.Thread(target=flow_loop, args=(i,) + f, daemon=True)
               for i, f in enumerate(flows)]
    for w in workers:
        w.start()
    # Cada fluxo termina na sua última publicação, ou antes, se a sessão cair
    # ou se a janela ficar cheia durante stall segundos sem nenhum ACK.
    for w in workers:
        w.join()

    # drain: no máximo drain segundos a retransmitir depois da última
    # publicação; termina antes se tudo foi confirmado ou se a sessão caiu.
    deadline = last_pub[0] + drain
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