import socket, sys, threading, time
import wire
from dedup import BoundedSet, DEDUP_WINDOW
from logutil import DeliveryLog


def run_subscriber(cfg, ident):
    # "at" conta a partir do arranque do processo (Tabela 5). Prazos e
    # esperas usam o relógio monotónico, que não salta com acertos da hora
    # do sistema; time.time() fica só para o timestamp do registo.
    t_start = time.monotonic()
    host, port = cfg.get_addr("broker_control")
    log = DeliveryLog(cfg.get("log"), ident)
    duration = cfg.get_float("duration")
    t_end = t_start + duration

    subs0 = [(flt, cfg.opt_int("subscribe", o, "qos", allowed=(1, 2)))
             for flt, o in cfg.all("subscribe")]
    # As ações são guardadas e ordenadas porque podem aparecer fora de ordem
    # no ficheiro de configuração.
    actions = []
    for at, o in cfg.all("at"):
        try:
            when = float(at)
        except ValueError:
            raise SystemExit("config: 'at = %s' não começa por um número" % at)
        if "subscribe" in o:
            actions.append((when, "sub", o["subscribe"],
                            cfg.opt_int("at", o, "qos", allowed=(1, 2))))
        elif "unsubscribe" in o:
            actions.append((when, "unsub", o["unsubscribe"], 0))
        else:
            raise SystemExit("config: 'at = %s' sem subscribe= nem unsubscribe=" % at)
    actions.sort(key=lambda a: a[0])

    tcp = wire.connect_retry(host, port, total=max(0.5, min(15.0, t_end - time.monotonic())))
    # O broker identifica-nos pelo IP de origem do TCP e pela porta UDP do
    # HELLO: o UDP tem de sair pelo mesmo endereço que o TCP.
    udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp.bind((tcp.getsockname()[0], 0))
    tcp.settimeout(wire.HANDSHAKE_TIMEOUT)
    rdr = wire.FrameReader(tcp)
    try:
        tcp.sendall(wire.enc_hello(wire.ROLE_SUB, udp.getsockname()[1], ident))
        m = rdr.read()
    except OSError:
        m = None
    if m is None or m[0] != wire.T_WELCOME:
        raise SystemExit("sessão recusada")
    data_port = wire.dec_welcome(m[2])

    # Os ACKs têm de sair pelo mesmo socket UDP que foi anunciado no HELLO.
    # É assim que o broker sabe a que subscritor pertencem.
    broker_data = (host, data_port)

    stop = threading.Event()
    seen = BoundedSet(DEDUP_WINDOW)   # (topic, mid) recentes; só é consultado em qos=2

    def recv_loop():
        udp.settimeout(0.2)
        while not stop.is_set():
            try:
                data, src = udp.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                continue
            if src != broker_data:
                continue                    # só aceitamos entregas do broker
            d = wire.dec_data(data)
            if d is None:
                continue
            qos, tx, mid, topic, _ = d
            try:
                udp.sendto(wire.enc_udp_ack(tx), broker_data)
            except OSError:
                pass

            # G1 (qos=1): sem estado, uma repetição fica registada duas vezes.
            # G2 (qos=2): elimina duplicados. O ACK já foi enviado acima,
            # por isso o broker pára de retransmitir mesmo para um duplicado.
            if qos == 2:
                if not seen.add_new((topic, mid)):
                    continue
            log.write(topic, mid)

    threading.Thread(target=recv_loop, daemon=True).start()

    # A receção UDP continua até ao fim da duração, mesmo que o TCP caia.
    session_ok = True

    def control(frame, what):
        # Cada comando TCP espera um ACK, mas nunca para lá do fim da duração.
        # Depois de a sessão cair, não vale a pena continuar a enviar comandos.
        nonlocal session_ok
        if not session_ok:
            return False
        left = t_end - time.monotonic()
        if left <= 0:
            return False
        try:
            tcp.settimeout(min(wire.HANDSHAKE_TIMEOUT, left))
            tcp.sendall(frame)
            r = rdr.read()
        except OSError:
            r = None
        if r is None:
            session_ok = False
            print("[subscriber %s] sessão fechada ou sem resposta do broker (%s)" % (ident, what),
                  file=sys.stderr, flush=True)
            return False
        if r[0] != wire.T_ACK or not r[2] or r[2][0] != 0:
            print("[subscriber %s] recusado: %s" % (ident, what), file=sys.stderr, flush=True)
            return False
        return True

    for flt, qos in subs0:
        control(wire.enc_sub(flt, qos), "subscribe " + flt)

    for at, kind, flt, qos in actions:
        when = t_start + at
        if when >= t_end:
            break                      # ação depois do fim: não se executa
        wait = when - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        if kind == "sub":
            control(wire.enc_sub(flt, qos), "subscribe " + flt)
        else:
            control(wire.enc_unsub(flt), "unsubscribe " + flt)

    # Mantemos o processo vivo até à duração configurada para continuar
    # a receber mensagens que possam chegar entretanto.
    rest = t_end - time.monotonic()
    if rest > 0:
        time.sleep(rest)
    stop.set()
    try:
        tcp.settimeout(0.5)
        tcp.sendall(wire.enc_frame(wire.T_BYE))
    except OSError:
        pass
    tcp.close()