import queue, socket, sys, threading, time
from collections import deque
import wire
from dedup import BoundedSet, DEDUP_WINDOW
from rto import RttEstimator
from topics import candidate_filters, matches, valid_filter, valid_topic


def addr_key(host, port):
    # Ordem total entre endereços (IP, porta). Serve para decidir qual dos
    # dois vizinhos inicia a sessão: o de endereço menor.
    try:
        return (tuple(int(x) for x in host.split(".")), port)
    except ValueError:
        return ((0, 0, 0, 0), port)


class Broker:
    def __init__(self, cfg, ident):
        self.ident = ident
        self.bind = cfg.get("bind")
        self.control_port = cfg.get_int("control_port")
        self.data_port = cfg.get_int("data_port")
        self.duration = cfg.get_float("duration")
        self.evict_after = cfg.get_float("evict_after")
        self.lock = threading.Lock()

        # Aqui ficam as subscrições tal como foram recebidas:
        # filtro -> {id_da_sessao: qos}.
        self.table = {}

        # Nos tópicos guardamos também os subscritores já resolvidos.
        # Assim, quando chega uma mensagem, não temos de voltar a procurar
        # todos os filtros possíveis.
        self.topics = {}

        # Estado separado para publicadores e subscritores.
        self.subs = {}
        self.pubs = {}

        # O UDP não tem sessão. Este mapa diz-nos a que sessão pertence
        # cada endereço UDP anunciado no HELLO.
        self.by_addr = {}
        self.next_session = 1
        self.stop = threading.Event()

        # Para cada destino (subscritor ou vizinho), guardamos os pacotes que
        # ainda não tiveram ACK (no máximo wire.WINDOW: a janela), os que
        # esperam por espaço na janela e o estimador de RTT desse destino.
        self.retransmit = {}   # addr -> {tx_seq: estado}  (em trânsito)
        self.backlog = {}      # addr -> deque de (tx_seq, pkt, topic)
        self.est = {}          # addr -> RttEstimator

        # Fase 4: vizinhos que a configuração dá (chave peer), sessões já
        # estabelecidas com eles e a tabela de rotas: filtro -> {sessões de
        # vizinhos que o anunciaram}. Só há vizinhos imediatos.
        self.peer_cfg = cfg.all_addr("peer")
        self.peer_hosts = {h for h, _ in self.peer_cfg}
        self.peers = {}
        self.routes = {}

        # Serializa o envio dos anúncios, para um RSUB e o RUNSUB seguinte
        # nunca trocarem de ordem. Ordem dos locks: ctl_lock -> lock.
        self.ctl_lock = threading.Lock()

    def warn(self, msg):
        print("[broker %s] %s" % (self.ident, msg), file=sys.stderr, flush=True)

    def run(self):
        self.tcp = socket.socket()
        self.tcp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.tcp.bind((self.bind, self.control_port))
        self.tcp.listen(32)
        self.tcp.settimeout(0.2)
        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp.bind((self.bind, self.data_port))
        self.udp.settimeout(0.2)
        threading.Thread(target=self.accept_loop, daemon=True).start()
        threading.Thread(target=self.retransmit_loop, daemon=True).start()
        threading.Thread(target=self.evict_loop, daemon=True).start()

        # Entre dois vizinhos, só um inicia a sessão: o de endereço menor.
        me = addr_key(self.bind, self.control_port)
        for host, port in self.peer_cfg:
            if me < addr_key(host, port):
                threading.Thread(target=self.peer_loop, args=(host, port), daemon=True).start()

        deadline = time.monotonic() + self.duration
        try:
            while time.monotonic() < deadline:
                try:
                    data, addr = self.udp.recvfrom(65535)
                except socket.timeout:
                    continue
                except OSError:
                    time.sleep(0.01)
                    continue
                try:
                    ack = wire.dec_udp_ack(data)
                    if ack is not None:
                        self.on_udp_ack(addr, ack)
                        continue
                    self.on_data(data, addr)
                except Exception as e:
                    self.warn("on_data: %r" % (e,))
        finally:
            self.stop.set()
            for sock in (getattr(self, "tcp", None), getattr(self, "udp", None)):
                if sock is not None:
                    try:
                        sock.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    try:
                        sock.close()
                    except OSError:
                        pass
            # Pelo mesmo motivo que na expulsão, só shutdown: as threads de
            # sessão fecham os seus sockets (e o processo termina já a seguir).
            with self.lock:
                conns = [st["conn"] for st in list(self.subs.values()) + list(self.peers.values())]
            for conn in conns:
                try:
                    conn.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    # Primeiro tratamos as ligações TCP e os comandos de controlo.
    def accept_loop(self):
        while not self.stop.is_set():
            try:
                conn, addr = self.tcp.accept()
            except socket.timeout:
                continue
            except OSError:
                time.sleep(0.05)
                continue
            threading.Thread(target=self.session, args=(conn, addr), daemon=True).start()

    def session(self, conn, addr):
        conn.settimeout(None)
        rdr = wire.FrameReader(conn)
        sid = None
        udp_addr = None
        try:
            first = rdr.read()
            if first is None or first[0] != wire.T_HELLO:
                return
            role, udp_port, cid = wire.dec_hello(first[2])

            # Um vizinho: só aceitamos quem a configuração indica como peer.
            if role == wire.ROLE_BROKER:
                if udp_port != 0 and addr[0] in self.peer_hosts:
                    self._run_peer(conn, rdr, (addr[0], udp_port), cid, True)
                return

            if role not in (wire.ROLE_PUB, wire.ROLE_SUB) or udp_port == 0:
                return
            udp_addr = (addr[0], udp_port)
            with self.lock:
                sid = self.next_session
                self.next_session += 1
                st = {"addr": udp_addr, "tx": 0, "id": cid, "conn": conn, "last_seen": time.monotonic()}
                (self.subs if role == wire.ROLE_SUB else self.pubs)[sid] = st
                self.by_addr[udp_addr] = sid

            # A partir daqui o cliente já sabe em que porta UDP deve falar
            # com o broker e nós conseguimos validar a origem dos datagramas.
            conn.sendall(wire.enc_welcome(self.data_port))
            while True:
                m = rdr.read()
                if m is None or m[0] == wire.T_BYE:
                    break
                mtype, qos, payload = m
                text = payload.decode(errors="replace")

                # Começamos por recusar. Só damos OK quando o comando faz
                # sentido para o papel da sessão e os argumentos são válidos.
                status = 1
                if mtype == wire.T_REG and role == wire.ROLE_PUB:
                    if valid_topic(text) and qos in (1, 2):
                        with self.lock:
                            # "sid" diz que sessão registou o fluxo, para o
                            # esquecermos quando essa sessão terminar.
                            self.topics[text] = {"qos": qos, "pub": cid, "sid": sid,
                                                 "subs": self._resolve(text)}
                        status = 0
                elif mtype == wire.T_SUB and role == wire.ROLE_SUB:
                    if valid_filter(text) and qos in (1, 2):
                        with self.lock:
                            self.table.setdefault(text, {})[sid] = qos
                            self._refresh(text)
                        status = 0
                        # Os vizinhos ficam a saber do novo interesse.
                        self._sync_peers()
                elif mtype == wire.T_UNSUB and role == wire.ROLE_SUB:
                    with self.lock:
                        self._drop(text, sid)
                        self._refresh(text)
                        out = self._purge_pending(sid)
                        # Com o lock, como nos outros envios.
                        for dest, pkt in out:
                            try:
                                self.udp.sendto(pkt, dest)
                            except OSError:
                                pass
                    status = 0
                    self._sync_peers()
                conn.sendall(wire.enc_ack(status))
        except (OSError, IndexError, ValueError):
            pass
        finally:
            if sid is not None:
                with self.lock:
                    # Fechar a ligação também cancela as subscrições e limpa os
                    # pacotes pendentes dessa sessão.
                    for f in list(self.table):
                        self._drop(f, sid)
                    self._refresh()
                    self.subs.pop(sid, None)
                    self.pubs.pop(sid, None)
                    # Os fluxos registados por um publicador terminam com a
                    # sessão dele (sem isto, self.topics só cresce, e um novo
                    # REG do mesmo tópico herdaria o qos antigo até chegar).
                    for t in [t for t, i in self.topics.items() if i["sid"] == sid]:
                        del self.topics[t]
                    # Só limpamos o destino se ainda pertencer a esta sessão:
                    # outra sessão pode já ter o mesmo endereço UDP.
                    owner = self.by_addr.get(udp_addr)
                    if owner == sid:
                        del self.by_addr[udp_addr]
                    if udp_addr is not None and owner in (None, sid):
                        self._forget_dest(udp_addr)
                self._sync_peers()
            try:
                conn.close()
            except OSError:
                pass

    # --- fase 4: sessões entre brokers vizinhos -------------------------------
    def peer_loop(self, host, port):
        # Corre no broker de endereço menor: liga-se ao vizinho como qualquer
        # outro cliente, anuncia-se como broker e volta a tentar se a sessão
        # cair ou se o vizinho ainda não estiver de pé.
        while not self.stop.is_set():
            conn = None
            try:
                conn = socket.create_connection((host, port), timeout=2,
                                                source_address=(self.bind, 0))
                conn.settimeout(5)
                conn.sendall(wire.enc_hello(wire.ROLE_BROKER, self.data_port, self.ident))
                rdr = wire.FrameReader(conn)
                m = rdr.read()
                if m is not None and m[0] == wire.T_WELCOME:
                    conn.settimeout(None)
                    data_port = wire.dec_welcome(m[2])
                    self._run_peer(conn, rdr, (host, data_port), "%s:%d" % (host, port), False)
            except (OSError, ValueError):
                pass
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except OSError:
                        pass
            self.stop.wait(0.5)

    def _run_peer(self, conn, rdr, udp_addr, cid, send_welcome):
        # Parte comum às duas pontas da sessão. Depois do HELLO/WELCOME o
        # vizinho fica a saber a porta de dados do outro, e daí em diante só
        # trocam RSUB/RUNSUB pelo TCP (sem ACK: o TCP já é fiável).
        with self.lock:
            if udp_addr in self.by_addr:
                return                      # já há uma sessão com este vizinho
            sid = self.next_session
            self.next_session += 1
            self.by_addr[udp_addr] = sid
        try:
            if send_welcome:
                conn.sendall(wire.enc_welcome(self.data_port))
            # Os anúncios para este vizinho saem por uma thread própria: se o
            # vizinho parar e o TCP encher, só esta thread fica bloqueada, e não
            # as sessões dos clientes nem a expulsão.
            outq = queue.Queue()
            threading.Thread(target=self._peer_sender, args=(conn, outq), daemon=True).start()
            with self.lock:
                self.peers[sid] = {"addr": udp_addr, "tx": 0, "id": cid, "conn": conn,
                                   "last_seen": time.monotonic(), "announced": set(),
                                   "outq": outq}
            # Só depois do WELCOME é que podemos enviar anúncios: o primeiro
            # que o outro lado lê tem de ser o WELCOME.
            self._sync_peers()
            while True:
                m = rdr.read()
                if m is None or m[0] == wire.T_BYE:
                    break
                mtype, _, payload = m
                text = payload.decode(errors="replace")
                if mtype == wire.T_RSUB and valid_filter(text):
                    with self.lock:
                        self.routes.setdefault(text, set()).add(sid)
                    self._sync_peers()
                elif mtype == wire.T_RUNSUB:
                    with self.lock:
                        owners = self.routes.get(text)
                        if owners is not None:
                            owners.discard(sid)
                            if not owners:
                                del self.routes[text]
                    self._sync_peers()
        except (OSError, IndexError, ValueError):
            pass
        finally:
            with self.lock:
                self._drop_peer_locked(sid, udp_addr)
            # Os outros vizinhos ficam a saber que as rotas deste desapareceram.
            self._sync_peers()

    def _drop_peer_locked(self, sid, udp_addr=None):
        # Chamado com self.lock. Esquece o vizinho, as rotas que ele anunciou
        # e os pacotes que tínhamos por lhe entregar.
        st = self.peers.pop(sid, None)
        if st is not None:
            udp_addr = st["addr"]
        for f in list(self.routes):
            self.routes[f].discard(sid)
            if not self.routes[f]:
                del self.routes[f]
        if udp_addr is not None:
            # Depois de uma expulsão, o vizinho pode já ter voltado com uma
            # sessão nova no mesmo endereço: essa não pode perder o seu estado.
            owner = self.by_addr.get(udp_addr)
            if owner == sid:
                del self.by_addr[udp_addr]
            if owner in (None, sid):
                self._forget_dest(udp_addr)
        if st is not None:
            st["outq"].put(None)        # termina a thread de envio do vizinho
            # Só shutdown: acorda a thread que lê deste socket (recv devolve
            # EOF) e é ela que o fecha. Fechar aqui, noutra thread, deixava o
            # descritor ser reutilizado enquanto ela ainda o usava.
            try:
                st["conn"].shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def _sync_peers(self):
        # Para cada vizinho P, o conjunto que lhe devemos anunciar é: os
        # filtros dos nossos subscritores e os filtros que outros vizinhos
        # (que não P) nos anunciaram. É o split horizon aplicado às
        # subscrições. Enviamos só a diferença para o que já anunciámos.
        with self.ctl_lock:
            out = []
            with self.lock:
                for psid, p in self.peers.items():
                    want = set(self.table)
                    for f, owners in self.routes.items():
                        if owners - {psid}:
                            want.add(f)
                    have = p["announced"]
                    for f in sorted(want - have):
                        out.append((p["outq"], wire.enc_rsub(f)))
                    for f in sorted(have - want):
                        out.append((p["outq"], wire.enc_runsub(f)))
                    p["announced"] = want
            # Ainda dentro do ctl_lock: a ordem RSUB/RUNSUB por vizinho mantém-se.
            # put() não bloqueia (fila sem limite).
            for q, frame in out:
                q.put(frame)

    def _peer_sender(self, conn, outq):
        # Uma por vizinho: envia os anúncios pela ordem em que foram postos na
        # fila. None, ou um erro de envio, termina a thread.
        while True:
            frame = outq.get()
            if frame is None:
                return
            try:
                conn.sendall(frame)
            except OSError:
                return

    def _drop(self, flt, sid):
        # Este método é chamado com self.lock já adquirido.
        inscritos = self.table.get(flt)
        if inscritos is not None:
            inscritos.pop(sid, None)
            if not inscritos:
                del self.table[flt]

    def _forget_dest(self, addr):
        # Chamado com self.lock. Descarta tudo o que tínhamos por entregar a
        # este destino: os pacotes em trânsito, os que esperavam pela janela
        # e o estimador de RTT.
        self.retransmit.pop(addr, None)
        self.backlog.pop(addr, None)
        self.est.pop(addr, None)

    def _evict_subscriber(self, sid):
        # Se um subscritor deixa de responder, removêmo-lo para não ficarmos
        # a retransmitir para sempre.
        st = self.subs.get(sid)
        if st is None:
            return
        udp_addr = st["addr"]
        for f in list(self.table):
            self._drop(f, sid)
        self._refresh()
        self.subs.pop(sid, None)
        if self.by_addr.get(udp_addr) == sid:
            del self.by_addr[udp_addr]
        self._forget_dest(udp_addr)
        # Só shutdown: a session() deste subscritor está bloqueada em recv
        # neste socket; o shutdown acorda-a com EOF e é o finally dela que
        # fecha o socket (fechar aqui seria um close concorrente com o recv).
        try:
            st["conn"].shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def _resolve(self, topic):
        # Um subscritor pode aparecer em mais do que um filtro. Nesse caso,
        # fica com o QoS mais forte entre os filtros que correspondem.
        best = {}
        for f in candidate_filters(topic):
            for sid, q in self.table.get(f, {}).items():
                best[sid] = max(best.get(sid, 0), q)
        return best

    def _refresh(self, flt=None):
        # Recalculamos só os tópicos afetados por uma alteração de filtro.
        for t, info in self.topics.items():
            if flt is None or matches(flt, t):
                info["subs"] = self._resolve(t)

    def _purge_pending(self, sid):
        # Chamado com self.lock. Descarta da fila do subscritor os pacotes
        # de tópicos que já não lhe correspondem (depois de um UNSUB).
        # Devolve os pacotes que entraram na janela e têm de ser enviados.
        out = []
        st = self.subs.get(sid)
        if st is None:
            return out
        def wanted(topic):
            # Resolve contra a tabela de filtros (já sem o filtro cancelado),
            # e não contra self.topics: esse só tem os tópicos registados por
            # REG neste broker, e as publicações vindas de um vizinho não
            # estão lá (seriam descartadas por qualquer UNSUB).
            return sid in self._resolve(topic)

        addr = st["addr"]
        pending = self.retransmit.get(addr)
        if pending:
            for seq, state in list(pending.items()):
                if not wanted(state["topic"]):
                    del pending[seq]
        queue = self.backlog.get(addr)
        if queue:
            self.backlog[addr] = deque(e for e in queue if wanted(e[2]))
        # Os pacotes descartados libertaram janela: promove os que esperavam.
        self._fill_window(addr, out)
        if not self.retransmit.get(addr):
            self.retransmit.pop(addr, None)
        return out

    def _is_duplicate(self, st, tx_seq):
        # Chamado com self.lock adquirido. A tabela tem tamanho limitado e
        # vive com a sessão de quem enviou (publicador ou vizinho).
        seen = st.setdefault("seen", BoundedSet(DEDUP_WINDOW))
        return not seen.add_new(tx_seq)

    # Depois do controlo, estas rotinas tratam dos DATA, ACKs e retransmissões.
    def retransmit_loop(self):
        while not self.stop.is_set():
            # Uma exceção inesperada não pode matar a thread em silêncio:
            # o broker ficaria vivo mas sem retransmitir.
            try:
                self._retransmit_once()
            except Exception as e:
                self.warn("retransmit_loop: %r" % (e,))
            time.sleep(0.05)

    def _retransmit_once(self):
        now = time.monotonic()
        due = []
        with self.lock:
            for dest, pending in self.retransmit.items():
                est = self.est.get(dest)
                if est is None:
                    continue
                for tx_seq, state in list(pending.items()):
                    # RTO do destino, com recuo exponencial por retransmissão.
                    if now - state["last"] >= est.timeout(state["retx"]):
                        state["last"] = now
                        state["retx"] += 1
                        due.append((dest, tx_seq, state))
        for dest, tx_seq, state in due:
            # Entre a recolha e o envio pode ter chegado o ACK, um UNSUB ou uma
            # expulsão: só enviamos se o pacote ainda estiver pendente. O envio
            # fica dentro do lock para nada se meter entre a verificação e o
            # sendto (o sendto UDP não bloqueia).
            with self.lock:
                if self.retransmit.get(dest, {}).get(tx_seq) is not state:
                    continue
                try:
                    self.udp.sendto(state["pkt"], dest)
                except OSError:
                    # O pacote continua na fila: a próxima volta tenta outra vez.
                    pass

    def evict_loop(self):
        # Quem deixa de confirmar durante evict_after, tendo algo por receber,
        # é expulso. Vale para subscritores e para vizinhos.
        self._evict_last = time.monotonic()
        while not self.stop.is_set():
            # Como no retransmit_loop: uma exceção não pode desligar a expulsão.
            try:
                self._evict_once()
            except Exception as e:
                self.warn("evict_loop: %r" % (e,))
            time.sleep(0.1)

    def _evict_once(self):
        now = time.monotonic()
        changed = False
        with self.lock:
            if now - self._evict_last > 1.0:
                # O próprio broker esteve parado (SIGSTOP) ou sem CPU: os
                # ACKs que chegaram entretanto ainda estão no socket. Não
                # culpamos os destinos por um tempo em que não os ouvimos.
                for s in list(self.subs.values()) + list(self.peers.values()):
                    s["last_seen"] = now
            self._evict_last = now
            expired = [sid for sid, s in self.subs.items()
                       if s["addr"] in self.retransmit
                       and now - s["last_seen"] >= self.evict_after]
            for sid in expired:
                self._evict_subscriber(sid)
            gone = [sid for sid, p in self.peers.items()
                    if p["addr"] in self.retransmit
                    and now - p["last_seen"] >= self.evict_after]
            for sid in gone:
                self._drop_peer_locked(sid)
            changed = bool(expired or gone)
        if changed:
            self._sync_peers()

    def on_udp_ack(self, addr, tx_seq):
        out = []
        with self.lock:
            sid = self.by_addr.get(addr)
            st = self.subs.get(sid) or self.peers.get(sid)
            if st is not None:
                st["last_seen"] = time.monotonic()
            pending = self.retransmit.get(addr)
            if pending is None:
                return
            state = pending.pop(tx_seq, None)
            # Karn: só um pacote nunca retransmitido dá uma amostra de RTT.
            if state is not None and state["retx"] == 0 and addr in self.est:
                self.est[addr].sample(time.monotonic() - state["first"])
            # Abriu espaço na janela: seguem os que estavam à espera.
            self._fill_window(addr, out)
            if not pending:
                del self.retransmit[addr]
            # Ainda com o lock: um UNSUB ou uma expulsão não se mete entre a
            # entrada na janela e o envio.
            for dest, pkt in out:
                try:
                    self.udp.sendto(pkt, dest)
                except OSError:
                    pass

    def _fill_window(self, addr, targets):
        # Chamado com self.lock. Passa da fila de espera para a janela tantos
        # pacotes quantos couberem, e junta-os a targets para serem enviados.
        queue = self.backlog.get(addr)
        if not queue:
            return
        pending = self.retransmit.setdefault(addr, {})
        while queue and len(pending) < wire.WINDOW:
            seq, pkt, topic = queue.popleft()
            now = time.monotonic()
            pending[seq] = {"pkt": pkt, "last": now, "first": now, "retx": 0, "topic": topic}
            targets.append((addr, pkt))
        if not queue:
            del self.backlog[addr]

    def _enqueue(self, st, qos, msg_id, topic, content, targets):
        # Chamado com self.lock. Cada salto tem o seu próprio contador de
        # sequência: o tx_seq de quem nos enviou não é reutilizado.
        seq, st["tx"] = st["tx"], wire.seq_next(st["tx"])
        pkt = wire.enc_data(qos, seq, msg_id, topic, content)
        addr = st["addr"]
        if addr not in self.est:
            self.est[addr] = RttEstimator(wire.RTO_INITIAL, wire.RTO_MIN, wire.RTO_MAX)
        pending = self.retransmit.setdefault(addr, {})
        if not pending:
            # O prazo de expulsão conta a partir do momento em que passa a
            # haver algo por entregar a este destino.
            st["last_seen"] = time.monotonic()
        # Cada destino tem a sua janela: um subscritor parado só enche a sua
        # e não atrasa os outros.
        # O backlog não tem limite de propósito. Está limitado na prática por
        # evict_after: um destino que não confirma nada durante evict_after
        # é expulso e o seu backlog descartado, por isso nunca guarda mais do
        # que ~evict_after x (soma dos rate dos fluxos que lhe interessam)
        # pacotes. Um limite fixo obrigaria a deitar fora publicações (ou a
        # expulsar) antes de evict_after, o que o enunciado proíbe.
        self.backlog.setdefault(addr, deque()).append((seq, pkt, topic))
        self._fill_window(addr, targets)

    def on_data(self, data, addr):
        d = wire.dec_data(data)
        if d is None or not valid_topic(d[3]):
            return
        hdr_qos, tx_seq, msg_id, topic, content = d
        with self.lock:
            sid_src = self.by_addr.get(addr)
            if sid_src in self.pubs:
                # Veio de um publicador: o fluxo tem de estar registado.
                st = self.pubs[sid_src]
                info = self.topics.get(topic)
                qos_flow = info["qos"] if info is not None else None
                subs = info["subs"] if info is not None else {}
            elif sid_src in self.peers:
                # Veio de um vizinho: o fluxo foi registado noutro broker, por
                # isso o qos do fluxo viaja no cabeçalho.
                st = self.peers[sid_src]
                qos_flow = hdr_qos if hdr_qos in (1, 2) else None
                subs = self._resolve(topic)
            else:
                return
            st["last_seen"] = time.monotonic()

            # O ACK a quem enviou é tratado mesmo quando o DATA é repetido.
            # Só G2 consulta a tabela de duplicados (secção 4): em G1 uma
            # publicação retransmitida segue as vezes que chegar.
            duplicate = qos_flow == 2 and self._is_duplicate(st, tx_seq)
            targets = []
            if qos_flow is not None and not duplicate:
                # Subscritores deste broker.
                for sid, q in subs.items():
                    s = self.subs.get(sid)
                    if s is None:
                        continue
                    self._enqueue(s, min(q, qos_flow), msg_id, topic, content, targets)
                # Vizinhos com interesse: uma cópia por vizinho, e nunca de
                # volta para aquele de onde a publicação veio (split horizon).
                vizinhos = set()
                for f in candidate_filters(topic):
                    vizinhos |= self.routes.get(f, set())
                vizinhos.discard(sid_src)
                for pid in vizinhos:
                    p = self.peers.get(pid)
                    if p is not None:
                        self._enqueue(p, qos_flow, msg_id, topic, content, targets)
            # Ainda com o lock: um UNSUB ou uma expulsão não se mete entre a
            # decisão de entregar e o envio (o sendto UDP não bloqueia).
            # Num duplicado G2, targets vem vazio.
            for dest, pkt in targets:
                try:
                    self.udp.sendto(pkt, dest)
                except OSError as e:
                    # Não falhamos a entrega aos outros destinos por causa
                    # de um destino; a fila fica pronta para a retransmissão.
                    self.warn("sendto %s: %r" % (dest, e))
        try:
            self.udp.sendto(wire.enc_udp_ack(tx_seq), addr)
        except OSError:
            pass