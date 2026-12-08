class Config: 
    # comentário, e o valor é um primeiro termo seguido de opções nome=valor.
    # O sistema não tem valores por omissão: uma chave em falta é um erro.
    def __init__(self, path):
        self.path = path
        # Cada chave pode aparecer mais do que uma vez:
        # chave -> [(valor_principal, {opcoes})].
        self.items = {}
        try:
            f = open(path, "r", encoding="utf-8")
        except OSError as e:
            raise SystemExit("config %s: %s" % (path, e.strerror))
        with f:
            for n, raw in enumerate(f, 1):
                line = raw.split("#", 1)[0].strip()
                if not line:
                    continue
                if "=" not in line:
                    raise SystemExit("config %s:%d: falta '='" % (path, n))
                key, value = line.split("=", 1)
                tokens = value.split()
                if not tokens:
                    raise SystemExit("config %s:%d: '%s' sem valor" % (path, n, key.strip()))
                opts = {}
                for tok in tokens[1:]:
                    if "=" not in tok:
                        raise SystemExit("config %s:%d: opção '%s' sem '='" % (path, n, tok))
                    name, v = tok.split("=", 1)
                    opts[name] = v
                self.items.setdefault(key.strip(), []).append((tokens[0], opts))

    def get(self, key):
        # Chaves da Tabela 4: aparecem exatamente uma vez.
        vals = self.items.get(key)
        if not vals:
            raise SystemExit("config %s: falta a chave '%s'" % (self.path, key))
        if len(vals) > 1:
            raise SystemExit("config %s: a chave '%s' aparece %d vezes" % (self.path, key, len(vals)))
        return vals[0][0]

    def get_int(self, key):
        try:
            return int(self.get(key))
        except ValueError:
            raise SystemExit("config %s: '%s' não é um inteiro" % (self.path, key))

    def get_float(self, key):
        try:
            return float(self.get(key))
        except ValueError:
            raise SystemExit("config %s: '%s' não é um número" % (self.path, key))

    def get_addr(self, key):
        # Usamos o último ':' para não partir o endereço antes da porta.
        try:
            host, port = self.get(key).rsplit(":", 1)
            return host, int(port)
        except ValueError:
            raise SystemExit("config %s: '%s' não está no formato endereço:porta" % (self.path, key))

    def all(self, key):
        # Chaves da Tabela 5: zero ou mais vezes, pela ordem do ficheiro.
        return self.items.get(key, [])

    def opt(self, key, opts, name):
        # Opção obrigatória de um valor (ex.: qos= de um publish).
        if name not in opts:
            raise SystemExit("config %s: '%s' sem a opção %s=" % (self.path, key, name))
        return opts[name]
