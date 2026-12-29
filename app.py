"""
Carteira de Investimentos - Rebalanceamento Dinâmico (multi-usuário)

- Login / cadastro (cada pessoa cria sua conta)
- Cada usuário cria várias carteiras; carteiras são privadas — cada um só vê
  (e edita) as próprias. Antes de 2026-08-31 todo mundo via a carteira de
  todo mundo (só a edição era travada); mudou a pedido do Rafael.
- Cotação e Valor Patrimonial em tempo real (Yahoo Finance + Fundamentus)
- Roda com SQLite local OU PostgreSQL na nuvem (Render) via DATABASE_URL
"""
import csv
import io
import json
import os
import re
import statistics
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from concurrent.futures import TimeoutError as FuturesTimeoutError
from datetime import datetime, timedelta

import requests
import yfinance as yf
from flask import (Flask, jsonify, request, render_template, redirect,
                   url_for, flash, abort, send_file)
from flask_sqlalchemy import SQLAlchemy
from sqlalchemy import event
from sqlalchemy.exc import IntegrityError
from flask_login import (LoginManager, UserMixin, login_user, logout_user,
                         login_required, current_user)
from werkzeug.security import generate_password_hash, check_password_hash

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY", "troque-esta-chave-em-producao")

# Banco: PostgreSQL na nuvem (DATABASE_URL) ou SQLite local
db_url = os.environ.get("DATABASE_URL", "")
if db_url.startswith("postgres://"):           # Render/Neon usam esse prefixo antigo
    db_url = db_url.replace("postgres://", "postgresql://", 1)
# Força o driver psycopg2 (é o que está no requirements.txt) — "postgresql://" sozinho,
# sem versão travada nas dependências, corre o risco de pegar uma versão nova do
# SQLAlchemy que tenta usar o driver "psycopg" (v3) por padrão, que a gente não instala.
# Foi exatamente isso que derrubou o deploy de 26/09/2026 com "ModuleNotFoundError:
# No module named 'psycopg'" — o app nem chegava a subir.
if db_url.startswith("postgresql://") and "+" not in db_url.split("://", 1)[0]:
    db_url = db_url.replace("postgresql://", "postgresql+psycopg2://", 1)
app.config["SQLALCHEMY_DATABASE_URI"] = db_url or "sqlite:///" + os.path.join(BASE_DIR, "carteira.db")
app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = False
# O Render (plano grátis) hiberna o site por inatividade, e o Neon (também grátis)
# suspende a conexão com o banco depois de um tempo parado. Quando o site acorda,
# o SQLAlchemy tentava reaproveitar uma conexão que já tinha morrido do lado do
# banco, e isso derrubava a página com "SSL connection has been closed
# unexpectedly" (500). pool_pre_ping testa a conexão antes de cada uso e reconecta
# sozinho se precisar; pool_recycle descarta conexões paradas há mais de 4 min,
# antes do Neon suspendê-las por conta própria.
app.config["SQLALCHEMY_ENGINE_OPTIONS"] = {"pool_pre_ping": True, "pool_recycle": 240}
# Sem tempo limite nenhum, uma conexão ou consulta travada no Postgres prendia o processo
# inteiro pra sempre — foi o que aconteceu no incidente de 02/10/2026 (gunicorn subia,
# ficava escutando na porta, e nunca respondia nada; o banco em si estava saudável, mas
# sem conseguir provar isso rápido o jeito foi reiniciar o serviço manualmente). connect_timeout
# cobre a conexão em si; statement_timeout (logo abaixo, via evento "connect") cobre cada
# consulta individual — os dois juntos garantem que, se isso se repetir, o processo falha
# rápido com um erro visível em vez de ficar pendurado pra sempre.
if db_url.startswith("postgresql"):
    app.config["SQLALCHEMY_ENGINE_OPTIONS"]["connect_args"] = {"connect_timeout": 10}

db = SQLAlchemy(app)
if db_url.startswith("postgresql"):
    # statement_timeout não pode ir como parâmetro de conexão (connect_args) — o endpoint
    # "-pooler" do Neon (PgBouncer) rejeita com "unsupported startup parameter". Setar via
    # SET logo após abrir a conexão funciona normalmente. db.engine só existe dentro de um
    # contexto de aplicação no Flask-SQLAlchemy 3.x, por isso o "with" aqui.
    with app.app_context():
        @event.listens_for(db.engine, "connect")
        def _definir_statement_timeout(conexao_dbapi, _registro_conexao):
            with conexao_dbapi.cursor() as cur:
                cur.execute("SET statement_timeout = 30000")  # ms — teto por consulta
login_manager = LoginManager(app)
login_manager.login_view = "login"


# --------------------------------------------------------------------------- #
# Modelos
# --------------------------------------------------------------------------- #

class User(UserMixin, db.Model):
    id = db.Column(db.Integer, primary_key=True)
    nome = db.Column(db.String(80), unique=True, nullable=False)
    senha_hash = db.Column(db.String(255), nullable=False)
    carteiras = db.relationship("Carteira", backref="dono", cascade="all, delete-orphan")

    def set_senha(self, s):
        self.senha_hash = generate_password_hash(s)

    def check_senha(self, s):
        return check_password_hash(self.senha_hash, s)


class Carteira(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("user.id"), nullable=False)
    nome = db.Column(db.String(120), nullable=False)
    carteira_ideal = db.Column(db.Float, default=0)
    renda_ref = db.Column(db.Float, default=3457)   # legado: valor padrão p/ anos sem valor próprio
    renda_ref_json = db.Column(db.Text, default="")  # {"2017": 1000, "2018": 1200, ...} - por ano
    salario_minimo = db.Column(db.Float, default=0)   # legado: valor padrão p/ anos sem valor próprio
    salario_minimo_json = db.Column(db.Text, default="")  # {"2017": 937, "2018": 954, ...} - por ano
    anos_json = db.Column(db.Text, default="")      # anos extras criados manualmente (ex.: "2017,2018")
    moeda = db.Column(db.String(3), default="BRL")  # BRL ou USD (só formatação de exibição)
    # prejuízo de renda variável (regime comum: ações+opções) vindo de ANTES do histórico
    # lançado no app — ex.: saldo que já constava na declaração de IR do ano anterior,
    # numa outra corretora, etc. Entra como ponto de partida da compensação do primeiro
    # mês com dado (Receita permite compensar prejuízo sem limite de prazo).
    prejuizo_inicial_ir = db.Column(db.Float, default=0)
    # mesma ideia, mas pro regime próprio de FII (prejuízo de FII não mistura com
    # ações/opções — ver VendaAtivo)
    prejuizo_inicial_fii = db.Column(db.Float, default=0)
    assets = db.relationship("Asset", backref="carteira", cascade="all, delete-orphan")
    # Faltava isso: sem essa relação, apagar uma carteira só limpava os ativos do
    # Rebalanceamento (assets acima) — os da Rentabilidade (RentAtivo/RentMov) ficavam
    # pra trás, presos numa carteira_id que não existe mais, e o banco recusava o DELETE
    # por violar a chave estrangeira. Só não tinha aparecido antes porque nenhuma carteira
    # com dado de Rentabilidade tinha sido excluída ainda.
    rentativos = db.relationship("RentAtivo", cascade="all, delete-orphan")
    opcoes = db.relationship("OpcaoOp", cascade="all, delete-orphan")
    vendas_ativos = db.relationship("VendaAtivo", cascade="all, delete-orphan")
    restituicoes_capital = db.relationship("RestituicaoCapital", cascade="all, delete-orphan")
    darfs = db.relationship("DarfPagamento", cascade="all, delete-orphan")


class Asset(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    carteira_id = db.Column(db.Integer, db.ForeignKey("carteira.id"), nullable=False)
    ticker = db.Column(db.String(40), nullable=False)
    classe = db.Column(db.String(40), default="")
    segmento = db.Column(db.String(60), default="")
    num_acoes = db.Column(db.Float, default=0)
    preco_medio = db.Column(db.Float, default=0)
    pct_ideal = db.Column(db.Float, default=0)
    preco = db.Column(db.Float, default=0)
    vpa = db.Column(db.Float, default=0)
    pvp = db.Column(db.Float, default=0)
    dy = db.Column(db.Float, default=0)
    manual = db.Column(db.Integer, default=0)
    vpa_manual = db.Column(db.Integer, default=0)
    ordem = db.Column(db.Integer, default=0)
    updated_at = db.Column(db.String(40), default="")
    # esconde o ativo só da lista da aba Preço Teto (ele continua existindo normalmente no
    # Rebalanceamento) — pra ativos como títulos públicos e fundos de investimento, que não
    # fazem sentido nessa conta
    oculto_preco_teto = db.Column(db.Integer, default=0)
    premissas_teto = db.relationship("PrecoTetoPremissa", cascade="all, delete-orphan")


class PrecoTetoPremissa(db.Model):
    """Premissas que o usuário informa pra calcular o preço teto de um ativo por um
    método específico (Bazin, Barsi, e outros que vierem depois). Os campos que cada
    método precisa mudam (Bazin usa dividendo de 12 meses, Barsi usa soma de 60 meses),
    então ficam guardados livres num JSON em vez de uma coluna fixa por campo — assim dá
    pra "encaixar" um método novo sem alterar o schema do banco."""
    id = db.Column(db.Integer, primary_key=True)
    asset_id = db.Column(db.Integer, db.ForeignKey("asset.id"), nullable=False)
    metodo = db.Column(db.String(20), nullable=False)  # bazin, barsi, ...
    dados_json = db.Column(db.Text, default="{}")
    atualizado_em = db.Column(db.DateTime)  # quando as premissas foram salvas pela última vez;
    # None em registros salvos antes desse campo existir — sem data, sem aviso de "desatualizado"
    __table_args__ = (db.UniqueConstraint("asset_id", "metodo"),)


class RentAtivo(db.Model):
    """Ativo/fundo acompanhado no módulo de rentabilidade mensal."""
    id = db.Column(db.Integer, primary_key=True)
    carteira_id = db.Column(db.Integer, db.ForeignKey("carteira.id"), nullable=False)
    nome = db.Column(db.String(80), nullable=False)
    ordem = db.Column(db.Integer, default=0)
    is_caixa = db.Column(db.Integer, default=0)   # legado; substituído por classe == "Caixa"
    classe = db.Column(db.String(30), default="")  # Caixa, Renda Fixa, Tesouro Direto, Ações, FII, FII Infra
    inicio_ano = db.Column(db.Integer)   # ano/mês em que o ativo foi criado; None = sem restrição (legado)
    inicio_mes = db.Column(db.Integer)   # não aparece em períodos anteriores a isso
    movs = db.relationship("RentMov", backref="ativo", cascade="all, delete-orphan")


class RentMov(db.Model):
    """Lançamento mensal de um ativo (aporte, resgate, proventos, valor final)."""
    id = db.Column(db.Integer, primary_key=True)
    ativo_id = db.Column(db.Integer, db.ForeignKey("rent_ativo.id"), nullable=False)
    ano = db.Column(db.Integer, nullable=False)
    mes = db.Column(db.Integer, nullable=False)
    valor_base = db.Column(db.Float, default=0)   # usado só quando não há mês anterior
    aporte = db.Column(db.Float, default=0)
    resgate = db.Column(db.Float, default=0)
    proventos = db.Column(db.Float, default=0)
    # remuneração líquida de empréstimo de ações (aluguel/BTC) recebida nesse ativo nesse
    # mês — dinheiro de verdade, igual provento, mas separado pra dar pra ver "quanto essa
    # ação rendeu de aluguel" isolado (entra no cálculo de retorno igual provento)
    aluguel = db.Column(db.Float, default=0)
    # JCP (Juros sobre Capital Próprio) recebido nesse ativo nesse mês — separado de
    # "proventos" (que a partir de agora passa a representar só dividendo mesmo) porque pro
    # Imposto de Renda os dois são linhas bem diferentes: dividendo é isento, JCP sofre 15%
    # de IR retido na fonte e entra como rendimento de tributação exclusiva. Lançamentos
    # ANTERIORES à criação desse campo continuam com JCP misturado dentro de "proventos" —
    # não tem como separar retroativamente o que já foi lançado sem essa distinção.
    jcp = db.Column(db.Float, default=0)
    # Rendimento mensal distribuído por FII — também separado de "proventos" (que fica só
    # dividendo de ação) pelo mesmo motivo do JCP: embora dividendo e rendimento de FII sejam
    # os dois isentos de IR, entram em linhas diferentes da ficha de Rendimentos Isentos da
    # declaração (dividendo tem código próprio; FII tem o dele). Lançamentos ANTERIORES a
    # esse campo continuam com o valor de FII misturado dentro de "proventos".
    rendimento_fii = db.Column(db.Float, default=0)
    # Rendimento de FII DE INFRAESTRUTURA (CRI/debênture incentivada etc.) separado do FII
    # "comum" de propósito — o governo vem estudando tributar essa classe especificamente
    # (hoje ainda isenta igual qualquer FII), e com esse valor isolado dá pra simular o
    # impacto na carteira sem precisar separar na mão. NUNCA entra somado dentro de
    # "proventos"/"dividendos" (mesmo tratamento do JCP e do Aluguel) — o objetivo aqui é
    # exatamente poder isolar esse número, não escondê-lo dentro de outro total.
    rendimento_fii_infra = db.Column(db.Float, default=0)
    # SEM default=0 de propósito: precisa dar pra distinguir "usuário lançou 0
    # porque a posição zerou de verdade" de "usuário ainda não fechou o mês e
    # não mexeu nesse campo". Com default=0, um mês com só aporte/proventos
    # lançados (valor final ainda em branco) calculava a rentabilidade como se
    # o saldo tivesse ido a zero — rentabilidade de quase -100%. Deixando None
    # até a pessoa preencher de verdade, rent_compute() usa o saldo anterior
    # como estimativa enquanto o mês não fecha (ver `if final is None` abaixo).
    valor_final = db.Column(db.Float)
    __table_args__ = (db.UniqueConstraint("ativo_id", "ano", "mes"),)


class OpcaoOp(db.Model):
    """Venda coberta de put/call (geração de renda com opções). `premio` e
    `custo_recompra` guardam o valor POR OPÇÃO (como é cotado na B3, geralmente
    centavos) — o total em dinheiro é esse valor × `quantidade`, calculado no
    front-end. O campo `status` só registra o que aconteceu no fim: virou pó
    (expirou sem exercício), foi exercida, ou foi recomprada antes do
    vencimento (aí sim há um custo pra fechar, que abate do prêmio)."""
    id = db.Column(db.Integer, primary_key=True)
    carteira_id = db.Column(db.Integer, db.ForeignKey("carteira.id"), nullable=False)
    ativo = db.Column(db.String(40), nullable=False, default="")
    tipo = db.Column(db.String(4), nullable=False, default="PUT")   # PUT ou CALL
    # direção da operação — o usuário só faz venda coberta (gera o prêmio), mas o campo
    # existe pra deixar registrado explicitamente e permitir compra de opção também
    operacao = db.Column(db.String(6), nullable=False, default="venda")  # venda ou compra
    data_abertura = db.Column(db.String(10), default="")     # YYYY-MM-DD
    data_vencimento = db.Column(db.String(10), default="")   # YYYY-MM-DD
    strike = db.Column(db.Float, default=0)
    quantidade = db.Column(db.Float, default=0)   # nº de ações cobertas (não "contratos")
    premio = db.Column(db.Float, default=0)       # valor por opção, recebido na abertura
    status = db.Column(db.String(12), default="aberta")  # aberta, po, exercida, recomprada
    data_fechamento = db.Column(db.String(10), default="")
    custo_recompra = db.Column(db.Float, default=0)   # valor por opção, pago pra fechar antes do vencimento
    # preço médio que o usuário já tinha na ação ANTES dessa call ser exercida — só faz
    # sentido pra CALL exercida (aí ele vendeu a ação pelo strike): dá pra calcular o
    # lucro da venda da ação (strike - preco_medio) além do prêmio da opção em si
    preco_medio = db.Column(db.Float, default=0)
    # custo de corretagem cobrado no exercício — valor TOTAL já calculado pela corretora
    # (varia por operação, cada corretora tem sua própria tabela; o usuário digita o
    # valor final, não dá pra recalcular aqui)
    custo_exercicio = db.Column(db.Float, default=0)
    obs = db.Column(db.Text, default="")
    ordem = db.Column(db.Integer, default=0)


class VendaAtivo(db.Model):
    """Venda de ação ou cota de FII no mercado à vista, FORA de opção (sem passar por
    OpcaoOp) — ex.: venda direta de uma ação que você já tinha, não gerada por exercício.
    Existe separado de OpcaoOp porque a regra de IR é bem diferente por classe:
      - 'acao': entra no MESMO regime comum das opções/exercícios (15%, mesmo prejuízo
        acumulado), e é a ÚNICA categoria que testa a isenção de R$20mil/mês de verdade
        (venda por exercício de opção nunca tem essa isenção — ver calcular_ir_opcoes).
      - 'fii': regime totalmente separado — sempre tributável a 20%, NUNCA tem isenção
        de R$20mil (Lei 11.196/2005, art. 3º, XIII), e o prejuízo de FII só compensa
        prejuízo de FII (não mistura com ações/opções)."""
    id = db.Column(db.Integer, primary_key=True)
    carteira_id = db.Column(db.Integer, db.ForeignKey("carteira.id"), nullable=False)
    ticker = db.Column(db.String(40), nullable=False, default="")
    classe = db.Column(db.String(6), nullable=False, default="acao")  # acao ou fii
    data_venda = db.Column(db.String(10), default="")   # YYYY-MM-DD
    quantidade = db.Column(db.Float, default=0)
    valor_venda = db.Column(db.Float, default=0)    # total recebido na venda
    custo_total = db.Column(db.Float, default=0)     # custo de aquisição total das cotas/ações vendidas
    demais_custos = db.Column(db.Float, default=0)   # corretagem/emolumentos da venda
    obs = db.Column(db.Text, default="")


class RestituicaoCapital(db.Model):
    """Restituição/devolução de capital social — a empresa devolve parte do capital ao
    acionista (ex.: 'RESTITUIÇÃO DE CAPITAL - À VISTA' no extrato da corretora), diferente
    de dividendo (renda) e de venda (alienação). Regra de IR: até o custo de aquisição que
    ainda resta no ativo, não é tributado — só abate esse custo (reduz o preço médio no
    Rebalanceamento). O que ultrapassar vira ganho de capital tributável, no mesmo regime
    de uma venda de ação (ver calcular_ir_restituicao_capital).

    `custo_abatido` é gravado no momento do lançamento (não recalculado depois) — é o
    quanto do preço médio do ativo foi de fato abatido ali, usado tanto pra mostrar o
    'resultado' dessa linha (valor_recebido - custo_abatido = excedente tributável) quanto
    pra poder DESFAZER o abatimento no preço médio se o usuário excluir o lançamento.

    IMPORTANTE (ainda sem jurisprudência 100% pacífica, avisado no app): o excedente aqui
    NUNCA é tratado como isento da isenção de R$20mil/mês — restituição de capital não é
    uma alienação no sentido usado por essa isenção. É a leitura conservadora; vale
    confirmar com um contador se o valor for relevante."""
    id = db.Column(db.Integer, primary_key=True)
    carteira_id = db.Column(db.Integer, db.ForeignKey("carteira.id"), nullable=False)
    ticker = db.Column(db.String(40), nullable=False, default="")
    classe = db.Column(db.String(6), nullable=False, default="acao")  # acao ou fii
    data = db.Column(db.String(10), default="")   # YYYY-MM-DD
    valor_recebido = db.Column(db.Float, default=0)
    custo_abatido = db.Column(db.Float, default=0)
    obs = db.Column(db.Text, default="")


class DarfPagamento(db.Model):
    """Registro manual de 'já paguei essa DARF' — mês+regime da tabela de Imposto de
    Renda da aba Opções. Não guarda o valor calculado (isso é sempre recalculado a
    partir das operações); só a confirmação de pagamento, pra virar um check visual."""
    id = db.Column(db.Integer, primary_key=True)
    carteira_id = db.Column(db.Integer, db.ForeignKey("carteira.id"), nullable=False)
    mes = db.Column(db.String(7), nullable=False)     # YYYY-MM
    regime = db.Column(db.String(6), nullable=False)  # comum ou day
    data_pagamento = db.Column(db.String(10), default="")
    valor_pago = db.Column(db.Float, default=0)
    __table_args__ = (db.UniqueConstraint("carteira_id", "mes", "regime"),)


class HistoricoPreco(db.Model):
    """Cache do preço de fechamento mensal de um ticker (BackTest). Mês fechado nunca muda
    de valor, então uma vez salvo não precisa buscar de novo — só o mês corrente é
    recalculado a cada simulação. Não tem carteira_id: o mesmo ticker usado em carteiras
    ou simulações diferentes compartilha a mesma linha de cache."""
    id = db.Column(db.Integer, primary_key=True)
    ticker = db.Column(db.String(20), nullable=False)
    mes = db.Column(db.String(7), nullable=False)   # YYYY-MM
    preco = db.Column(db.Float, nullable=False)
    __table_args__ = (db.UniqueConstraint("ticker", "mes"),)


class HistoricoProvento(db.Model):
    """Cache de dividendo/JCP/rendimento pago por um ticker, por mês de pagamento
    (somado quando cai mais de um pagamento no mesmo mês)."""
    id = db.Column(db.Integer, primary_key=True)
    ticker = db.Column(db.String(20), nullable=False)
    mes = db.Column(db.String(7), nullable=False)   # YYYY-MM (mês do pagamento)
    valor = db.Column(db.Float, nullable=False)     # valor por ação/cota, somado no mês
    __table_args__ = (db.UniqueConstraint("ticker", "mes"),)


class HistoricoIndice(db.Model):
    """Cache do fator de retorno mensal (1.0089 = +0,89% no mês) do CDI e do Ibovespa —
    compartilhado por todo mundo, não depende de usuário/carteira."""
    id = db.Column(db.Integer, primary_key=True)
    indice = db.Column(db.String(10), nullable=False)  # "CDI" ou "IBOV"
    mes = db.Column(db.String(7), nullable=False)       # YYYY-MM
    fator = db.Column(db.Float, nullable=False)
    __table_args__ = (db.UniqueConstraint("indice", "mes"),)


@login_manager.user_loader
def load_user(uid):
    return db.session.get(User, int(uid))


# --------------------------------------------------------------------------- #
# Cotações (Yahoo Finance + Fundamentus)
# --------------------------------------------------------------------------- #

def yahoo_symbol(ticker: str, moeda: str = "BRL") -> str:
    t = ticker.strip().upper()
    if "." in t or "-" in t:
        return t
    if moeda == "USD":
        return t  # ativos dos EUA (NYSE/NASDAQ) não usam sufixo no Yahoo Finance
    return t + ".SA"


def fetch_fundamentus_vp(ticker: str):
    t = ticker.strip().upper()
    try:
        html = requests.get(
            "https://www.fundamentus.com.br/detalhes.php?papel=" + t,
            headers={"User-Agent": "Mozilla/5.0"}, timeout=15,
        ).content.decode("latin-1")
        m = re.search(r"VP/Cota.*?>\s*([\d\.,]+)\s*</span>", html, re.S)
        if m:
            return float(m.group(1).replace(".", "").replace(",", "."))
    except Exception:  # noqa: BLE001
        pass
    return None


def parse_num_br(s: str):
    """'1.234,56' -> 1234.56 (número no formato brasileiro: ponto de milhar, vírgula decimal)."""
    try:
        return float(s.replace(".", "").replace(",", "."))
    except (ValueError, AttributeError):
        return None


INVESTIDOR10_HEADERS = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"}

# tipos de evento na tabela de histórico de proventos que NÃO são dinheiro pago de verdade
# (são eventos societários — bonificação/desdobramento mudam a quantidade de ações, não
# distribuem valor) e por isso não entram na soma de dividendos
_TIPOS_PROVENTO_NAO_CAIXA = ("bonific", "desdobr", "grupam")


def soma_dividendos_60m(html: str) -> float | None:
    """Soma o valor pago por ação (coluna 'valor') de cada linha da tabela de histórico de
    proventos ('table-dividends-history') cuja 'data com' caiu nos últimos 60 meses. O regex
    não fecha a última </td> logo após o número porque várias linhas têm um tooltip
    (<span>...) colado depois do valor — fechar ali derrubava boa parte das linhas antigas."""
    m = re.search(r'<table id="table-dividends-history".*?</table>', html, re.S)
    if not m:
        return None
    linhas = re.findall(
        r'<tr class="visible-(?:even|odd)">\s*<td class="text-center">([^<]*)</td>\s*'
        r'<td class="text-center">([^<]*)</td>\s*<td class="text-center">([^<]*)</td>\s*'
        r'<td class="text-center">\s*([\d.,]+)', m.group(0))
    if not linhas:
        return None
    limite = datetime.now() - timedelta(days=365 * 5)
    soma = 0.0
    achou_alguma = False
    for tipo, data_com, _pagamento, valor in linhas:
        if any(t in tipo.strip().lower() for t in _TIPOS_PROVENTO_NAO_CAIXA):
            continue
        try:
            dt = datetime.strptime(data_com.strip(), "%d/%m/%Y")
        except ValueError:
            continue
        if dt > datetime.now() or dt < limite:
            continue
        v = parse_num_br(valor.strip())
        if v is not None:
            soma += v
            achou_alguma = True
    return round(soma, 4) if achou_alguma else None


# cache simples em memória (o processo inteiro compartilha o mesmo valor — não é por usuário
# nem por ativo) pros dois dados "macro" do Fluxo Descontado: mudam no máximo 1x por dia útil,
# então não faz sentido baixar de novo a cada clique. 12h é só uma margem de segurança.
_CACHE_MACRO = {}
_CACHE_MACRO_TTL = 12 * 3600


def _cache_macro_get_ou_calcula(chave, calcula):
    agora = time.time()
    cache = _CACHE_MACRO.get(chave)
    if cache and (agora - cache["ts"]) < _CACHE_MACRO_TTL:
        return cache["valor"]
    valor = calcula()
    _CACHE_MACRO[chave] = {"valor": valor, "ts": agora}
    return valor


def fetch_ipca_focus() -> dict:
    """IPCA esperado pros próximos 12 meses, direto do Boletim Focus (Banco Central) — mediana
    suavizada com base ampla de respondentes, é o número que costuma ser citado como 'o IPCA
    projetado pelo mercado'. API pública oficial do BCB, sem chave nem autenticação."""
    def calcula():
        try:
            url = ("https://olinda.bcb.gov.br/olinda/servico/Expectativas/versao/v1/odata/"
                   "ExpectativasMercadoInflacao12Meses?$top=1&$format=json&$orderby=Data desc"
                   "&$filter=Indicador eq 'IPCA' and Suavizada eq 'S' and baseCalculo eq 0")
            r = requests.get(url, headers={"Accept": "application/json"}, timeout=15)
            r.raise_for_status()
            valores = r.json().get("value") or []
            if not valores:
                return {"ipca_estimado": None, "data": None, "erro": "Focus não retornou dados"}
            v = valores[0]
            return {"ipca_estimado": round(v["Mediana"], 4), "data": v["Data"], "erro": None}
        except Exception as e:  # noqa: BLE001
            return {"ipca_estimado": None, "data": None, "erro": str(e)}
    return _cache_macro_get_ou_calcula("ipca_focus", calcula)


def fetch_juro_titulo_longo() -> dict:
    """Taxa real (juro título) do Tesouro IPCA+ de prazo mais longo disponível hoje — dado
    oficial do Tesouro Transparente (portal de dados abertos do governo, não confundir com o
    site tesourodireto.com.br, que tem proteção anti-robô e não dá pra automatizar).
    O arquivo é o histórico completo (~15MB, todos os títulos desde 2004) — filtra só o
    'Tesouro IPCA+' (sem juros semestrais, é o mais simples de interpretar como taxa real
    pura) na data mais recente, pegando o de vencimento mais distante."""
    def calcula():
        try:
            url = ("https://www.tesourotransparente.gov.br/ckan/dataset/"
                   "df56aa42-484a-4a59-8184-7676580c81e3/resource/"
                   "796d2059-14e9-44e3-80c9-2d9e30b405c1/download/precotaxatesourodireto.csv")
            r = requests.get(url, headers=INVESTIDOR10_HEADERS, timeout=30)
            r.raise_for_status()
            reader = csv.reader(io.StringIO(r.content.decode("latin-1")), delimiter=";")
            next(reader, None)  # cabeçalho
            data_mais_recente, melhor = None, None
            for row in reader:
                if len(row) < 5 or row[0].strip() != "Tesouro IPCA+":
                    continue
                try:
                    d_base = datetime.strptime(row[2].strip(), "%d/%m/%Y")
                    d_venc = datetime.strptime(row[1].strip(), "%d/%m/%Y")
                except ValueError:
                    continue
                if data_mais_recente is None or d_base > data_mais_recente:
                    data_mais_recente, melhor = d_base, None
                if d_base == data_mais_recente and (melhor is None or d_venc > melhor[0]):
                    melhor = (d_venc, parse_num_br(row[4]))
            if not melhor:
                return {"juro_titulo": None, "vencimento": None, "data": None,
                        "erro": "Tesouro IPCA+ não encontrado no arquivo"}
            return {"juro_titulo": melhor[1], "vencimento": melhor[0].strftime("%Y"),
                    "data": data_mais_recente.strftime("%Y-%m-%d"), "erro": None}
        except Exception as e:  # noqa: BLE001
            return {"juro_titulo": None, "vencimento": None, "data": None, "erro": str(e)}
    return _cache_macro_get_ou_calcula("juro_titulo_longo", calcula)


def fetch_juro_titulo_curto() -> dict:
    """Taxa real (juro título) do Tesouro IPCA+ de vencimento mais PRÓXIMO que ainda está
    REALMENTE em oferta pra compra nova — mesma fonte oficial do fetch_juro_titulo_longo, só
    que pegando o menor vencimento em vez do maior. É o benchmark usado no método de Preço
    Teto 'IPCA+ (FII)': a ideia (vídeo do Léo, Investidor Sardinha) é comparar o FII com o
    título público mais curto possível, porque isso é o que "exige mais" do fundo.

    O arquivo do Tesouro Transparente NÃO tem um campo "ainda ofertado pra compra?" — ele
    continua publicando preço/taxa de títulos que já "rodaram" (saíram da lista de compra
    nova e só servem mais pra resgate de quem já tem), então pegar literalmente o menor
    vencimento do arquivo pega um título que na prática não dá mais pra comprar (foi o que
    aconteceu com o IPCA+ 2029 em nov/2026, que sumiu da compra bem antes de vencer, com o
    2032 virando o mais curto de verdade). Como o arquivo não diferencia isso, a aproximação
    é um prazo mínimo até o vencimento (4 anos) — folga confortável acima do que o Tesouro
    historicamente usa pra "rodar" o papel, sem chutar o ano exato (que muda com o tempo)."""
    PRAZO_MINIMO_DIAS = 4 * 365  # ver explicação acima — aproximação, não regra oficial documentada
    def calcula():
        try:
            url = ("https://www.tesourotransparente.gov.br/ckan/dataset/"
                   "df56aa42-484a-4a59-8184-7676580c81e3/resource/"
                   "796d2059-14e9-44e3-80c9-2d9e30b405c1/download/precotaxatesourodireto.csv")
            r = requests.get(url, headers=INVESTIDOR10_HEADERS, timeout=30)
            r.raise_for_status()
            reader = csv.reader(io.StringIO(r.content.decode("latin-1")), delimiter=";")
            next(reader, None)  # cabeçalho
            data_mais_recente, melhor = None, None
            hoje = datetime.now()
            limite = hoje + timedelta(days=PRAZO_MINIMO_DIAS)
            for row in reader:
                if len(row) < 5 or row[0].strip() != "Tesouro IPCA+":
                    continue
                try:
                    d_base = datetime.strptime(row[2].strip(), "%d/%m/%Y")
                    d_venc = datetime.strptime(row[1].strip(), "%d/%m/%Y")
                except ValueError:
                    continue
                if d_venc < limite:
                    continue  # provavelmente já saiu de oferta pra compra nova (só resgate)
                if data_mais_recente is None or d_base > data_mais_recente:
                    data_mais_recente, melhor = d_base, None
                if d_base == data_mais_recente and (melhor is None or d_venc < melhor[0]):
                    # "Taxa Compra" é a rentabilidade bruta garantida levando o título até o
                    # vencimento (índice 3) — "Taxa Venda" (índice 4) é só pra quem revende
                    # antecipado ao Tesouro, não é a taxa que o comprador trava
                    melhor = (d_venc, parse_num_br(row[3]))
            if not melhor:
                return {"juro_titulo": None, "vencimento": None, "data": None,
                        "erro": "Tesouro IPCA+ não encontrado no arquivo"}
            return {"juro_titulo": melhor[1], "vencimento": melhor[0].strftime("%Y"),
                    "data": data_mais_recente.strftime("%Y-%m-%d"), "erro": None}
        except Exception as e:  # noqa: BLE001
            return {"juro_titulo": None, "vencimento": None, "data": None, "erro": str(e)}
    return _cache_macro_get_ou_calcula("juro_titulo_curto", calcula)


def fetch_ipca_12m_realizado() -> dict:
    """IPCA acumulado nos últimos 12 meses (realizado, não projetado) — série 13522 do SGS,
    Banco Central, API pública sem chave. Diferente do fetch_ipca_focus (que é a EXPECTATIVA
    do mercado pros próximos 12 meses): esse aqui é o número que já aconteceu, usado no método
    de Preço Teto 'IPCA+ (FII)' tanto pra converter a taxa real do título em nominal (fórmula
    de Fisher) quanto pra projetar o crescimento do valor patrimonial do fundo."""
    def calcula():
        try:
            url = ("https://api.bcb.gov.br/dados/serie/bcdata.sgs.13522/dados/ultimos/1"
                   "?formato=json")
            r = requests.get(url, headers={"Accept": "application/json"}, timeout=15)
            r.raise_for_status()
            valores = r.json() or []
            if not valores:
                return {"ipca_12m": None, "data": None, "erro": "BCB não retornou dados"}
            v = valores[-1]
            # JSON do BCB já vem em ponto decimal americano ("4.63"), não no formato brasileiro
            # que o parse_num_br espera — usar parse_num_br aqui trocaria "4.63" por 4,63 -> 463
            return {"ipca_12m": float(v["valor"]), "data": v["data"], "erro": None}
        except Exception as e:  # noqa: BLE001
            return {"ipca_12m": None, "data": None, "erro": str(e)}
    return _cache_macro_get_ou_calcula("ipca_12m_realizado", calcula)


def fetch_investidor10(ticker: str) -> dict:
    """Extrai cotação e indicadores fundamentalistas do investidor10.com.br.
    Tenta primeiro como ação, depois como FII — os dois têm páginas com HTML
    bem diferentes entre si, então cada indicador tem seu próprio jeito de achar:
    - Preço atual: <span class='livePrice'>R$ X</span> (existe nas duas páginas)
    - LPA/ROE/Payout/VPA/P-VP/DY (ações): atributos data-indicator="X" data-current-value="Y"
    - P/VP e DY (FIIs): dentro de blocos <div class="_card vp/dy">...<span>Y</span>
    - Dividendos dos últimos 12 meses (ações e FIIs): frase fixa do texto de perguntas
      frequentes da própria página ("Nos últimos 12 meses ... pagou um total de R$ X")
    - Soma dos dividendos dos últimos 60 meses (pro método Barsi e pro Crescimento
      Histórico): soma o valor de cada pagamento na tabela "table-dividends-history"
      (histórico completo de proventos por ação) cuja data-com caiu nos últimos 5 anos —
      ignora eventos que não são dinheiro de verdade (bonificação, desdobramento etc.)
    """
    t = ticker.strip().lower()
    out = {"preco": None, "vpa": None, "pvp": None, "dy": None,
           "lpa": None, "roe": None, "payout": None, "dividendos_12m": None,
           "dividendos_60m": None, "erro": None}
    for tipo in ("acoes", "fiis"):
        try:
            r = requests.get(f"https://investidor10.com.br/{tipo}/{t}/",
                              headers=INVESTIDOR10_HEADERS, timeout=15)
            if r.status_code != 200:
                continue
            html = r.text
            m = re.search(r"class=['\"]livePrice['\"]>\s*R\$\s*([\d\.,]+)", html)
            if not m:
                continue  # não é esse tipo de ativo — tenta o outro (acoes <-> fiis)
            out["preco"] = parse_num_br(m.group(1))
            for campo, nome in (("lpa", "LPA"), ("roe", "ROE"), ("payout", "Payout"),
                                ("vpa", "VPA")):
                mi = re.search(rf'data-indicator="{nome}"\s+data-current-value="([\-\d.]+)"', html)
                if mi:
                    out[campo] = float(mi.group(1))
            mp = re.search(r'data-indicator="P/VP"\s+data-current-value="([\-\d.]+)"', html)
            if mp:
                out["pvp"] = float(mp.group(1))
            md = re.search(r'data-indicator="Dividend Yield"\s+data-current-value="([\-\d.]+)"', html)
            if md:
                out["dy"] = float(md.group(1))
            if out["pvp"] is None:  # layout de FII
                mpvp = re.search(r'"_card vp".*?<span>([\d.,]+)</span>', html, re.S)
                if mpvp:
                    out["pvp"] = parse_num_br(mpvp.group(1))
            # FII não tem o atributo data-indicator="VPA" (só ações têm) — mas dá pra
            # derivar de volta: P/VP = preço ÷ VPA, então VPA = preço ÷ P/VP
            if out["vpa"] is None and out["pvp"]:
                out["vpa"] = round(out["preco"] / out["pvp"], 4)
            if out["dy"] is None:
                mdy = re.search(r'"_card dy".*?<span>([\d.,]+)%</span>', html, re.S)
                if mdy:
                    out["dy"] = parse_num_br(mdy.group(1))
            mdiv = re.search(r"Nos últimos 12 meses,.*?pagou um total de R\$\s*([\d.,]+) em dividendos", html)
            if mdiv:
                out["dividendos_12m"] = parse_num_br(mdiv.group(1))
            out["dividendos_60m"] = soma_dividendos_60m(html)
            return out
        except Exception as e:  # noqa: BLE001
            out["erro"] = str(e)
    if not out["preco"]:
        out["erro"] = out["erro"] or "ativo não encontrado no Investidor10"
    return out


def fetch_investidor10_historico(ticker: str) -> dict:
    """Histórico de 5 anos de ROE, LPA e Dividend Yield pro método 'Crescimento Histórico'
    de preço teto. Precisa de duas idas ao site: a primeira só pra achar o ID interno do
    ativo (aparece no link de 'seguir ativo' da própria página, não é o ticker), a segunda
    pra pegar o histórico de verdade num endpoint interno que a página usa pros gráficos."""
    t = ticker.strip().lower()
    out = {"crescimento_lucro": None, "crescimento_roe": None, "crescimento_dividendo": None,
           "dividendos_consistentes": None, "erro": None}
    for tipo in ("acoes", "fiis"):
        try:
            r = requests.get(f"https://investidor10.com.br/{tipo}/{t}/",
                              headers=INVESTIDOR10_HEADERS, timeout=15)
            if r.status_code != 200:
                continue
            m = re.search(r"api/seguir-ativo/(\d+)/", r.text)
            if not m:
                continue
            ativo_id = m.group(1)
            rh = requests.get(
                f"https://investidor10.com.br/api/historico-indicadores/{ativo_id}/5/?v=2",
                headers={**INVESTIDOR10_HEADERS, "X-Requested-With": "XMLHttpRequest",
                         "Referer": f"https://investidor10.com.br/{tipo}/{t}/"}, timeout=15)
            if rh.status_code != 200:
                continue
            data = rh.json()

            def serie(nome):
                # "Atual" é o ano corrente ainda em andamento — só entram anos fechados.
                # Vem do mais recente pro mais antigo.
                itens = data.get(nome) or []
                return [float(x["value"]) for x in itens
                        if x.get("year") != "Atual" and x.get("value") is not None]

            def media_crescimento(vals):
                if len(vals) < 2:
                    return None
                taxas = []
                for i in range(len(vals) - 1):
                    anterior = vals[i + 1]
                    if anterior:
                        taxas.append((vals[i] - anterior) / anterior * 100)
                return sum(taxas) / len(taxas) if taxas else None

            lpa, roe, dy = serie("LPA"), serie("ROE"), serie("Dividend Yield")
            out["crescimento_lucro"] = media_crescimento(lpa)
            out["crescimento_roe"] = media_crescimento(roe)
            out["dividendos_consistentes"] = bool(dy) and len(dy) >= 5 and all(v > 0 for v in dy)
            # FII não tem LPA/ROE (não existe "lucro por cota" nesse sentido) — o crescimento
            # do próprio Dividend Yield ano a ano serve de proxy de qualidade pra classe:
            # não é "quanto cresceu o dividendo em R$" (isso mexe com o preço da cota
            # também), é "a distribuição está numa tendência de alta ou de queda".
            out["crescimento_dividendo"] = media_crescimento(dy)
            return out
        except Exception as e:  # noqa: BLE001
            out["erro"] = str(e)
    if out["crescimento_lucro"] is None and out["crescimento_roe"] is None and out["crescimento_dividendo"] is None:
        out["erro"] = out["erro"] or "histórico não encontrado no Investidor10"
    return out


# --------------------------------------------------------------------------- #
# BackTest — histórico mensal de preço/provento (Yahoo Finance) e dos benchmarks CDI
# (BACEN) e Ibovespa (Yahoo Finance), com cache permanente no banco (mês fechado
# nunca muda de valor, só o mês corrente é deixado de fora do cache).
# --------------------------------------------------------------------------- #

JANELAS_BACKTEST = list(range(1, 11))  # 1 a 10 anos


def _mes_atual() -> str:
    return datetime.now().strftime("%Y-%m")


def _mes_anterior(mes: str) -> str:
    ano, m = int(mes[:4]), int(mes[5:7])
    ano, m = (ano - 1, 12) if m == 1 else (ano, m - 1)
    return f"{ano:04d}-{m:02d}"


def _meses_entre(mes_inicio: str, mes_fim: str) -> list:
    """Lista de 'YYYY-MM' de mes_inicio até mes_fim, inclusive, em ordem crescente."""
    out = []
    atual = mes_inicio
    while atual <= mes_fim:
        out.append(atual)
        ano, m = int(atual[:4]), int(atual[5:7])
        ano, m = (ano + 1, 1) if m == 12 else (ano, m + 1)
        atual = f"{ano:04d}-{m:02d}"
    return out


def fetch_historico_yahoo(ticker: str) -> dict:
    """Preço de fechamento mensal + dividendos de um ticker da B3 (ação, FII ou FII Infra —
    o Yahoo Finance usa o mesmo sufixo '.SA' pros três, então não precisa separar por
    classe como a brapi.dev exigia) via yfinance, a mesma lib já usada no projeto pra
    cotação de ativos em USD. Sem token, sem conta paga, sem limite de ativos por
    requisição. Devolve {"precos": {mes: preco}, "proventos": {mes: valor_somado},
    "erro": None|str}."""
    out = {"precos": {}, "proventos": {}, "erro": None}
    t = ticker.strip().upper()
    symbol = yahoo_symbol(t)
    try:
        tk = yf.Ticker(symbol)
        hist = tk.history(period="10y", interval="1mo")
        for data_idx, preco in hist["Close"].items():
            if preco is None or preco != preco:  # filtra NaN
                continue
            out["precos"][data_idx.strftime("%Y-%m")] = float(preco)
        for data_idx, valor in tk.dividends.items():
            mes = data_idx.strftime("%Y-%m")
            out["proventos"][mes] = out["proventos"].get(mes, 0) + float(valor)
        if not out["precos"]:
            out["erro"] = f"{t}: sem histórico de preço no Yahoo Finance"
    except Exception as e:  # noqa: BLE001
        out["erro"] = str(e)
    return out


def garantir_historico_tickers(ativos: list) -> dict:
    """ativos: [{'ticker','classe'}, ...] — 'classe' não é mais usada aqui (o Yahoo Finance
    não distingue ação de FII), mas o parâmetro fica pra não mudar a assinatura usada em
    simular_backtest. Busca um ticker de cada vez (sequencial, sem threads — mesma cautela
    de sempre com o worker único da Render) e só pros que ainda não tiverem o mês fechado
    mais recente em cache. Devolve {ticker: mensagem_de_erro} só pros que falharam."""
    mes_alvo = _mes_anterior(_mes_atual())
    pendentes = []
    for a in ativos:
        t = a["ticker"].strip().upper()
        if t not in pendentes and not db.session.query(HistoricoPreco.mes).filter_by(
                ticker=t, mes=mes_alvo).first():
            pendentes.append(t)
    erros = {}
    if not pendentes:
        return erros

    resultados = {t: fetch_historico_yahoo(t) for t in pendentes}
    for t, dados in resultados.items():
        if not dados["precos"]:
            erros[t] = dados["erro"] or f"{t}: sem dado histórico"
            continue
        for mes, preco in dados["precos"].items():
            existente = HistoricoPreco.query.filter_by(ticker=t, mes=mes).first()
            if existente:
                existente.preco = preco
            else:
                db.session.add(HistoricoPreco(ticker=t, mes=mes, preco=preco))
        for mes, valor in dados["proventos"].items():
            existente = HistoricoProvento.query.filter_by(ticker=t, mes=mes).first()
            if existente:
                existente.valor = valor
            else:
                db.session.add(HistoricoProvento(ticker=t, mes=mes, valor=valor))
    db.session.commit()
    return erros


def fetch_cdi_mensal_fator() -> dict:
    """Fator de retorno mensal do CDI (1.0089 = +0,89% no mês) dos últimos ~10 anos, via
    BACEN SGS série 12 (CDI diário, taxa % ao dia) — composto dia a dia dentro de cada
    mês. Devolve {"fatores": {mes: fator}, "erro": None|str}."""
    out = {"fatores": {}, "erro": None}
    try:
        # o BACEN recusa (406) qualquer janela de série diária acima de exatamente 10 anos —
        # por isso a margem é pra DENTRO (365*10 - 5), ao contrário do buffer de folga usado
        # nas outras fontes (brapi.dev, Yahoo), que não têm esse teto
        data_ini = datetime.now() - timedelta(days=365 * 10 - 5)
        url = ("https://api.bcb.gov.br/dados/serie/bcdata.sgs.12/dados"
               f"?formato=json&dataInicial={data_ini.strftime('%d/%m/%Y')}"
               f"&dataFinal={datetime.now().strftime('%d/%m/%Y')}")
        r = requests.get(url, headers=INVESTIDOR10_HEADERS, timeout=30)
        r.raise_for_status()
        por_mes = {}
        for item in r.json():
            dt = datetime.strptime(item["data"], "%d/%m/%Y")
            mes = dt.strftime("%Y-%m")
            taxa_dia = float(item["valor"]) / 100
            por_mes[mes] = por_mes.get(mes, 1.0) * (1 + taxa_dia)
        out["fatores"] = por_mes
        if not por_mes:
            out["erro"] = "BACEN não retornou dados de CDI"
    except Exception as e:  # noqa: BLE001
        out["erro"] = str(e)
    return out


def fetch_ibov_mensal_fator() -> dict:
    """Fator de retorno mensal do Ibovespa dos últimos ~10 anos, via Yahoo Finance
    (fechamento mensal do ^BVSP). Devolve {"fatores": {mes: fator}, "erro": None|str}."""
    out = {"fatores": {}, "erro": None}
    try:
        r = requests.get(
            "https://query1.finance.yahoo.com/v8/finance/chart/%5EBVSP",
            params={"range": "10y", "interval": "1mo"},
            headers={"User-Agent": "Mozilla/5.0"}, timeout=20)
        r.raise_for_status()
        res = r.json()["chart"]["result"][0]
        timestamps = res["timestamp"]
        closes = res["indicators"]["quote"][0]["close"]
        fechamentos = {}
        for ts, close in zip(timestamps, closes):
            if close is None:
                continue
            mes = datetime.utcfromtimestamp(ts).strftime("%Y-%m")
            fechamentos[mes] = close  # ordem crescente — o último fechamento do mês fica
        meses_ordenados = sorted(fechamentos.keys())
        fatores, anterior = {}, None
        for mes in meses_ordenados:
            if anterior is not None:
                fatores[mes] = fechamentos[mes] / fechamentos[anterior]
            anterior = mes
        out["fatores"] = fatores
        if not fatores:
            out["erro"] = "Yahoo Finance não retornou dados do Ibovespa"
    except Exception as e:  # noqa: BLE001
        out["erro"] = str(e)
    return out


def fetch_ifix_mensal_fator() -> dict:
    """Fator de retorno mensal do IFIX (índice de fundos imobiliários da B3) via yfinance.
    O Yahoo Finance não cobre bem o índice bruto (^IFIX/IFIX.SA devolvem só 1-2 pontos) —
    usa o ETF XFIX11 (replica o IFIX, sem taxa relevante pro que interessa aqui: a FORMA da
    curva) como substituto, com histórico de verdade desde dez/2020. Meses anteriores a
    isso simplesmente não têm fator (tratado como "sem dado" por quem usa, igual a
    qualquer outro índice/ticker sem histórico no restante do app)."""
    out = {"fatores": {}, "erro": None}
    try:
        tk = yf.Ticker("XFIX11.SA")
        hist = tk.history(period="10y", interval="1mo", timeout=20)
        fechamentos = {}
        for data_idx, preco in hist["Close"].items():
            if preco is None or preco != preco:
                continue
            fechamentos[data_idx.strftime("%Y-%m")] = float(preco)
        meses_ordenados = sorted(fechamentos.keys())
        fatores, anterior = {}, None
        for mes in meses_ordenados:
            if anterior is not None:
                fatores[mes] = fechamentos[mes] / fechamentos[anterior]
            anterior = mes
        out["fatores"] = fatores
        if not fatores:
            out["erro"] = "Yahoo Finance não retornou dados do IFIX (XFIX11)"
    except Exception as e:  # noqa: BLE001
        out["erro"] = str(e)
    return out


def garantir_historico_indices():
    """Garante HistoricoIndice (CDI, IBOV e IFIX) cacheado até o mês fechado mais recente —
    mesma lógica de 'só busca se faltar' do garantir_historico_ticker."""
    mes_alvo = _mes_anterior(_mes_atual())
    erros = []
    for indice, fetcher in (("CDI", fetch_cdi_mensal_fator), ("IBOV", fetch_ibov_mensal_fator),
                             ("IFIX", fetch_ifix_mensal_fator)):
        if db.session.query(HistoricoIndice.mes).filter_by(indice=indice, mes=mes_alvo).first():
            continue
        dados = fetcher()
        if not dados["fatores"]:
            erros.append(f"{indice}: {dados['erro']}")
            continue
        try:
            # o try precisa envolver o loop INTEIRO, não só o commit final: o autoflush do
            # SQLAlchemy pode disparar o IntegrityError já dentro de um .first() comum (pra
            # resolver a consulta, ele descarrega sozinho os adds pendentes da iteração
            # anterior) — testado forçando duas threads reais disputando a mesma corrida,
            # só um try ao redor do commit deixava a exceção escapar sem ser pega
            for mes, fator in dados["fatores"].items():
                existente = HistoricoIndice.query.filter_by(indice=indice, mes=mes).first()
                if existente:
                    existente.fator = fator
                else:
                    db.session.add(HistoricoIndice(indice=indice, mes=mes, fator=fator))
            db.session.commit()
        except IntegrityError:
            # duas threads (ex.: o job do BackTest e o refresh de /api/indices-mensais)
            # tentando cachear o mesmo índice/mês quase juntas — quem ganhou a corrida já
            # salvou o fator certo, essa tentativa só é descartada
            db.session.rollback()
    return "; ".join(erros) or None


_INDICES_LOCK = threading.Lock()
_INDICES_ATUALIZANDO = False


def _atualizar_indices_em_background():
    global _INDICES_ATUALIZANDO
    with app.app_context():
        try:
            garantir_historico_indices()
        finally:
            with _INDICES_LOCK:
                _INDICES_ATUALIZANDO = False


@app.route("/api/indices-mensais")
@login_required
def api_indices_mensais():
    """Fator de retorno mensal de CDI/Ibovespa/IFIX — dado compartilhado (não depende de
    carteira nem usuário), cacheado em HistoricoIndice. Usado pela aba Rentabilidade pra
    sobrepor essas linhas no gráfico de retorno acumulado, opcionalmente.

    NUNCA busca na própria requisição (ao contrário da primeira versão disso): com gunicorn
    de 1 worker síncrono, se o BACEN/Yahoo/yfinance travasse aqui dentro, travava o app
    inteiro pra todo mundo até o timeout do worker matar o processo — o mesmo problema que
    _REFRESH_JOBS/_BACKTEST_JOBS já tiveram e resolveram rodando em thread à parte. Serve
    sempre o que já está em cache na hora, e dispara a atualização em segundo plano se
    faltar o mês mais recente (sem bloquear essa resposta nem as de ninguém)."""
    global _INDICES_ATUALIZANDO
    mes_alvo = _mes_anterior(_mes_atual())
    falta_algum = any(
        not db.session.query(HistoricoIndice.mes).filter_by(indice=i, mes=mes_alvo).first()
        for i in ("CDI", "IBOV", "IFIX")
    )
    if falta_algum:
        with _INDICES_LOCK:
            ja_rodando = _INDICES_ATUALIZANDO
            _INDICES_ATUALIZANDO = True
        if not ja_rodando:
            threading.Thread(target=_atualizar_indices_em_background, daemon=True).start()

    out = {}
    for indice in ("CDI", "IBOV", "IFIX"):
        out[indice] = {h.mes: h.fator for h in HistoricoIndice.query.filter_by(indice=indice).all()}
    if falta_algum:
        out["atualizando"] = True
    return jsonify(out)


def _serie_mensal_ativo(ticker: str) -> list:
    """Série cronológica de {mes, fator, provento} de um ticker a partir do cache. 'fator'
    é preco_mes / preco_mes_anterior (None no primeiro mês, que não tem mês anterior)."""
    precos = {p.mes: p.preco for p in HistoricoPreco.query.filter_by(ticker=ticker).all()}
    proventos = {p.mes: p.valor for p in HistoricoProvento.query.filter_by(ticker=ticker).all()}
    serie, anterior = [], None
    for mes in sorted(precos.keys()):
        fator = (precos[mes] / precos[anterior]) if anterior else None
        serie.append({"mes": mes, "fator": fator, "preco": precos[mes],
                      "preco_anterior": precos[anterior] if anterior else None,
                      "provento": proventos.get(mes, 0) or 0})
        anterior = mes
    return serie


def _calc_metricas_risco(valores: list) -> dict:
    """Vol. mensal/anualizada (desvio-padrão dos retornos mensais) e máximo drawdown
    (maior queda do pico até o vale seguinte) de uma série de valores (ex.: pontos do
    índice 100=início). Usado pra Carteira, CDI e Ibovespa do BackTest."""
    if len(valores) < 2:
        return {"volatilidade_mensal_pct": 0.0, "volatilidade_anual_pct": 0.0, "max_drawdown_pct": 0.0}
    retornos = [(valores[i] / valores[i - 1] - 1) for i in range(1, len(valores)) if valores[i - 1]]
    vol_mensal = statistics.stdev(retornos) if len(retornos) >= 2 else 0.0
    pico = valores[0]
    max_dd = 0.0
    for v in valores:
        pico = max(pico, v)
        if pico:
            max_dd = min(max_dd, (v / pico - 1))
    return {
        "volatilidade_mensal_pct": round(vol_mensal * 100, 2),
        "volatilidade_anual_pct": round(vol_mensal * (12 ** 0.5) * 100, 2),
        "max_drawdown_pct": round(max_dd * 100, 2),
    }


def _simular_cenario(ativos_validos, meses_janela, series_por_mes, cdi, ibov, fundo_di_peso, reinveste):
    """Roda os meses da janela pra UM cenário de dividendo (reinvestido ou em caixa) e
    devolve {"pontos", "retorno_pct", "dividendos_recebidos_pct"}. Separado de
    simular_backtest pra poder rodar os dois cenários reaproveitando o mesmo histórico já
    buscado — a parte cara é buscar o histórico externo, não essa conta em si."""
    posicoes = {t: 100.0 * peso for t, peso in
                ((a["ticker"].strip().upper(), a["peso"] / 100) for a in ativos_validos)}
    valor_di = 100.0 * (fundo_di_peso / 100)
    caixa = 0.0
    valor_cdi = valor_ibov = 100.0
    dividendos_recebidos = 0.0
    dividendos_por_ativo = {t: 0.0 for t in posicoes}
    pontos = [{"mes": meses_janela[0], "carteira": 100.0, "cdi": 100.0, "ibov": 100.0}]

    for i in range(1, len(meses_janela)):
        mes = meses_janela[i]
        for t in list(posicoes.keys()):
            ponto = series_por_mes[t].get(mes)
            fator = (ponto["fator"] if ponto and ponto["fator"] else 1.0)
            provento = (ponto["provento"] if ponto else 0) or 0
            preco_anterior = ponto["preco_anterior"] if ponto else None
            valor_antes = posicoes[t]
            posicoes[t] = valor_antes * fator
            if provento and preco_anterior:
                # provento é valor por cota; dividido pelo preço do mês anterior dá o
                # "yield" do mês, aplicado sobre o valor que a posição tinha antes dele
                divid_valor = valor_antes * (provento / preco_anterior)
                dividendos_recebidos += divid_valor
                dividendos_por_ativo[t] += divid_valor
                if reinveste:
                    posicoes[t] += divid_valor
                else:
                    caixa += divid_valor
        valor_di *= cdi.get(mes, 1.0)
        valor_cdi *= cdi.get(mes, 1.0)
        valor_ibov *= ibov.get(mes, 1.0)
        valor_carteira = sum(posicoes.values()) + valor_di + caixa
        pontos.append({"mes": mes, "carteira": round(valor_carteira, 4),
                        "cdi": round(valor_cdi, 4), "ibov": round(valor_ibov, 4)})

    return {
        "pontos": pontos,
        "retorno_pct": {"carteira": round(pontos[-1]["carteira"] - 100, 2),
                        "cdi": round(pontos[-1]["cdi"] - 100, 2),
                        "ibov": round(pontos[-1]["ibov"] - 100, 2)},
        "dividendos_recebidos_pct": round(dividendos_recebidos, 2),
        "dividendos_por_ativo_pct": {t: round(v, 2) for t, v in dividendos_por_ativo.items() if v > 0},
        "metricas_risco": {
            "carteira": _calc_metricas_risco([p["carteira"] for p in pontos]),
            "cdi": _calc_metricas_risco([p["cdi"] for p in pontos]),
            "ibov": _calc_metricas_risco([p["ibov"] for p in pontos]),
        },
    }


def simular_backtest(ativos, fundo_di_peso):
    """ativos: [{"ticker","classe","peso"}, ...] — peso em %, soma com fundo_di_peso ~100%.
    Busca (e cacheia) o histórico necessário e devolve uma janela de 1 a 10 anos, cada uma
    comparando a carteira simulada (buy and hold, sem rebalancear) contra CDI e Ibovespa —
    já com os dois cenários de dividendo (reinvestido e em caixa) prontos, pra trocar na
    tela na hora sem precisar rodar a simulação de novo."""
    avisos_busca = []
    erro_indices = garantir_historico_indices()
    if erro_indices:
        avisos_busca.append(erro_indices)
    erros_tickers = garantir_historico_tickers(ativos)
    for t, erro in erros_tickers.items():
        avisos_busca.append(f"{t}: {erro}")
    series_ativos = {a["ticker"].strip().upper(): _serie_mensal_ativo(a["ticker"].strip().upper())
                      for a in ativos}

    cdi = {h.mes: h.fator for h in HistoricoIndice.query.filter_by(indice="CDI").all()}
    ibov = {h.mes: h.fator for h in HistoricoIndice.query.filter_by(indice="IBOV").all()}
    meses_com_benchmark = sorted(set(cdi) | set(ibov))
    if not meses_com_benchmark:
        return {"janelas": [], "erro": "; ".join(avisos_busca) or "sem dados de CDI/Ibovespa"}
    mes_fim = min(meses_com_benchmark[-1], _mes_anterior(_mes_atual()))

    janelas = []
    for anos in JANELAS_BACKTEST:
        d_fim = datetime.strptime(mes_fim + "-01", "%Y-%m-%d")
        mes_ini_ideal = f"{d_fim.year - anos:04d}-{d_fim.month:02d}"

        mes_ini_efetivo = mes_ini_ideal
        avisos = list(avisos_busca)
        ativos_validos = []
        for a in ativos:
            t = a["ticker"].strip().upper()
            serie = series_ativos.get(t) or []
            if not serie:
                avisos.append(f"{t}: sem dado histórico — excluído da simulação")
                continue
            ativos_validos.append(a)
            primeiro_mes = serie[0]["mes"]
            if primeiro_mes > mes_ini_efetivo:
                avisos.append(f"{t} só tem histórico a partir de {primeiro_mes} — "
                               "essa janela começa mais tarde por causa dele")
                mes_ini_efetivo = max(mes_ini_efetivo, primeiro_mes)

        if mes_ini_efetivo < meses_com_benchmark[0]:
            avisos.append("CDI/Ibovespa só têm dado a partir de "
                           f"{meses_com_benchmark[0]} — essa janela começa mais tarde por causa disso")
            mes_ini_efetivo = max(mes_ini_efetivo, meses_com_benchmark[0])

        meses_janela = _meses_entre(mes_ini_efetivo, mes_fim)
        if len(meses_janela) < 2 or (not ativos_validos and fundo_di_peso <= 0):
            janelas.append({"anos": anos, "disponivel": False, "avisos": avisos})
            continue

        # indexa cada série por mês uma vez, fora do loop (evita repetir "next(... for ...)"
        # a cada mês x cada ativo — isso ficava O(janela x ativos x tamanho_da_série_inteira))
        series_por_mes = {a["ticker"].strip().upper():
                           {p["mes"]: p for p in (series_ativos.get(a["ticker"].strip().upper()) or [])}
                           for a in ativos_validos}

        janelas.append({
            "anos": anos, "disponivel": True, "mes_inicio": mes_ini_efetivo, "mes_fim": mes_fim,
            "avisos": avisos,
            "reinvestido": _simular_cenario(ativos_validos, meses_janela, series_por_mes,
                                             cdi, ibov, fundo_di_peso, True),
            "caixa": _simular_cenario(ativos_validos, meses_janela, series_por_mes,
                                      cdi, ibov, fundo_di_peso, False),
        })
    return {"janelas": janelas, "erro": None}


def fetch_quote(ticker: str, moeda: str = "BRL") -> dict:
    symbol = yahoo_symbol(ticker, moeda)
    out = {"preco": None, "vpa": None, "pvp": None, "dy": None, "erro": None}
    # Investidor10 é a fonte principal pra ativos em R$ (pedido do Rafael) — cobre ações e
    # FIIs numa tacada só, sem precisar do Yahoo Finance + Fundamentus juntos como antes.
    # USD continua no Yahoo Finance, já que o Investidor10 é focado no mercado brasileiro.
    if moeda != "USD":
        d10 = fetch_investidor10(ticker)
        if d10["preco"]:
            out.update(preco=d10["preco"], vpa=d10["vpa"], pvp=d10["pvp"], dy=d10["dy"])
            return out
    try:
        tk = yf.Ticker(symbol)
        preco = None
        # fast_info.last_price é a forma correta no yfinance >= 0.2
        try:
            preco = tk.fast_info.last_price
        except Exception:
            preco = None
        # fallback: histórico do dia
        if not preco:
            try:
                hist = tk.history(period="1d")
                if not hist.empty:
                    preco = float(hist["Close"].iloc[-1])
            except Exception:
                pass
        info = {}
        try:
            info = tk.info or {}
        except Exception:
            info = {}
        if not preco:
            preco = info.get("currentPrice") or info.get("regularMarketPrice")
        vpa = info.get("bookValue")
        pvp = info.get("priceToBook")
        if not vpa and moeda != "USD" and ticker.strip().upper().endswith("11"):
            vpa = fetch_fundamentus_vp(ticker)
        if preco and vpa:
            pvp = preco / vpa
        dy = info.get("dividendYield") or info.get("trailingAnnualDividendYield")
        if dy is not None and dy < 1:
            dy = dy * 100
        out.update(preco=preco, vpa=vpa, pvp=pvp, dy=dy)
        if not preco:
            out["erro"] = "sem cotação"
    except Exception as e:  # noqa: BLE001
        out["erro"] = str(e)
    return out


# --------------------------------------------------------------------------- #
# Cálculos
# --------------------------------------------------------------------------- #

def asset_dict(a: Asset) -> dict:
    return {c.name: getattr(a, c.name) for c in Asset.__table__.columns}


def compute_rows(assets_list, carteira_ideal):
    assets = [asset_dict(a) for a in assets_list]
    total_tenho = sum((a["num_acoes"] or 0) * (a["preco"] or 0) for a in assets)
    for a in assets:
        preco = a["preco"] or 0
        tenho = (a["num_acoes"] or 0) * preco
        quero = (a["pct_ideal"] or 0) / 100.0 * carteira_ideal
        falta = quero - tenho
        pct_tenho = (tenho / total_tenho * 100) if total_tenho else 0
        rent = 0
        if a["preco_medio"]:
            rent = (preco - a["preco_medio"]) / a["preco_medio"] * 100
        decisao = "Comprar" if falta > 0.005 * max(quero, 1) else "Aguardar"
        qtd_cotas = int(falta // preco) if preco and falta > 0 else 0
        if preco and a.get("vpa"):
            a["pvp"] = preco / a["vpa"]
        a.update(tenho=tenho, quero=quero, falta=falta, pct_tenho=pct_tenho,
                 rentabilidade=rent, decisao=decisao, qtd_cotas=qtd_cotas)
    return assets, total_tenho


# --------------------------------------------------------------------------- #
# Autenticação
# --------------------------------------------------------------------------- #

@app.route("/register", methods=["GET", "POST"])
def register():
    if request.method == "POST":
        nome = (request.form.get("nome") or "").strip()
        senha = request.form.get("senha") or ""
        if not nome or not senha:
            flash("Preencha nome e senha.")
        elif User.query.filter_by(nome=nome).first():
            flash("Esse nome já existe. Escolha outro.")
        else:
            u = User(nome=nome)
            u.set_senha(senha)
            db.session.add(u)
            db.session.commit()
            login_user(u)
            return redirect(url_for("index"))
    return render_template("register.html")


@app.route("/login", methods=["GET", "POST"])
def login():
    if request.method == "POST":
        nome = (request.form.get("nome") or "").strip()
        senha = request.form.get("senha") or ""
        u = User.query.filter_by(nome=nome).first()
        if u and u.check_senha(senha):
            login_user(u)
            return redirect(url_for("index"))
        flash("Nome ou senha incorretos.")
    return render_template("login.html")


@app.route("/recuperar", methods=["GET", "POST"])
def recuperar():
    """Redefine a senha usando a chave-mestra (env RESET_SECRET)."""
    reset_secret = os.environ.get("RESET_SECRET", "")
    if request.method == "POST":
        nome = (request.form.get("nome") or "").strip()
        chave = request.form.get("chave") or ""
        nova = request.form.get("senha") or ""
        if not reset_secret:
            flash("Recuperação indisponível: a chave-mestra não foi configurada.")
        elif chave != reset_secret:
            flash("Chave-mestra incorreta.")
        elif not nome or not nova:
            flash("Preencha o nome de usuário e a nova senha.")
        else:
            u = User.query.filter_by(nome=nome).first()
            if not u:
                flash("Usuário não encontrado.")
            else:
                u.set_senha(nova)
                db.session.commit()
                flash("Senha redefinida! Faça login com a nova senha.")
                return redirect(url_for("login"))
    return render_template("recuperar.html", habilitado=bool(reset_secret))


@app.route("/logout")
@login_required
def logout():
    logout_user()
    return redirect(url_for("login"))


# --------------------------------------------------------------------------- #
# App
# --------------------------------------------------------------------------- #

@app.route("/")
@login_required
def index():
    return render_template("index.html", usuario=current_user.nome)


@app.route("/api/carteiras")
@login_required
def api_carteiras():
    """Só as carteiras do usuário logado (privado desde 2026-08-31 — antes
    todo mundo via a carteira de todo mundo, só não podia editar a alheia)."""
    out = []
    for c in Carteira.query.filter_by(user_id=current_user.id).order_by(Carteira.id).all():
        out.append({"id": c.id, "nome": c.nome, "dono": c.dono.nome,
                    "user_id": c.user_id, "minha": True})
    return jsonify({"carteiras": out, "user_id": current_user.id})


@app.route("/api/carteiras", methods=["POST"])
@login_required
def api_nova_carteira():
    data = request.get_json(force=True)
    nome = (data.get("nome") or "").strip()
    if not nome:
        return jsonify({"erro": "informe um nome"}), 400
    c = Carteira(user_id=current_user.id, nome=nome,
                 carteira_ideal=float(data.get("carteira_ideal") or 0))
    db.session.add(c)
    db.session.commit()
    return jsonify({"ok": True, "id": c.id})


def get_carteira_or_404(cid):
    c = db.session.get(Carteira, cid)
    if not c:
        abort(404)
    return c


def require_owner(c):
    if c.user_id != current_user.id:
        abort(403)


@app.route("/api/carteira/<int:cid>/state")
@login_required
def api_state(cid):
    c = get_carteira_or_404(cid)
    require_owner(c)  # carteira agora é privada: só o dono enxerga
    assets = Asset.query.filter_by(carteira_id=cid).order_by(Asset.ordem, Asset.id).all()
    computed, total = compute_rows(assets, c.carteira_ideal or 0)
    return jsonify({
        "carteira": {"id": c.id, "nome": c.nome, "dono": c.dono.nome,
                     "carteira_ideal": c.carteira_ideal or 0, "moeda": c.moeda or "BRL",
                     "editavel": c.user_id == current_user.id},
        "assets": computed,
        "total_tenho": total,
        "pct_ideal_total": sum(a["pct_ideal"] or 0 for a in computed),
    })


@app.route("/api/carteira/<int:cid>", methods=["DELETE"])
@login_required
def api_delete_carteira(cid):
    c = get_carteira_or_404(cid)
    require_owner(c)
    # Antes isso era só "db.session.delete(c)", deixando o SQLAlchemy cascatear via ORM: carrega
    # CADA RentAtivo e CADA RentMov como objeto Python antes de apagar um por um. Numa carteira
    # pequena não dá pra notar, mas numa com anos de histórico isso empilha milhares de objetos na
    # memória de uma vez — no plano free do Render (512 MB) isso derrubou o worker (OOM/SIGKILL) na
    # hora de excluir a carteira "Teste - Rafael". Trocado por DELETE em lote (uma consulta só por
    # tabela, sem carregar linha nenhuma como objeto Python).
    ativo_ids = [row[0] for row in RentAtivo.query.filter_by(carteira_id=cid)
                 .with_entities(RentAtivo.id).all()]
    if ativo_ids:
        RentMov.query.filter(RentMov.ativo_id.in_(ativo_ids)).delete(synchronize_session=False)
    RentAtivo.query.filter_by(carteira_id=cid).delete(synchronize_session=False)
    asset_ids = [row[0] for row in Asset.query.filter_by(carteira_id=cid)
                 .with_entities(Asset.id).all()]
    if asset_ids:
        PrecoTetoPremissa.query.filter(PrecoTetoPremissa.asset_id.in_(asset_ids)).delete(synchronize_session=False)
    Asset.query.filter_by(carteira_id=cid).delete(synchronize_session=False)
    OpcaoOp.query.filter_by(carteira_id=cid).delete(synchronize_session=False)
    DarfPagamento.query.filter_by(carteira_id=cid).delete(synchronize_session=False)
    db.session.delete(c)
    db.session.commit()
    return jsonify({"ok": True})


@app.route("/api/carteira/<int:cid>/config", methods=["POST"])
@login_required
def api_config(cid):
    c = get_carteira_or_404(cid)
    require_owner(c)
    data = request.get_json(force=True)
    if "carteira_ideal" in data:
        c.carteira_ideal = float(data["carteira_ideal"] or 0)
    if "renda_ref" in data:
        if "ano" in data:
            mapa = {}
            if c.renda_ref_json:
                try:
                    mapa = json.loads(c.renda_ref_json)
                except (TypeError, ValueError):
                    mapa = {}
            mapa[str(int(data["ano"]))] = float(data["renda_ref"] or 0)
            c.renda_ref_json = json.dumps(mapa)
        else:
            c.renda_ref = float(data["renda_ref"] or 0)
    if "salario_minimo" in data:
        if "ano" in data:
            mapa = {}
            if c.salario_minimo_json:
                try:
                    mapa = json.loads(c.salario_minimo_json)
                except (TypeError, ValueError):
                    mapa = {}
            mapa[str(int(data["ano"]))] = float(data["salario_minimo"] or 0)
            c.salario_minimo_json = json.dumps(mapa)
        else:
            c.salario_minimo = float(data["salario_minimo"] or 0)
    if data.get("moeda") in ("BRL", "USD"):
        c.moeda = data["moeda"]
    if data.get("nome"):
        c.nome = data["nome"].strip()
    db.session.commit()
    return jsonify({"ok": True})


@app.route("/api/carteira/<int:cid>/assets", methods=["POST"])
@login_required
def api_add_asset(cid):
    c = get_carteira_or_404(cid)
    require_owner(c)
    data = request.get_json(force=True)
    ticker = (data.get("ticker") or "").strip().upper()
    if not ticker:
        return jsonify({"erro": "ticker obrigatório"}), 400
    maxord = db.session.query(db.func.coalesce(db.func.max(Asset.ordem), 0)) \
        .filter_by(carteira_id=cid).scalar()
    a = Asset(carteira_id=cid, ticker=ticker, classe=data.get("classe", ""),
              segmento=data.get("segmento", ""),
              num_acoes=float(data.get("num_acoes") or 0),
              preco_medio=float(data.get("preco_medio") or 0),
              pct_ideal=float(data.get("pct_ideal") or 0),
              manual=1 if data.get("manual") else 0, ordem=maxord + 1)
    db.session.add(a)
    db.session.commit()
    # a busca de cotação (Investidor10, às vezes Yahoo Finance de fallback) ficava DENTRO
    # dessa mesma requisição, depois do ativo já estar salvo — exatamente o problema que o
    # "Atualizar cotações" (logo abaixo) já teve e resolveu: se a busca demorasse, o proxy da
    # Render cortava a conexão com erro, o navegador achava que tinha falhado, o usuário
    # clicava de novo, e aí o ativo (que já tinha sido salvo na tentativa anterior) duplicava.
    # Agora o ativo é criado na hora (sem preço) e a cotação é buscada em segundo plano.
    if not a.manual:
        threading.Thread(target=_buscar_cotacao_ativo_novo_em_background,
                          args=(a.id, ticker, c.moeda or "BRL"), daemon=True).start()
    return jsonify({"ok": True, "id": a.id})


def _buscar_cotacao_ativo_novo_em_background(asset_id, ticker, moeda):
    with app.app_context():
        try:
            q = fetch_quote(ticker, moeda)
            a = db.session.get(Asset, asset_id)
            if not a:
                return  # ativo foi excluído antes da busca terminar
            if q["preco"]:
                a.preco, a.vpa, a.pvp, a.dy = q["preco"], q["vpa"] or 0, q["pvp"] or 0, q["dy"] or 0
                a.updated_at = datetime.now().isoformat(timespec="seconds")
            else:
                # não achou cotação de verdade (ex.: usuário digitou um nome tipo "Fundo DI"
                # ou "Tesouro Selic 2029", não um ticker de bolsa) — vira editável na hora,
                # senão o preço fica travado em R$0,00 pra sempre sem nenhum jeito de corrigir
                a.manual = 1
            db.session.commit()
        except Exception:  # noqa: BLE001
            pass  # o ativo já existe com preço 0 — o usuário sempre pode editar na mão


EDITABLE = {"ticker", "classe", "segmento", "num_acoes", "preco_medio",
            "pct_ideal", "preco", "manual", "vpa", "vpa_manual", "oculto_preco_teto"}
NUM_FIELDS = {"num_acoes", "preco_medio", "pct_ideal", "preco", "vpa"}


@app.route("/api/assets/<int:aid>", methods=["PUT"])
@login_required
def api_update_asset(aid):
    a = db.session.get(Asset, aid)
    if not a:
        abort(404)
    require_owner(a.carteira)
    data = request.get_json(force=True)
    for k, v in data.items():
        if k in EDITABLE:
            if k in NUM_FIELDS:
                v = float(v or 0)
            setattr(a, k, v)
    db.session.commit()
    return jsonify({"ok": True})


@app.route("/api/assets/<int:aid>", methods=["DELETE"])
@login_required
def api_delete_asset(aid):
    a = db.session.get(Asset, aid)
    if not a:
        abort(404)
    require_owner(a.carteira)
    db.session.delete(a)
    db.session.commit()
    return jsonify({"ok": True})


# --------------------------------------------------------------------------- #
# Importar nota de corretagem (PDF da BTG Pactual) — ajusta preço médio/quantidade
# no Rebalanceamento sozinho, com uma prévia pra conferir antes de aplicar.
# --------------------------------------------------------------------------- #

# "VISTA" é o único tipo de negócio tratado automaticamente (compra/venda normal à vista).
# Qualquer outro tipo (exercício de opção, termo...) é só sinalizado na prévia — já tem
# fluxo próprio em outra aba (Opções) e misturar aqui arriscaria duplicar ou calcular errado.
_RE_DATA_PREGAO = re.compile(r"(\d{2}/\d{2}/\d{4})\s*\n\s*Data pregão")
_RE_OP_VISTA = re.compile(
    r"1-BOVESPA\s+([CV])\s+VISTA\s+(\S+)(?:\s+(ON|PN|PNA|PNB|UNT|CI|FDIC))?\s+"
    r"(\d+(?:[.,]\d+)?)\s+([\d.,]+)\s+([\d.,]+)\s+([CD])"
)
_RE_OP_OUTRA = re.compile(
    # a descrição não pode excluir dígito (código de opção tipo 'GGBRD211E' tem dígito no
    # meio) — '[^\n]*?' não-guloso funciona porque o resto do padrão (quantidade/preço/
    # valor/D-C numéricos, sempre presentes) ancora onde a descrição de fato termina
    r"1-BOVESPA\s+([CV])\s+((?:EXERC OPC|OPCAO DE|TERMO)[^\n]*?)\s+"
    r"(\d+(?:[.,]\d+)?)\s+([\d.,]+)\s+([\d.,]+)\s+([CD])"
)
_CAMPOS_TAXA_NOTA = [
    ("liquidacao", "Taxa de liquidação/CCP"), ("registro", "Taxa de registro"),
    ("emolumentos", "Emolumentos"), ("termo_opcoes", "Taxa de termo/opções"),
    ("ana", "Taxa A.N.A."), ("transferencia", "Taxa de Transferencia de Ativos"),
    ("corretagem_total", "Total corretagem / Despesas"),
]
# o D/C do líquido ora vem depois do valor ("4.288,86 C"), ora vem GRUDADO antes
# ("C3.237,04") — o mesmo cruzamento de colunas do _valor_campo_nota, só que dos dois
# lados aqui; os dois grupos de letra são opcionais, usa o que vier preenchido.
_RE_LIQUIDO = re.compile(r"Líquido para \d{2}/\d{2}/\d{4}\s*([CD])?\s*([\d.,]+)\s*([CD])?")


def _valor_campo_nota(texto, label):
    r"""Acha o valor de um campo do 'Resumo Financeiro' — esse PDF às vezes imprime
    'Label valor' (normal) e às vezes 'valorLabel' grudado sem separador (quando o
    extrator de texto cruza colunas). Tenta os dois, mas o primeiro NUNCA pode atravessar
    quebra de linha (`[ \t]+`, não `\s+`) — foi exatamente isso que fez 'Taxa de registro'
    pescar o valor da linha seguinte (Total CBLC) em vez do dela mesma."""
    m1 = re.search(re.escape(label) + r"[ \t]+([\d.,]+)", texto)
    if m1:
        return parse_num_br(m1.group(1))
    m2 = re.search(r"([\d.,]+)" + re.escape(label), texto)
    return parse_num_br(m2.group(1)) if m2 else None


def _normalizar_ticker_nota(bruto):
    """A BTG sufixa um 'F' direto no ticker quando o negócio foi no mercado fracionário
    (ex.: 'AXIA3F', 'ITUB4F', 'IGTI11F') — não é parte do ticker de verdade. Só remove
    quando o caractere antes do F é dígito, pra não arriscar cortar um ticker legítimo."""
    if len(bruto) > 1 and bruto[-1] == "F" and bruto[-2].isdigit():
        return bruto[:-1]
    return bruto


def parse_nota_corretagem(pdf_bytes):
    """Lê um PDF de nota de corretagem (pode ter várias notas dentro, uma por página —
    é como a BTG manda o período inteiro junto) e devolve uma lista de dicts, um por
    página/nota: {data, operacoes (só VISTA), outras_operacoes (não processadas), taxas}.
    Nunca grava nada no banco — isso é só leitura do PDF."""
    from pypdf import PdfReader
    reader = PdfReader(io.BytesIO(pdf_bytes))
    notas = []
    for pagina in reader.pages:
        texto = pagina.extract_text() or ""
        if "Negócios realizados" not in texto:
            continue
        m_data = _RE_DATA_PREGAO.search(texto)
        if not m_data:
            continue
        d, mth, y = m_data.group(1).split("/")
        data_iso = f"{y}-{mth}-{d}"

        operacoes = []
        for m in _RE_OP_VISTA.finditer(texto):
            cv, ticker_bruto, tipo, qtd, preco, valor, dc = m.groups()
            operacoes.append({
                "cv": cv, "ticker": _normalizar_ticker_nota(ticker_bruto),
                "ticker_bruto": ticker_bruto, "tipo": tipo,
                "quantidade": parse_num_br(qtd), "preco": parse_num_br(preco),
                "valor_operacao": parse_num_br(valor), "dc": dc,
            })
        outras = []
        for m in _RE_OP_OUTRA.finditer(texto):
            cv, descricao, qtd, preco, valor, dc = m.groups()
            outras.append({
                "cv": cv, "descricao": descricao.strip(), "quantidade": parse_num_br(qtd),
                "preco": parse_num_br(preco), "valor_operacao": parse_num_br(valor), "dc": dc,
            })
        if not operacoes and not outras:
            continue

        taxas = {chave: (_valor_campo_nota(texto, label) or 0.0) for chave, label in _CAMPOS_TAXA_NOTA}
        taxas_total = round(sum(taxas.values()), 2)
        valor_total_operacoes = sum(o["valor_operacao"] for o in operacoes) \
            + sum(o["valor_operacao"] for o in outras)

        # confere contra o "Líquido para DATA" da própria nota — só quando a nota é
        # homogênea (só compra OU só venda, que é o caso comum nas notas reais vistas até
        # agora); numa nota mista C/V misturar os sinais pra validar fica frágil demais,
        # então nesse caso deixa como "não verificado" em vez de fingir que bateu.
        m_liq = _RE_LIQUIDO.search(texto)
        todos = operacoes + outras
        dcs = {o["dc"] for o in todos}
        confere = None
        if m_liq and todos and len(dcs) == 1:
            letra_liq = m_liq.group(1) or m_liq.group(3)
            liquido = parse_num_br(m_liq.group(2)) * (1 if letra_liq == "C" else -1)
            dc_unico = next(iter(dcs))
            # D = comprou (pagou valor das operações + taxas); C = vendeu (recebeu valor - taxas)
            esperado = -(valor_total_operacoes + taxas_total) if dc_unico == "D" \
                else (valor_total_operacoes - taxas_total)
            confere = abs(liquido - esperado) < 0.05

        notas.append({
            "data": data_iso, "operacoes": operacoes, "outras_operacoes": outras,
            "taxas": taxas, "taxas_total": taxas_total,
            "valor_total_operacoes": round(valor_total_operacoes, 2), "confere": confere,
        })
    return notas


def _montar_preview_nota(cid, notas):
    """Cruza as operações VISTA extraídas do PDF com os ativos já cadastrados no
    Rebalanceamento dessa carteira, calculando o preço médio/quantidade NOVOS — sem
    gravar nada ainda. Cada item carrega tudo que a tela precisa pra mostrar e, se o
    usuário confirmar, pra aplicar depois (ver api_importar_nota_aplicar)."""
    itens = []
    avisos = []
    for nota in notas:
        soma_valor_nota = sum(o["valor_operacao"] for o in nota["operacoes"]) \
            + sum(o["valor_operacao"] for o in nota["outras_operacoes"])
        for o in nota["outras_operacoes"]:
            avisos.append(f"{nota['data']}: {o['descricao']} ({o['quantidade']:.0f} un.) não é "
                           "processado automaticamente aqui — confira na aba Opções.")
        for o in nota["operacoes"]:
            fee_alocado = (o["valor_operacao"] / soma_valor_nota * nota["taxas_total"]) \
                if soma_valor_nota else 0.0
            asset = Asset.query.filter_by(carteira_id=cid, ticker=o["ticker"]).first()
            item = {
                "data": nota["data"], "ticker": o["ticker"], "ticker_bruto": o["ticker_bruto"],
                "cv": o["cv"], "quantidade": o["quantidade"], "preco": o["preco"],
                "valor_operacao": o["valor_operacao"], "taxa_alocada": round(fee_alocado, 2),
                "asset_id": asset.id if asset else None,
                "classe_atual": asset.classe if asset else None,
            }
            if not asset:
                item["erro"] = f"{o['ticker']} não encontrado no Rebalanceamento dessa carteira " \
                                "— cadastre o ativo lá primeiro, ou corrija o ticker se foi lido errado."
                itens.append(item)
                continue
            qtd_atual = asset.num_acoes or 0
            preco_medio_atual = asset.preco_medio or 0
            if o["cv"] == "C":
                custo_atual = qtd_atual * preco_medio_atual
                qtd_nova = qtd_atual + o["quantidade"]
                custo_novo = custo_atual + o["valor_operacao"] + fee_alocado
                preco_medio_novo = custo_novo / qtd_nova if qtd_nova else 0
                item.update({"acao": "compra", "qtd_atual": qtd_atual, "preco_medio_atual": preco_medio_atual,
                             "qtd_nova": qtd_nova, "preco_medio_novo": round(preco_medio_novo, 4)})
            else:
                if o["quantidade"] > qtd_atual + 1e-6:
                    item["erro"] = f"a nota vende {o['quantidade']:.0f} de {o['ticker']}, mas o " \
                                    f"Rebalanceamento só tem {qtd_atual:.0f} cadastradas — confira " \
                                    "a quantidade atual antes de aplicar."
                qtd_nova = max(0.0, qtd_atual - o["quantidade"])
                item.update({"acao": "venda", "qtd_atual": qtd_atual, "preco_medio_atual": preco_medio_atual,
                             "qtd_nova": qtd_nova,
                             "preco_medio_novo": preco_medio_atual if qtd_nova else 0.0,
                             "custo_total_venda": round(o["quantidade"] * preco_medio_atual, 2),
                             "classe_ir": "fii" if (asset.classe or "").lower().startswith("fii") else "acao"})
            itens.append(item)
    return itens, avisos


@app.route("/api/carteira/<int:cid>/importar-nota/preview", methods=["POST"])
@login_required
def api_importar_nota_preview(cid):
    c = get_carteira_or_404(cid)
    require_owner(c)
    arquivo = request.files.get("arquivo")
    if not arquivo:
        return jsonify({"erro": "envie o PDF da nota no campo 'arquivo'"}), 400
    try:
        notas = parse_nota_corretagem(arquivo.read())
    except Exception as e:  # noqa: BLE001
        return jsonify({"erro": f"não consegui ler esse PDF: {e}"}), 400
    if not notas:
        return jsonify({"erro": "não achei nenhuma 'Negócios realizados' nesse PDF — "
                                 "confirma que é uma nota de corretagem da BTG mesmo?"}), 400
    itens, avisos = _montar_preview_nota(cid, notas)
    if not itens and not avisos:
        return jsonify({"erro": "o PDF foi lido, mas não achei nenhum negócio dentro dele"}), 400
    return jsonify({"itens": itens, "avisos": avisos})


@app.route("/api/carteira/<int:cid>/importar-nota/aplicar", methods=["POST"])
@login_required
def api_importar_nota_aplicar(cid):
    """Recebe de volta os itens que a prévia mostrou (só os que o usuário confirmou —
    o front-end já tira os que deram erro) e aplica de verdade: compra reajusta preço
    médio/quantidade no Rebalanceamento; venda reduz a quantidade e cria uma VendaAtivo
    (mesmo fluxo que já alimenta a apuração de Imposto de Renda)."""
    c = get_carteira_or_404(cid)
    require_owner(c)
    d = request.get_json(force=True) or {}
    itens = d.get("itens") or []
    aplicados, falhas = [], []
    for item in itens:
        asset_id = item.get("asset_id")
        asset = db.session.get(Asset, asset_id) if asset_id else None
        if not asset or asset.carteira_id != cid:
            falhas.append(f"{item.get('ticker')}: ativo não encontrado")
            continue
        try:
            if item.get("acao") == "compra":
                asset.num_acoes = item["qtd_nova"]
                asset.preco_medio = item["preco_medio_novo"]
            elif item.get("acao") == "venda":
                v = VendaAtivo(carteira_id=cid, ticker=asset.ticker,
                               classe=item.get("classe_ir") or "acao",
                               data_venda=item["data"], quantidade=item["quantidade"],
                               valor_venda=item["valor_operacao"],
                               custo_total=item["custo_total_venda"],
                               demais_custos=item.get("taxa_alocada") or 0,
                               obs="Importado de nota de corretagem")
                db.session.add(v)
                asset.num_acoes = item["qtd_nova"]
                if item["qtd_nova"] <= 0:
                    asset.preco_medio = 0.0
            else:
                falhas.append(f"{item.get('ticker')}: ação desconhecida")
                continue
            aplicados.append(item.get("ticker"))
        except (KeyError, TypeError) as e:
            falhas.append(f"{item.get('ticker')}: dado incompleto ({e})")
    db.session.commit()
    return jsonify({"ok": True, "aplicados": aplicados, "falhas": falhas})


# --------------------------------------------------------------------------- #
# "Atualizar cotações" — refeito do zero (2026-10-10)
#
# Tentativa anterior: o próprio request HTTP buscava as cotações (em paralelo, até 24 de
# cada vez) e só respondia no final. Não importa quanto paralelismo a gente colocasse, o
# PRÓPRIO PROXY da Render (não o nosso gunicorn — esse aguenta 90s) corta a conexão com 502
# perto de ~30s, e o plano free parece não entregar paralelismo de verdade pra escapar disso.
# A segunda tentativa (o navegador dividir a carteira em lotes menores e chamar o endpoint
# várias vezes) ainda deixava o usuário exposto a qualquer lote individual que passasse dos
# ~30s, e ficou frágil/complicada de manter.
#
# Solução nova: o request HTTP não espera a busca terminar NUNCA — ele só anota "comece a
# atualizar essa carteira" numa variável em memória e devolve resposta na hora (sempre em
# milissegundos, não corre risco nenhum de timeout). A busca de verdade roda numa thread em
# segundo plano, independente do ciclo requisição/resposta que a disparou. O navegador
# acompanha o progresso chamando /refresh/status de tempos em tempos (polling) — essa
# chamada também é instantânea, só lê o dicionário em memória, então nunca tem o que estourar.
#
# Funciona com a Render de hoje porque o Procfile sobe só 1 worker gunicorn (sem --workers):
# esse dicionário em memória é visto por toda requisição do processo. Se um dia o número de
# workers mudar (mais de 1), isso para de funcionar direito — cada worker teria sua própria
# cópia do dicionário, e o polling podia cair num worker que nunca viu aquele job.
_REFRESH_LOCK = threading.Lock()
_REFRESH_JOBS = {}  # carteira_id -> {"rodando","total","feito","erro","concluido_em"}


def _job_vazio(total=0):
    return {"rodando": False, "total": total, "feito": 0, "erro": None, "concluido_em": None}


def _rodar_refresh_em_background(cid, pares, moeda):
    """Roda na thread em segundo plano — pares é [(asset_id, ticker), ...], já extraído como
    strings/números simples ANTES de entrar aqui, porque os objetos Asset do SQLAlchemy não
    sobrevivem a trocar de thread (a sessão é presa ao contexto de aplicação que a criou).
    Com app.app_context() cria um contexto (e portanto uma sessão) novo, só dessa thread."""
    with app.app_context():
        try:
            # 24 workers em paralelo (valor original) já derrubou o processo mais de uma vez
            # na Render gratuita: cada busca carrega uma página HTML de ~2MB do Investidor10 e
            # faz regex em cima — com 24 delas ao mesmo tempo, o pico de memória/CPU é alto
            # demais pro plano free (visto nos logs: "WORKER TIMEOUT" e até um "SIGKILL!
            # Perhaps out of memory"). 6 é bem mais gentil com o processo; o preço é a busca
            # inteira demorar mais (mais "rodadas"), mas ainda fica bem abaixo do teto de 120s
            # mesmo pra carteiras grandes (50 ativos / 6 workers ~= 9 rodadas).
            ex = ThreadPoolExecutor(max_workers=6)
            futuros = {ex.submit(fetch_quote, ticker, moeda): aid for aid, ticker in pares}
            try:
                # teto pro conjunto inteiro — sem isso, se o yfinance travar numa cotação
                # (sem garantia de timeout interno), o job fica "rodando" pra sempre e a
                # tela trava em "atualizando X/Y..." até reiniciar o processo. Com o teto,
                # na pior das hipóteses o usuário espera 2min e vê o que deu tempo de buscar.
                for fut in as_completed(futuros, timeout=120):
                    aid = futuros[fut]
                    try:
                        q = fut.result()
                    except Exception as e:  # noqa: BLE001 — uma cotação falhar não derruba o resto
                        q = {"preco": None, "vpa": None, "pvp": None, "dy": None, "erro": str(e)}
                    # grava e comita CADA resultado na hora, em vez de guardar tudo num dict e
                    # só escrever no final — se o processo morrer no meio (o motivo de tudo
                    # isso existir: viu-se nos logs da Render o worker sendo morto à força no
                    # meio de um refresh), o que já tinha sido buscado com sucesso até aquele
                    # ponto fica salvo, em vez de se perder junto com o resto.
                    a = db.session.get(Asset, aid)
                    if a and q["preco"]:
                        a.preco = q["preco"]
                        a.vpa = a.vpa if a.vpa_manual else (q["vpa"] or 0)
                        a.pvp = q["pvp"] or 0
                        a.dy = q["dy"] or 0
                        a.updated_at = datetime.now().isoformat(timespec="seconds")
                        # achou cotação de verdade pra um ativo que tinha ficado marcado manual
                        # — "manual" nesse app só deveria existir pra ativo que NÃO é ticker de
                        # bolsa (Tesouro Direto, Fundo DI...); se a busca deu certo agora, ele é
                        # um ticker de verdade e não devia ter ficado preso em manual pra
                        # sempre. Isso conserta sozinho o caso de um ativo que falhou na busca
                        # só na hora de criar (ex.: instabilidade passageira do provedor) e
                        # desde então nunca mais foi tocado pelo "Atualizar cotações" (que antes
                        # pulava tudo que já era manual).
                        a.manual = 0
                        db.session.commit()
                    with _REFRESH_LOCK:
                        _REFRESH_JOBS[cid]["feito"] += 1
            except FuturesTimeoutError:
                with _REFRESH_LOCK:
                    j = _REFRESH_JOBS[cid]
                    pendentes = j["total"] - j["feito"]
                    j["erro"] = (f"{pendentes} cotação(ões) demoraram demais e foram "
                                 "puladas — clique em Atualizar de novo pra tentar essas.")
            finally:
                # não espera as tarefas presas morrerem (cancel_futures só cancela as que
                # nem começaram) — a thread travada vira órfã e morre sozinha depois,
                # sem segurar nosso job
                ex.shutdown(wait=False, cancel_futures=True)
        except Exception as e:  # noqa: BLE001 — nunca pode deixar o job "rodando" pra sempre
            with _REFRESH_LOCK:
                _REFRESH_JOBS[cid]["erro"] = str(e)
        finally:
            with _REFRESH_LOCK:
                _REFRESH_JOBS[cid]["rodando"] = False
                _REFRESH_JOBS[cid]["concluido_em"] = datetime.now().isoformat(timespec="seconds")


@app.route("/api/carteira/<int:cid>/refresh", methods=["POST"])
@login_required
def api_refresh(cid):
    c = get_carteira_or_404(cid)
    require_owner(c)
    with _REFRESH_LOCK:
        job_atual = _REFRESH_JOBS.get(cid)
        if job_atual and job_atual["rodando"]:
            return jsonify({"ok": True, **job_atual})
        # inclui os já marcados "manual" também — é a forma de recuperar sozinho um ticker de
        # bolsa de verdade que ficou preso em manual por ter falhado a busca uma vez (ver
        # comentário no final de _rodar_refresh_em_background). Pra quem é manual de verdade
        # (Tesouro Direto etc.) a busca simplesmente não acha nada e nada muda, sem custo real.
        assets = Asset.query.filter_by(carteira_id=cid).all()
        pares = [(a.id, a.ticker) for a in assets]
        if not pares:
            job = _job_vazio()
            job["concluido_em"] = datetime.now().isoformat(timespec="seconds")
            _REFRESH_JOBS[cid] = job
            return jsonify({"ok": True, **job})
        job = _job_vazio(total=len(pares))
        job["rodando"] = True
        _REFRESH_JOBS[cid] = job
    threading.Thread(target=_rodar_refresh_em_background,
                      args=(cid, pares, c.moeda or "BRL"), daemon=True).start()
    return jsonify({"ok": True, **job})


@app.route("/api/carteira/<int:cid>/refresh/status")
@login_required
def api_refresh_status(cid):
    c = get_carteira_or_404(cid)
    require_owner(c)
    with _REFRESH_LOCK:
        job = _REFRESH_JOBS.get(cid) or _job_vazio()
        return jsonify(dict(job))


# --------------------------------------------------------------------------- #
# Rentabilidade mensal (réplica da planilha "Rent. Geral Acum.")
# --------------------------------------------------------------------------- #

def rent_compute(cid):
    """Calcula toda a série histórica de rentabilidade de uma carteira.

    Retorno do mês = (ValorFinal + Resgate + Proventos) / (Base + Aporte) - 1
    Isso trata resgate e proventos como dinheiro que saiu do fundo (positivo
    para o retorno quando há lucro), evitando o bug de mostrar -100% num
    resgate lucrativo que zera a posição.
    Acumulado = capitalização composta dos retornos mensais.
    Um ativo só aparece a partir do seu início efetivo: o mais antigo entre
    (a) o mês em que foi criado (inicio_ano/mes) e (b) o mês do seu primeiro
    lançamento real. Isso evita tanto "vazar" para antes da criação quanto
    "vazar" para antes do primeiro lançamento em ativos antigos que não têm
    inicio_ano preenchido (criados antes desse recurso existir).
    """
    # joinedload evita 1 consulta ao banco por ativo (N+1): sem isso, uma carteira
    # com 50 ativos e anos de histórico faz 50 idas ao banco extras TODA vez que
    # essa função roda — e ela roda a cada troca de mês, aba ou recarregamento.
    ativos = RentAtivo.query.filter_by(carteira_id=cid) \
        .options(db.joinedload(RentAtivo.movs)) \
        .order_by(RentAtivo.ordem, RentAtivo.id).all()
    caixa_ids = {a.id for a in ativos if (a.classe or "") == "Caixa" or a.is_caixa}
    movs = {}
    for a in ativos:
        for m in a.movs:
            movs[(a.id, m.ano, m.mes)] = m
    ativos_out = [{"id": a.id, "nome": a.nome, "classe": a.classe or ""}
                  for a in ativos]

    def inicio_efetivo(a):
        candidatos = []
        if a.inicio_ano:
            candidatos.append((a.inicio_ano, a.inicio_mes or 1))
        movs_ativo = [(m.ano, m.mes) for m in a.movs]
        if movs_ativo:
            candidatos.append(min(movs_ativo))
        return min(candidatos) if candidatos else None

    inicio_por_ativo = {a.id: inicio_efetivo(a) for a in ativos}
    if not movs:
        return {"ativos": ativos_out, "meses": {}, "anos": []}

    periodos = sorted({(m.ano, m.mes) for m in movs.values()})
    anos = sorted({p[0] for p in periodos})
    # série completa do primeiro ao último mês lançado
    a0, m0 = periodos[0]
    a1, m1 = periodos[-1]
    # estende o fim da série até hoje e até o último ano adicionado manualmente,
    # para os ativos continuarem "copiando" o saldo nos anos seguintes mesmo
    # sem nenhum lançamento novo em nenhum ativo da carteira
    c = db.session.get(Carteira, cid)
    hoje = datetime.now()
    candidatos_fim = [(a1, m1), (hoje.year, hoje.month)]
    if c and c.anos_json:
        anos_extra = [int(x) for x in c.anos_json.split(",") if x.strip().isdigit()]
        if anos_extra:
            candidatos_fim.append((max(anos_extra), 12))
    a1, m1 = max(candidatos_fim)
    serie = []
    y, mth = a0, m0
    while (y, mth) <= (a1, m1):
        serie.append((y, mth))
        mth += 1
        if mth > 12:
            mth = 1; y += 1

    ultimo_final = {a.id: None for a in ativos}   # carrega o saldo entre meses
    ja_comecou = {a.id: False for a in ativos}    # já teve algum lançamento?
    acum = 1.0
    out_meses = {}
    for (y, mth) in serie:
        linhas = []
        tot = {"base": 0.0, "aporte": 0.0, "resgate": 0.0, "proventos": 0.0, "aluguel": 0.0,
               "jcp": 0.0, "rendimento_fii": 0.0, "rendimento_fii_infra": 0.0, "final": 0.0}
        geracao_caixa = 0.0   # rendimento puro dos fundos caixa/DI no mês
        tem_dado = False
        for a in ativos:
            # ativo ainda não existia neste período (antes do início efetivo) -> ignora
            inicio = inicio_por_ativo[a.id]
            if inicio and (y, mth) < inicio:
                continue
            mv = movs.get((a.id, y, mth))
            base = ultimo_final[a.id]
            if base is None:
                base = (mv.valor_base if mv else 0) or 0
            aporte = (mv.aporte if mv else 0) or 0
            resgate = (mv.resgate if mv else 0) or 0
            prov = (mv.proventos if mv else 0) or 0
            aluguel = (mv.aluguel if mv else 0) or 0
            jcp = (mv.jcp if mv else 0) or 0
            rend_fii = (mv.rendimento_fii if mv else 0) or 0
            rend_fii_infra = (mv.rendimento_fii_infra if mv else 0) or 0
            final = (mv.valor_final if mv else None)
            if mv:
                tem_dado = True
            # "estimado": o mês ainda não foi fechado (ninguém preencheu valor final
            # de verdade) — usamos o saldo anterior só pra rentabilidade não desabar
            # pra -100%, mas isso NUNCA pode aparecer pro usuário como se fosse um
            # valor digitado, senão ele vê o número, estranha e apaga — o que grava
            # um zero de verdade e recria o mesmo bug (foi exatamente o que aconteceu
            # em 2026-08-30 com SGOV/Realty Income).
            estimado = final is None
            if final is None:
                final = base if base else 0
            rent = None
            denom = base + aporte
            if denom:
                rent = (final + resgate + prov + aluguel + jcp + rend_fii + rend_fii_infra) / denom - 1
            # decide se o ativo aparece na lista deste mês:
            #  - aparece se teve lançamento, se ainda tem saldo, ou se nunca começou
            #  - some se foi encerrado (saldo 0, sem lançamento, mas já operou antes)
            if mv or base > 0 or not ja_comecou[a.id]:
                mostrar = True
            else:
                mostrar = False
            linhas.append({"ativo_id": a.id, "nome": a.nome, "base": base,
                           "aporte": aporte, "resgate": resgate,
                           "proventos": prov, "aluguel": aluguel, "jcp": jcp,
                           "rendimento_fii": rend_fii, "rendimento_fii_infra": rend_fii_infra,
                           "final": final, "rent": rent,
                           "tem_mov": bool(mv), "mostrar": mostrar,
                           "final_estimado": estimado})
            if mv:
                ja_comecou[a.id] = True
            tot["base"] += base; tot["aporte"] += aporte
            tot["resgate"] += resgate; tot["proventos"] += prov
            tot["aluguel"] += aluguel; tot["jcp"] += jcp
            tot["rendimento_fii"] += rend_fii; tot["rendimento_fii_infra"] += rend_fii_infra
            tot["final"] += final
            # geração de caixa = rendimento do ativo (só p/ fundos caixa/DI) — "not estimado"
            # é necessário: num mês ainda não fechado, final=base (placeholder), então a conta
            # viraria "-aporte+resgate+prov" (um número real, não um placeholder neutro) se
            # o usuário já tivesse lançado aporte/resgate/provento nesse mês sem fechar o saldo
            if a.id in caixa_ids and mv and not estimado:
                geracao_caixa += final - base - aporte + resgate + prov
            ultimo_final[a.id] = final
        # retorno da carteira no mês
        rent_cart = None
        denom = tot["base"] + tot["aporte"]
        if denom:
            rent_cart = (tot["final"] + tot["resgate"] + tot["proventos"] + tot["aluguel"]
                         + tot["jcp"] + tot["rendimento_fii"] + tot["rendimento_fii_infra"]) / denom - 1
        if rent_cart is not None and tem_dado:
            acum *= (1 + rent_cart)
        for ln in linhas:
            ln["peso"] = (ln["final"] / tot["final"]) if tot["final"] else 0
        out_meses[f"{y}-{mth:02d}"] = {
            "ano": y, "mes": mth, "linhas": linhas,
            "patrimonio": tot["final"], "aportes": tot["aporte"], "resgates": tot["resgate"],
            # "dividendos" fica o total combinado (dividendo de ação + rendimento de FII) —
            # é o número que os cards/gráficos gerais já mostravam antes dessa separação
            # existir, então continuam somando os dois sem precisar mudar nada na exibição.
            # Rend. FII INFRA fica de fora de propósito (mesmo tratamento do JCP e do
            # Aluguel) — é pra poder isolar esse valor (governo estuda tributar essa
            # classe), não pra escondê-lo somado dentro de outro número.
            "dividendos": tot["proventos"] + tot["rendimento_fii"],
            "aluguel": tot["aluguel"], "jcp": tot["jcp"], "rendimento_fii": tot["rendimento_fii"],
            "rendimento_fii_infra": tot["rendimento_fii_infra"],
            "geracao_caixa": geracao_caixa if tem_dado else 0,
            "geracao_total": (geracao_caixa + tot["proventos"] + tot["aluguel"] + tot["jcp"]
                              + tot["rendimento_fii"] + tot["rendimento_fii_infra"]) if tem_dado else 0,
            "rent": rent_cart if tem_dado else None,
            "acumulado": (acum - 1) if tem_dado else None,
            "tem_dado": tem_dado,
        }
    return {"ativos": ativos_out, "meses": out_meses, "anos": anos}


@app.route("/rentabilidade")
@login_required
def rentabilidade():
    return render_template("rentabilidade.html", usuario=current_user.nome)


@app.route("/api/carteira/<int:cid>/rent")
@login_required
def api_rent(cid):
    c = get_carteira_or_404(cid)
    require_owner(c)  # carteira agora é privada: só o dono enxerga
    data = rent_compute(cid)
    data["editavel"] = c.user_id == current_user.id
    anos_cfg = [int(x) for x in (c.anos_json or "").split(",") if x.strip().isdigit()]
    renda_ref_por_ano = {}
    if c.renda_ref_json:
        try:
            renda_ref_por_ano = json.loads(c.renda_ref_json)
        except (TypeError, ValueError):
            renda_ref_por_ano = {}
    salario_minimo_por_ano = {}
    if c.salario_minimo_json:
        try:
            salario_minimo_por_ano = json.loads(c.salario_minimo_json)
        except (TypeError, ValueError):
            salario_minimo_por_ano = {}
    data["carteira"] = {"id": c.id, "nome": c.nome, "dono": c.dono.nome,
                        "renda_ref": c.renda_ref or 3457, "renda_ref_por_ano": renda_ref_por_ano,
                        "salario_minimo": c.salario_minimo or 0, "salario_minimo_por_ano": salario_minimo_por_ano,
                        "moeda": c.moeda or "BRL"}
    data["anos_cfg"] = anos_cfg
    return jsonify(data)


@app.route("/api/carteira/<int:cid>/rent/anos", methods=["POST"])
@login_required
def api_rent_add_ano(cid):
    c = get_carteira_or_404(cid)
    require_owner(c)
    d = request.get_json(force=True)
    atuais = {int(x) for x in (c.anos_json or "").split(",") if x.strip().isdigit()}
    # aceita um ano só {ano} ou uma lista {anos:[...]}
    novos = d.get("anos") or ([d.get("ano")] if d.get("ano") else [])
    for a in novos:
        try:
            atuais.add(int(a))
        except (TypeError, ValueError):
            pass
    c.anos_json = ",".join(str(x) for x in sorted(atuais))
    db.session.commit()
    return jsonify({"ok": True, "anos": sorted(atuais)})


@app.route("/admin/migrar-renda-salario")
@login_required
def admin_migrar_renda_salario():
    """Rota TEMPORÁRIA de uso único (remover depois de rodar): copia os valores de Renda
    de Referência (IBGE) e Salário Mínimo por ano, que o Rafael já cadastrou na carteira
    dele, para as carteiras de todos os outros usuários — só nos anos em que cada carteira
    já tem lançamento real (RentMov), sem inventar histórico que ela não tenha. Também
    garante que o ano 2027 esteja disponível (anos_json) em toda carteira do sistema.
    Esses dois valores são números públicos (IBGE/governo), iguais pra todo mundo num
    mesmo ano — não são dado pessoal de ninguém, por isso faz sentido copiar/sobrescrever.
    Dry-run por padrão (?aplicar=1 pra gravar de verdade). Só o próprio dono pode rodar."""
    if "nardi" not in current_user.nome.lower():
        abort(403)
    aplicar = request.args.get("aplicar") == "1"
    ano_novo = 2027

    candidatos_origem = User.query.filter(User.nome.ilike("%nardi%")).all()
    if len(candidatos_origem) != 1:
        return jsonify({"erro": "esperava 1 usuário com 'nardi' no nome, achei "
                                 f"{len(candidatos_origem)}",
                         "usuarios": [u.nome for u in candidatos_origem]}), 400
    origem_user = candidatos_origem[0]
    carteiras_origem = [c for c in origem_user.carteiras
                        if c.renda_ref_json or c.salario_minimo_json]
    if not carteiras_origem:
        return jsonify({"erro": "usuário de origem não tem renda_ref_json/"
                                 "salario_minimo_json preenchido em nenhuma carteira"}), 400
    origem = max(carteiras_origem,
                 key=lambda c: len(c.renda_ref_json or "") + len(c.salario_minimo_json or ""))
    renda_ref_origem = json.loads(origem.renda_ref_json) if origem.renda_ref_json else {}
    sm_origem = json.loads(origem.salario_minimo_json) if origem.salario_minimo_json else {}

    log = []
    total_valores_renda = total_valores_sm = total_anos_novo_ano = 0
    alvo = [c for c in Carteira.query.all() if c.user_id != origem_user.id]
    for c in alvo:
        ids_ativos = [a.id for a in RentAtivo.query.filter_by(carteira_id=c.id).all()]
        anos_com_dado = set()
        if ids_ativos:
            anos_com_dado = {str(a) for (a,) in
                              db.session.query(RentMov.ano).filter(RentMov.ativo_id.in_(ids_ativos))
                              .distinct().all()}
        renda_ref_atual = json.loads(c.renda_ref_json) if c.renda_ref_json else {}
        sm_atual = json.loads(c.salario_minimo_json) if c.salario_minimo_json else {}
        mudou = False
        for ano in anos_com_dado:
            if ano in renda_ref_origem and renda_ref_atual.get(ano) != renda_ref_origem[ano]:
                log.append(f"carteira #{c.id} ({c.dono.nome} / {c.nome}): "
                           f"renda_ref[{ano}] {renda_ref_atual.get(ano)} -> {renda_ref_origem[ano]}")
                renda_ref_atual[ano] = renda_ref_origem[ano]
                total_valores_renda += 1
                mudou = True
            if ano in sm_origem and sm_atual.get(ano) != sm_origem[ano]:
                log.append(f"carteira #{c.id} ({c.dono.nome} / {c.nome}): "
                           f"salario_minimo[{ano}] {sm_atual.get(ano)} -> {sm_origem[ano]}")
                sm_atual[ano] = sm_origem[ano]
                total_valores_sm += 1
                mudou = True
        atuais_anos_json = {int(x) for x in (c.anos_json or "").split(",") if x.strip().isdigit()}
        precisa_2027 = ano_novo not in atuais_anos_json
        if precisa_2027:
            total_anos_novo_ano += 1
        if aplicar:
            if mudou:
                c.renda_ref_json = json.dumps(renda_ref_atual)
                c.salario_minimo_json = json.dumps(sm_atual)
                if origem.renda_ref and not c.renda_ref:
                    c.renda_ref = origem.renda_ref
                if origem.salario_minimo and not c.salario_minimo:
                    c.salario_minimo = origem.salario_minimo
            if precisa_2027:
                atuais_anos_json.add(ano_novo)
                c.anos_json = ",".join(str(x) for x in sorted(atuais_anos_json))

    for c in origem_user.carteiras:
        atuais_anos_json = {int(x) for x in (c.anos_json or "").split(",") if x.strip().isdigit()}
        if ano_novo not in atuais_anos_json:
            total_anos_novo_ano += 1
            if aplicar:
                atuais_anos_json.add(ano_novo)
                c.anos_json = ",".join(str(x) for x in sorted(atuais_anos_json))

    if aplicar:
        db.session.commit()

    return jsonify({
        "aplicado": aplicar,
        "carteira_origem": f"#{origem.id} '{origem.nome}' (usuário '{origem_user.nome}')",
        "renda_ref_origem": renda_ref_origem,
        "salario_minimo_origem": sm_origem,
        "log": log,
        "resumo": f"{total_valores_renda} valor(es) de renda_ref, "
                  f"{total_valores_sm} valor(es) de salario_minimo, "
                  f"{total_anos_novo_ano} carteira(s) recebendo o ano {ano_novo}"
                  + ("" if aplicar else " — DRY-RUN, nada foi salvo. Adicione ?aplicar=1 pra gravar."),
    })


@app.route("/api/carteira/<int:cid>/rent/ativos", methods=["POST"])
@login_required
def api_rent_add_ativo(cid):
    c = get_carteira_or_404(cid)
    require_owner(c)
    d = request.get_json(force=True)
    nome = (d.get("nome") or "").strip()
    if not nome:
        return jsonify({"erro": "informe um nome"}), 400
    # se já existe um ativo com esse nome nessa carteira (ex.: você fechou a posição e está
    # reabrindo agora), reaproveita o mesmo registro em vez de criar um histórico novo e
    # desconectado — assim o gráfico e as estatísticas continuam somando tudo junto
    existente = RentAtivo.query.filter_by(carteira_id=cid).filter(
        db.func.lower(RentAtivo.nome) == nome.lower()).first()
    if existente:
        # garante um lançamento (mesmo que zerado) no mês atual, senão o ativo reaproveitado
        # continuaria escondido da tabela por já ter saldo zerado desde que foi encerrado
        ano, mes = d.get("ano"), d.get("mes")
        if ano and mes:
            ano, mes = int(ano), int(mes)
            if not RentMov.query.filter_by(ativo_id=existente.id, ano=ano, mes=mes).first():
                db.session.add(RentMov(ativo_id=existente.id, ano=ano, mes=mes))
                db.session.commit()
        return jsonify({"ok": True, "id": existente.id, "reaproveitado": True})
    maxord = db.session.query(db.func.coalesce(db.func.max(RentAtivo.ordem), 0)) \
        .filter_by(carteira_id=cid).scalar()
    # ativo só aparece a partir do mês/ano em que foi criado (não "vaza" para anos anteriores)
    ano = d.get("ano")
    mes = d.get("mes")
    a = RentAtivo(carteira_id=cid, nome=nome, ordem=maxord + 1,
                  inicio_ano=int(ano) if ano else None,
                  inicio_mes=int(mes) if mes else None)
    db.session.add(a)
    db.session.commit()
    return jsonify({"ok": True, "id": a.id})


@app.route("/api/carteira/<int:cid>/rent/reordenar", methods=["POST"])
@login_required
def api_rent_reordenar(cid):
    c = get_carteira_or_404(cid)
    require_owner(c)
    ids = request.get_json(force=True).get("ordem") or []
    ativos = {a.id: a for a in RentAtivo.query.filter_by(carteira_id=cid).all()}
    for i, aid in enumerate(ids):
        a = ativos.get(int(aid))
        if a:
            a.ordem = i
    db.session.commit()
    return jsonify({"ok": True})


# Mapas de tradução de classe ao trocar de moeda — espelham CLASSE_BRL_TO_USD /
# CLASSE_USD_TO_BRL do rentabilidade.html. Ficam duplicados de propósito (front só
# usa o dele pra popular o <select> na hora, sem depender de round-trip nenhum).
CLASSE_BRL_TO_USD = {"Renda Fixa": "Bond", "FII": "REIT", "Ações": "Stocks", "ETF": "ETF", "Caixa": "Cash"}
CLASSE_USD_TO_BRL = {"Bond": "Renda Fixa", "REIT": "FII", "Stocks": "Ações", "ETF": "ETF", "Cash": "Caixa"}


@app.route("/api/carteira/<int:cid>/rent/moeda", methods=["POST"])
@login_required
def api_rent_moeda(cid):
    """Troca a moeda da carteira E traduz a classe de todos os ativos NUMA TACADA SÓ.
    Antes o front fazia um PUT por ativo (às vezes dezenas, uma carteira grande = uma
    fila de requisições) — lento e, pro usuário, parecia que o botão nem tinha reagido."""
    c = get_carteira_or_404(cid)
    require_owner(c)
    nova = request.get_json(force=True).get("moeda")
    if nova not in ("BRL", "USD"):
        return jsonify({"erro": "moeda inválida"}), 400
    mapa = CLASSE_BRL_TO_USD if nova == "USD" else CLASSE_USD_TO_BRL
    for a in RentAtivo.query.filter_by(carteira_id=cid).all():
        if a.classe in mapa:
            a.classe = mapa[a.classe]
    c.moeda = nova
    db.session.commit()
    return jsonify({"ok": True})


@app.route("/api/rent/ativos/<int:aid>", methods=["PUT", "DELETE"])
@login_required
def api_rent_ativo(aid):
    a = db.session.get(RentAtivo, aid)
    if not a:
        abort(404)
    require_owner(db.session.get(Carteira, a.carteira_id))
    if request.method == "DELETE":
        db.session.delete(a)
    else:
        d = request.get_json(force=True)
        nome = (d.get("nome") or "").strip()
        if nome:
            a.nome = nome
        if "classe" in d:
            a.classe = (d["classe"] or "").strip()
    db.session.commit()
    return jsonify({"ok": True})


RENT_FIELDS = {"valor_base", "aporte", "resgate", "proventos", "aluguel", "jcp",
               "rendimento_fii", "rendimento_fii_infra", "valor_final"}


@app.route("/api/rent/mov", methods=["PUT"])
@login_required
def api_rent_mov():
    d = request.get_json(force=True) or {}
    try:
        ativo_id, ano, mes = int(d["ativo_id"]), int(d["ano"]), int(d["mes"])
    except (KeyError, TypeError, ValueError):
        return jsonify({"erro": "informe ativo_id, ano e mês válidos"}), 400
    a = db.session.get(RentAtivo, ativo_id)
    if not a:
        abort(404)
    require_owner(db.session.get(Carteira, a.carteira_id))
    mv = RentMov.query.filter_by(ativo_id=a.id, ano=ano, mes=mes).first()
    if not mv:
        mv = RentMov(ativo_id=a.id, ano=ano, mes=mes)
        db.session.add(mv)
    for k, v in d.items():
        if k in RENT_FIELDS:
            setattr(mv, k, float(v or 0))
    try:
        db.session.commit()
    except IntegrityError:
        # duas edições do mesmo ativo/mês chegaram quase juntas: a outra requisição já
        # criou a linha antes desta commitar. Refaz como atualização da linha existente.
        db.session.rollback()
        mv = RentMov.query.filter_by(ativo_id=a.id, ano=ano, mes=mes).first()
        for k, v in d.items():
            if k in RENT_FIELDS:
                setattr(mv, k, float(v or 0))
        db.session.commit()
    return jsonify({"ok": True})


# --------------------------------------------------------------------------- #
# Opções (venda coberta de put/call)
# --------------------------------------------------------------------------- #

@app.route("/opcoes")
@login_required
def opcoes():
    return render_template("opcoes.html", usuario=current_user.nome)


@app.route("/imposto-renda")
@login_required
def imposto_renda():
    return render_template("imposto_renda.html", usuario=current_user.nome)


@app.route("/api/carteira/<int:cid>/opcoes/vencendo-count")
@login_required
def api_opcoes_vencendo_count(cid):
    """Quantas operações em aberto vencem nos próximos 7 dias — usado pro badge no menu
    'Opções', visível mesmo fora da aba (sem precisar entrar lá toda semana pra lembrar)."""
    c = get_carteira_or_404(cid)
    require_owner(c)
    hoje = datetime.now().strftime("%Y-%m-%d")
    limite = (datetime.now() + timedelta(days=7)).strftime("%Y-%m-%d")
    n = OpcaoOp.query.filter_by(carteira_id=cid, status="aberta") \
        .filter(OpcaoOp.data_vencimento >= hoje, OpcaoOp.data_vencimento <= limite).count()
    return jsonify({"count": n})


@app.route("/api/carteira/<int:cid>/opcoes")
@login_required
def api_opcoes(cid):
    c = get_carteira_or_404(cid)
    require_owner(c)
    ops = OpcaoOp.query.filter_by(carteira_id=cid).order_by(OpcaoOp.data_abertura, OpcaoOp.id).all()
    out = [{
        "id": o.id, "ativo": o.ativo, "tipo": o.tipo, "operacao": o.operacao or "venda",
        "data_abertura": o.data_abertura, "data_vencimento": o.data_vencimento,
        "strike": o.strike or 0, "quantidade": o.quantidade or 0, "premio": o.premio or 0,
        "status": o.status or "aberta", "data_fechamento": o.data_fechamento or "",
        "custo_recompra": o.custo_recompra or 0, "preco_medio": o.preco_medio or 0,
        "custo_exercicio": o.custo_exercicio or 0, "obs": o.obs or "",
    } for o in ops]
    darfs = DarfPagamento.query.filter_by(carteira_id=cid).all()
    darfs_out = [{"id": d.id, "mes": d.mes, "regime": d.regime,
                  "data_pagamento": d.data_pagamento or "", "valor_pago": d.valor_pago or 0} for d in darfs]
    vendas = VendaAtivo.query.filter_by(carteira_id=cid).order_by(VendaAtivo.data_venda, VendaAtivo.id).all()
    vendas_out = [{"id": v.id, "ticker": v.ticker, "classe": v.classe or "acao",
                   "data_venda": v.data_venda or "", "quantidade": v.quantidade or 0,
                   "valor_venda": v.valor_venda or 0, "custo_total": v.custo_total or 0,
                   "demais_custos": v.demais_custos or 0, "obs": v.obs or ""} for v in vendas]
    restituicoes = RestituicaoCapital.query.filter_by(carteira_id=cid) \
        .order_by(RestituicaoCapital.data, RestituicaoCapital.id).all()
    restituicoes_out = [{"id": r.id, "ticker": r.ticker, "classe": r.classe or "acao",
                         "data": r.data or "", "valor_recebido": r.valor_recebido or 0,
                         "custo_abatido": r.custo_abatido or 0, "obs": r.obs or ""} for r in restituicoes]
    # valor investido por ativo (num_ações × preço médio) do Rebalanceamento — pro relatório
    # de "dividend yield" das opções (prêmio recebido ÷ capital investido na ação)
    assets = Asset.query.filter_by(carteira_id=cid).all()
    ativos_out = [{"ticker": a.ticker, "classe": a.classe or "",
                   "valor_investido": (a.num_acoes or 0) * (a.preco_medio or 0)} for a in assets]
    return jsonify({
        "operacoes": out,
        "darfs": darfs_out,
        "vendas": vendas_out,
        "restituicoes": restituicoes_out,
        "ativos": ativos_out,
        "carteira": {"id": c.id, "nome": c.nome, "dono": c.dono.nome, "moeda": c.moeda or "BRL",
                     "prejuizo_inicial_ir": c.prejuizo_inicial_ir or 0,
                     "prejuizo_inicial_fii": c.prejuizo_inicial_fii or 0},
        "editavel": c.user_id == current_user.id,
    })


@app.route("/api/carteira/<int:cid>/opcoes/prejuizo-inicial", methods=["POST"])
@login_required
def api_opcoes_prejuizo_inicial(cid):
    """Salva o saldo de prejuízo (regime comum) vindo de ANTES do histórico lançado no
    app — ex.: saldo que já constava na declaração de IR do ano anterior."""
    c = get_carteira_or_404(cid)
    require_owner(c)
    d = request.get_json(force=True) or {}
    c.prejuizo_inicial_ir = abs(float(d.get("valor") or 0))
    db.session.commit()
    return jsonify({"ok": True, "prejuizo_inicial_ir": c.prejuizo_inicial_ir})


@app.route("/api/carteira/<int:cid>/opcoes/prejuizo-inicial-fii", methods=["POST"])
@login_required
def api_opcoes_prejuizo_inicial_fii(cid):
    """Mesma ideia do prejuízo inicial de ações/opções, mas pro regime próprio de FII —
    não mistura com o de cima."""
    c = get_carteira_or_404(cid)
    require_owner(c)
    d = request.get_json(force=True) or {}
    c.prejuizo_inicial_fii = abs(float(d.get("valor") or 0))
    db.session.commit()
    return jsonify({"ok": True, "prejuizo_inicial_fii": c.prejuizo_inicial_fii})


VENDA_ATIVO_FIELDS = {"ticker", "classe", "data_venda", "quantidade", "valor_venda",
                      "custo_total", "demais_custos", "obs"}
VENDA_ATIVO_NUM_FIELDS = {"quantidade", "valor_venda", "custo_total", "demais_custos"}


@app.route("/api/carteira/<int:cid>/vendas-ativos", methods=["POST"])
@login_required
def api_venda_ativo_add(cid):
    """Venda de ação ou FII no mercado à vista, fora de opção — alimenta a apuração de
    IR igual uma operação de opção, mas com a regra de cada classe (ver calcular_ir_opcoes
    e calcular_ir_fii)."""
    c = get_carteira_or_404(cid)
    require_owner(c)
    d = request.get_json(force=True) or {}
    hoje = datetime.now().strftime("%Y-%m-%d")
    data_venda = d.get("data_venda") or hoje
    try:
        datetime.strptime(data_venda, "%Y-%m-%d")
    except ValueError:
        return jsonify({"erro": "data inválida em 'data_venda': use o formato AAAA-MM-DD"}), 400
    v = VendaAtivo(carteira_id=cid, ticker=(d.get("ticker") or "").strip().upper(),
                   classe=d.get("classe") if d.get("classe") in ("acao", "fii") else "acao",
                   data_venda=data_venda, quantidade=float(d.get("quantidade") or 0),
                   valor_venda=float(d.get("valor_venda") or 0),
                   custo_total=float(d.get("custo_total") or 0),
                   demais_custos=float(d.get("demais_custos") or 0))
    db.session.add(v)
    db.session.commit()
    return jsonify({"ok": True, "id": v.id})


@app.route("/api/vendas-ativos/<int:vid>", methods=["PUT", "DELETE"])
@login_required
def api_venda_ativo_editar(vid):
    v = db.session.get(VendaAtivo, vid)
    if not v:
        abort(404)
    require_owner(db.session.get(Carteira, v.carteira_id))
    if request.method == "DELETE":
        db.session.delete(v)
        db.session.commit()
        return jsonify({"ok": True})
    d = request.get_json(force=True) or {}
    if "data_venda" in d and d["data_venda"]:
        try:
            datetime.strptime(d["data_venda"], "%Y-%m-%d")
        except ValueError:
            return jsonify({"erro": "data inválida em 'data_venda': use o formato AAAA-MM-DD"}), 400
    for k, val in d.items():
        if k not in VENDA_ATIVO_FIELDS:
            continue
        if k in VENDA_ATIVO_NUM_FIELDS:
            setattr(v, k, float(val or 0))
        elif k == "ticker":
            v.ticker = (val or "").strip().upper()
        elif k == "classe":
            if val in ("acao", "fii"):
                v.classe = val
        else:
            setattr(v, k, val)
    db.session.commit()
    return jsonify({"ok": True})


@app.route("/api/carteira/<int:cid>/restituicoes-capital", methods=["POST"])
@login_required
def api_restituicao_capital_add(cid):
    """Restituição/devolução de capital (ver classe RestituicaoCapital): abate o custo de
    aquisição do ativo no Rebalanceamento e, se sobrar valor além desse custo, guarda o
    excedente (calculado aqui, na hora, a partir do preço médio ATUAL do ativo — não existe
    histórico de preço médio por data no app, então pra um lançamento de um evento antigo
    o resultado só é exato se o preço médio não tiver mudado desde lá)."""
    c = get_carteira_or_404(cid)
    require_owner(c)
    d = request.get_json(force=True) or {}
    ticker = (d.get("ticker") or "").strip().upper()
    if not ticker:
        return jsonify({"erro": "informe o ticker"}), 400
    hoje = datetime.now().strftime("%Y-%m-%d")
    data_evento = d.get("data") or hoje
    try:
        datetime.strptime(data_evento, "%Y-%m-%d")
    except ValueError:
        return jsonify({"erro": "data inválida: use o formato AAAA-MM-DD"}), 400
    try:
        valor_recebido = float(d.get("valor_recebido") or 0)
    except (TypeError, ValueError):
        return jsonify({"erro": "valor_recebido inválido"}), 400
    if valor_recebido <= 0:
        return jsonify({"erro": "valor_recebido precisa ser maior que zero"}), 400
    classe = d.get("classe") if d.get("classe") in ("acao", "fii") else "acao"

    asset = Asset.query.filter_by(carteira_id=cid, ticker=ticker).first()
    if not asset:
        return jsonify({"erro": f"{ticker} não encontrado no Rebalanceamento dessa carteira "
                                 "— cadastre o ativo lá primeiro (é de onde vem o custo de "
                                 "aquisição usado nessa conta)"}), 400

    custo_atual = (asset.preco_medio or 0) * (asset.num_acoes or 0)
    if valor_recebido <= custo_atual:
        custo_abatido = valor_recebido
    else:
        custo_abatido = custo_atual
    if asset.num_acoes:
        asset.preco_medio = max(0.0, (custo_atual - custo_abatido) / asset.num_acoes)

    r = RestituicaoCapital(carteira_id=cid, ticker=ticker, classe=classe, data=data_evento,
                           valor_recebido=valor_recebido, custo_abatido=custo_abatido,
                           obs=(d.get("obs") or "").strip())
    db.session.add(r)
    db.session.commit()
    return jsonify({"ok": True, "id": r.id, "custo_abatido": custo_abatido,
                     "excedente": round(valor_recebido - custo_abatido, 2),
                     "preco_medio_novo": asset.preco_medio})


@app.route("/api/restituicoes-capital/<int:rid>", methods=["DELETE"])
@login_required
def api_restituicao_capital_del(rid):
    r = db.session.get(RestituicaoCapital, rid)
    if not r:
        abort(404)
    require_owner(db.session.get(Carteira, r.carteira_id))
    # desfaz o abatimento no preço médio, melhor esforço: só funciona direito se a
    # quantidade de ações não tiver mudado desde o lançamento (não guardamos um histórico
    # de quantidade por data) — ainda assim é melhor que deixar o preço médio errado parado
    asset = Asset.query.filter_by(carteira_id=r.carteira_id, ticker=r.ticker).first()
    if asset and asset.num_acoes and r.custo_abatido:
        custo_atual = (asset.preco_medio or 0) * asset.num_acoes
        asset.preco_medio = (custo_atual + r.custo_abatido) / asset.num_acoes
    db.session.delete(r)
    db.session.commit()
    return jsonify({"ok": True})


@app.route("/api/carteira/<int:cid>/opcoes", methods=["POST"])
@login_required
def api_opcoes_add(cid):
    c = get_carteira_or_404(cid)
    require_owner(c)
    d = request.get_json(force=True) or {}
    hoje = datetime.now().strftime("%Y-%m-%d")
    # mesma validação do PUT de edição (ver OPCAO_DATA_FIELDS mais abaixo) — faltava aqui,
    # deixando a operação já nascer com uma data fora de AAAA-MM-DD se viesse de uma chamada
    # direta à API (o <input type="date"> do navegador evita isso na tela normal, mas não
    # é a única porta de entrada). Sem essa trava, calcular_ir_opcoes corrompe o mês em
    # silêncio via fech[:7] — exatamente o bug que o PUT já corrige do outro lado.
    for campo in ("data_abertura", "data_vencimento"):
        valor = d.get(campo)
        if valor:
            try:
                datetime.strptime(valor, "%Y-%m-%d")
            except ValueError:
                return jsonify({"erro": f"data inválida em '{campo}': use o formato AAAA-MM-DD"}), 400
    o = OpcaoOp(carteira_id=cid, ativo=(d.get("ativo") or "").strip().upper(),
                tipo=d.get("tipo") if d.get("tipo") in ("PUT", "CALL") else "PUT",
                operacao=d.get("operacao") if d.get("operacao") in ("venda", "compra") else "venda",
                data_abertura=d.get("data_abertura") or hoje,
                data_vencimento=d.get("data_vencimento") or hoje,
                strike=float(d.get("strike") or 0), quantidade=float(d.get("quantidade") or 100),
                premio=float(d.get("premio") or 0), status="aberta")
    db.session.add(o)
    db.session.commit()
    return jsonify({"ok": True, "id": o.id})


OPCAO_FIELDS = {"ativo", "tipo", "operacao", "data_abertura", "data_vencimento", "strike",
                "quantidade", "premio", "status", "data_fechamento", "custo_recompra",
                "preco_medio", "custo_exercicio", "obs"}
OPCAO_NUM_FIELDS = {"strike", "quantidade", "premio", "custo_recompra", "preco_medio", "custo_exercicio"}
OPCAO_DATA_FIELDS = {"data_abertura", "data_vencimento", "data_fechamento"}


@app.route("/api/opcoes/<int:oid>", methods=["PUT", "DELETE"])
@login_required
def api_opcao_editar(oid):
    o = db.session.get(OpcaoOp, oid)
    if not o:
        abort(404)
    require_owner(db.session.get(Carteira, o.carteira_id))
    if request.method == "DELETE":
        db.session.delete(o)
        db.session.commit()
        return jsonify({"ok": True})
    d = request.get_json(force=True) or {}
    # data inválida aqui não dá erro nenhum na hora — só vira uma string esquisita salva em
    # data_fechamento, que quebra a apuração de IR em silêncio depois (calcular_ir_opcoes
    # usa fech[:7] pra achar o mês; "20/09/2026"[:7] vira "20/09/2", um mês fantasma que
    # nunca bate com nada). Validado ANTES de aplicar qualquer campo, pra um valor inválido
    # rejeitar o PUT inteiro em vez de corromper só esse campo sem avisar ninguém.
    for campo in OPCAO_DATA_FIELDS:
        valor = d.get(campo)
        if valor:
            try:
                datetime.strptime(valor, "%Y-%m-%d")
            except ValueError:
                return jsonify({"erro": f"data inválida em '{campo}': use o formato AAAA-MM-DD"}), 400
    for k, v in d.items():
        if k not in OPCAO_FIELDS:
            continue
        if k in OPCAO_NUM_FIELDS:
            setattr(o, k, float(v or 0))
        elif k == "ativo":
            o.ativo = (v or "").strip().upper()
        elif k == "tipo":
            if v in ("PUT", "CALL"):
                o.tipo = v
        elif k == "operacao":
            if v in ("venda", "compra"):
                o.operacao = v
        elif k == "status":
            if v in ("aberta", "po", "exercida", "recomprada"):
                o.status = v
        else:
            setattr(o, k, v or "")
    db.session.commit()
    return jsonify({"ok": True})


def _premio_total_opcao(o):
    sinal = -1 if o.operacao == "compra" else 1
    return sinal * (o.premio or 0) * (o.quantidade or 0)


def _custo_total_opcao(o):
    return (o.custo_recompra or 0) * (o.quantidade or 0)


def _resultado_opcao(o):
    """Mesma fórmula do resultadoOp() em templates/opcoes.html — tem que ficar idêntica
    às duas, senão o relatório em PDF (gerado aqui no servidor) mostra um número diferente
    do que a aba já mostra na tela pro usuário."""
    if (o.status or "aberta") == "aberta":
        return None
    resultado = _premio_total_opcao(o)
    if o.status == "recomprada":
        resultado -= _custo_total_opcao(o)
    return resultado


def _resultado_opcao_para_ir(o):
    """Port exato do resultadoOpcaoParaIR() em templates/opcoes.html — diferente de
    _resultado_opcao() (usada na tabela de operações e nas estatísticas), essa versão
    também exclui 'exercida': quando a opção é exercida, o prêmio não é renda de opção
    tributável a 15%/20% — numa CALL vira parte do valor de venda da ação (ver
    calcular_ir_acoes_exercicio), numa PUT abate o preço de compra da ação adquirida (sem
    fato gerador agora). Usada só dentro de calcular_ir_opcoes."""
    if (o.status or "aberta") in ("aberta", "exercida"):
        return None
    return _resultado_opcao(o)


def _lucro_venda_acao(o):
    """Port de lucroVendaAcao() — só existe pra CALL exercida: lucro da venda da ação
    (separado do prêmio), (strike - preço médio) × quantidade."""
    if o.tipo != "CALL" or o.status != "exercida" or not o.preco_medio:
        return None
    return (o.strike - o.preco_medio) * (o.quantidade or 0)


def _lucro_total_operacao(o):
    """Port de lucroTotalOperacao() — ganho tributável completo da venda de ação por
    exercício de CALL: lucro da venda + prêmio recebido (que a Receita soma ao valor de
    venda nesse caso) - custo de corretagem do exercício."""
    lv = _lucro_venda_acao(o)
    if lv is None:
        return None
    return lv + _premio_total_opcao(o) - (o.custo_exercicio or 0)


def calcular_ir_acoes_exercicio(operacoes):
    """Agrega, por mês, as vendas de ações geradas por exercício de CALL: total vendido
    (strike × quantidade, só informativo) e o ganho (lucro_total_operacao).

    IMPORTANTE (corrigido em 2026-11 a partir de documento com a regra certa, IN RFB
    1.585/2015 art. 59 §2º, inciso IV): venda de ação por EXERCÍCIO DE OPÇÃO nunca entra
    na isenção de R$20 mil/mês — essa isenção vale só pra venda "normal" no mercado à
    vista. Por isso 'isento' é sempre False aqui; o ganho (positivo OU negativo) sempre
    contribui pra base de cálculo, sem teste de limite nenhum. (Antes desta correção o
    código testava vendas<=20000 e marcava como isento — estava errado, subestimava o IR
    devido nos meses de exercício.) Não calcula IR/DARF sozinho — pela regra da Receita,
    dentro do regime comum, ações e opções entram na MESMA apuração mensal (uma perda
    abate a outra, o mesmo mínimo de R$10 vale pra soma dos dois); isso é só o insumo de
    calcular_ir_opcoes."""
    exercidas_call = [o for o in operacoes
                      if o.tipo == "CALL" and o.status == "exercida" and o.preco_medio]
    por_mes = {}
    for o in exercidas_call:
        fech = o.data_fechamento or o.data_vencimento
        mes = fech[:7] if fech else None
        if not mes:
            continue
        bucket = por_mes.setdefault(mes, {"vendas": 0.0, "ganho": 0.0})
        bucket["vendas"] += (o.strike or 0) * (o.quantidade or 0)
        bucket["ganho"] += (_lucro_total_operacao(o) or 0)

    linhas = []
    for mes in sorted(por_mes):
        vendas, ganho = por_mes[mes]["vendas"], por_mes[mes]["ganho"]
        linhas.append({"mes": mes, "vendas": vendas, "ganho": ganho, "isento": False})
    return linhas


def calcular_ir_restituicao_capital(restituicoes):
    """Excedente tributável de restituição/devolução de capital (quando o valor recebido
    ultrapassa o custo de aquisição que ainda restava no ativo — ver RestituicaoCapital).
    Mesmo regime comum de ações, mas tratado como NUNCA isento da isenção de R$20mil/mês,
    mesmo critério já usado pra venda por exercício de opção (calcular_ir_acoes_exercicio):
    restituição de capital não é uma alienação no mercado à vista, é uma devolução de
    capital pela própria empresa — não há jurisprudência 100% pacífica sobre isso, e essa
    é a leitura conservadora (evita subestimar o IR devido). Só ações entram aqui — FII
    fica fora (regime próprio, caso raríssimo nem coberto ainda)."""
    por_mes = {}
    for r in restituicoes:
        if (r.classe or "acao").lower() != "acao":
            continue
        excedente = (r.valor_recebido or 0) - (r.custo_abatido or 0)
        if excedente <= 0:
            continue
        mes = (r.data or "")[:7]
        if not mes:
            continue
        bucket = por_mes.setdefault(mes, {"vendas": 0.0, "ganho": 0.0})
        bucket["vendas"] += r.valor_recebido or 0
        bucket["ganho"] += excedente

    linhas = []
    for mes in sorted(por_mes):
        vendas, ganho = por_mes[mes]["vendas"], por_mes[mes]["ganho"]
        linhas.append({"mes": mes, "vendas": vendas, "ganho": ganho, "isento": False})
    return linhas


def calcular_ir_vendas_acoes_vista(vendas):
    """Vendas de AÇÃO no mercado à vista, lançadas direto (não via exercício de opção —
    essas ficam em calcular_ir_acoes_exercicio). É a ÚNICA categoria que testa de
    verdade a isenção de R$20mil/mês: venda por exercício de opção NUNCA tem essa
    isenção (ver calcular_ir_acoes_exercicio); 'isento' aqui só é True com vendas do mês
    ≤ R$20mil E ganho positivo — um prejuízo nunca é isento, continua contando
    (negativo) pra compensar depois."""
    por_mes = {}
    for v in vendas:
        if (v.classe or "acao").lower() != "acao":
            continue
        mes = (v.data_venda or "")[:7]
        if not mes:
            continue
        bucket = por_mes.setdefault(mes, {"vendas": 0.0, "ganho": 0.0})
        bucket["vendas"] += v.valor_venda or 0
        bucket["ganho"] += (v.valor_venda or 0) - (v.custo_total or 0) - (v.demais_custos or 0)

    LIMITE_ISENCAO_VENDAS = 20000
    linhas = []
    for mes in sorted(por_mes):
        vendas_mes, ganho = por_mes[mes]["vendas"], por_mes[mes]["ganho"]
        isento = vendas_mes <= LIMITE_ISENCAO_VENDAS and ganho > 0
        linhas.append({"mes": mes, "vendas": vendas_mes, "ganho": ganho, "isento": isento})
    return linhas


def calcular_ir_fii(vendas, prejuizo_inicial_fii=0.0):
    """Apuração de FII — regime TOTALMENTE separado de ações/opções: sempre tributável a
    20% (Lei 11.196/2005, art. 3º, XIII — nunca tem a isenção de R$20mil, mesmo vendendo
    pouco), e o prejuízo de FII só compensa prejuízo de FII (não entra na mesma conta das
    ações/opções). Mesma regra de mínimo R$10 pra dispensa de DARF."""
    por_mes = {}
    for v in vendas:
        if (v.classe or "acao").lower() != "fii":
            continue
        mes = (v.data_venda or "")[:7]
        if not mes:
            continue
        resultado = (v.valor_venda or 0) - (v.custo_total or 0) - (v.demais_custos or 0)
        por_mes[mes] = por_mes.get(mes, 0.0) + resultado

    MINIMO_DARF = 10
    aliquota = 0.20
    linhas = []
    prejuizo = -abs(prejuizo_inicial_fii) if prejuizo_inicial_fii else 0.0
    ir_pendente = 0.0
    for mes in sorted(por_mes):
        resultado_mes = por_mes[mes]
        base = resultado_mes + prejuizo
        ir_calculado = base * aliquota if base > 0 else 0
        disponivel = ir_calculado + ir_pendente
        devido = disponivel if disponivel >= MINIMO_DARF else 0
        linhas.append({
            "mes": mes, "resultado_mes": resultado_mes, "prejuizo_compensado": prejuizo,
            "base": base, "aliquota": aliquota, "ir_calculado": ir_calculado, "devido": devido,
        })
        prejuizo = 0.0 if base > 0 else base
        ir_pendente = 0.0 if devido > 0 else disponivel
    return linhas


def calcular_ir_opcoes(operacoes, vendas_acoes=None, prejuizo_inicial_comum=0.0, restituicoes=None):
    """Port exato do calcularIR() de templates/imposto_renda.html pro Python — precisa existir
    aqui também porque o relatório em PDF é montado no servidor. Qualquer mudança na
    fórmula de um lado (alíquota, mínimo de DARF, regra de compensação) tem que ser
    replicada no outro, senão a tela e o PDF passam a mostrar números diferentes.

    Combina, dentro do regime COMUM, o resultado de opções (sem exercidas) com o ganho
    tributável da venda de ações — por exercício de CALL, venda à vista normal
    (vendas_acoes) e excedente de restituição de capital (restituicoes) — mesma apuração
    mensal, mesmo prejuízo acumulado, mesmo mínimo de R$10 pra dispensa de DARF (correção
    pedida pelo Rafael em 2026-10: antes essas coisas eram apuradas em separado, o que está
    errado — a Receita soma tudo que é regime comum de renda variável no mesmo mês, só não
    deixa prejuízo de um 'mercado' vazar pro day trade ou vice-versa). Day trade continua
    só de opções — um exercício nunca é considerado day trade da ação em si. FII fica de
    fora completamente (regime próprio — ver calcular_ir_fii).

    prejuizo_inicial_comum: saldo de prejuízo (regime comum) vindo de ANTES do histórico
    lançado no app (ex.: saldo já declarado no IR do ano anterior) — entra como ponto de
    partida da compensação do primeiro mês com dado, só no regime comum (day trade não
    tem saldo anterior conhecido)."""
    vendas_acoes = vendas_acoes or []
    restituicoes = restituicoes or []
    fechadas = [o for o in operacoes if (o.status or "aberta") not in ("aberta", "exercida")]
    resultado_opcoes = {"comum": {}, "day": {}}
    for o in fechadas:
        fech = o.data_fechamento or o.data_vencimento
        mes = fech[:7] if fech else None
        if not mes:
            continue
        regime = "day" if (o.data_abertura and o.data_abertura == fech) else "comum"
        resultado_opcoes[regime][mes] = resultado_opcoes[regime].get(mes, 0) + (_resultado_opcao_para_ir(o) or 0)

    exercicio_por_mes = {l["mes"]: l for l in calcular_ir_acoes_exercicio(operacoes)}
    vista_por_mes = {l["mes"]: l for l in calcular_ir_vendas_acoes_vista(vendas_acoes)}
    restituicao_por_mes = {l["mes"]: l for l in calcular_ir_restituicao_capital(restituicoes)}

    MINIMO_DARF = 10
    linhas = []
    for regime, aliquota in (("comum", 0.15), ("day", 0.20)):
        meses = set(resultado_opcoes[regime])
        if regime == "comum":
            meses |= set(exercicio_por_mes) | set(vista_por_mes) | set(restituicao_por_mes)
        prejuizo = -abs(prejuizo_inicial_comum) if regime == "comum" and prejuizo_inicial_comum else 0.0
        ir_pendente = 0.0
        for mes in sorted(meses):
            resultado_opcoes_mes = resultado_opcoes[regime].get(mes, 0.0)
            ex = exercicio_por_mes.get(mes) if regime == "comum" else None
            vi = vista_por_mes.get(mes) if regime == "comum" else None
            re_ = restituicao_por_mes.get(mes) if regime == "comum" else None
            # exercício e restituição de capital nunca são isentos (sempre contribuem o
            # ganho, positivo ou negativo); venda à vista normal testa a isenção de
            # R$20mil de verdade — um ganho isento não entra na base (contribui 0), um
            # prejuízo sempre entra
            contrib_exercicio = ex["ganho"] if ex else 0.0
            contrib_vista = 0.0 if (vi and vi["isento"]) else (vi["ganho"] if vi else 0.0)
            contrib_restituicao = re_["ganho"] if re_ else 0.0
            resultado_mes = resultado_opcoes_mes + contrib_exercicio + contrib_vista + contrib_restituicao
            base = resultado_mes + prejuizo
            ir_calculado = base * aliquota if base > 0 else 0
            disponivel = ir_calculado + ir_pendente
            devido = disponivel if disponivel >= MINIMO_DARF else 0
            linhas.append({
                "regime": regime, "mes": mes,
                "resultado_opcoes_mes": resultado_opcoes_mes,
                "vendas_acoes_mes": ex["vendas"] if ex else 0.0,
                "ganho_acoes_mes": ex["ganho"] if ex else 0.0,
                "isento_acoes": ex["isento"] if ex else None,
                "vendas_vista_mes": vi["vendas"] if vi else 0.0,
                "ganho_vista_mes": vi["ganho"] if vi else 0.0,
                "isento_vista": vi["isento"] if vi else None,
                "vendas_restituicao_mes": re_["vendas"] if re_ else 0.0,
                "ganho_restituicao_mes": re_["ganho"] if re_ else 0.0,
                "resultado_mes": resultado_mes,
                "prejuizo_compensado": prejuizo, "base": base, "aliquota": aliquota,
                "ir_calculado": ir_calculado, "devido": devido,
            })
            prejuizo = 0.0 if base > 0 else base
            ir_pendente = 0.0 if devido > 0 else disponivel
    linhas.sort(key=lambda l: (l["mes"], l["regime"]))
    return linhas


def _fmt_moeda_pdf(v):
    neg = v < 0
    s = f"{abs(v):,.2f}".replace(",", "_").replace(".", ",").replace("_", ".")
    return ("-R$ " if neg else "R$ ") + s


def _fmt_data_pdf(d):
    if not d:
        return "—"
    try:
        return datetime.strptime(d, "%Y-%m-%d").strftime("%d/%m/%Y")
    except ValueError:
        return d


def _fmt_mes_pdf(m):
    nomes = ["Jan", "Fev", "Mar", "Abr", "Mai", "Jun", "Jul", "Ago", "Set", "Out", "Nov", "Dez"]
    ano, mes = m.split("-")
    return f"{nomes[int(mes) - 1]}/{ano}"


def gerar_pdf_relatorio_opcoes(carteira, ops, linhas_ir, darfs_pagos, vendas=None, linhas_fii=None):
    """darfs_pagos: {(mes, regime): DarfPagamento}. vendas/linhas_fii opcionais (vendas de
    ações/FII à vista, fora de opção). Devolve os bytes do PDF pronto."""
    vendas = vendas or []
    linhas_fii = linhas_fii or []
    from reportlab.lib import colors
    from reportlab.lib.enums import TA_LEFT
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import cm
    from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=A4, topMargin=1.4 * cm, bottomMargin=1.4 * cm,
                             leftMargin=1.2 * cm, rightMargin=1.2 * cm)
    styles = getSampleStyleSheet()
    titulo = ParagraphStyle("titulo", parent=styles["Heading1"], fontSize=15, spaceAfter=2)
    subtitulo = ParagraphStyle("subtitulo", parent=styles["Normal"], fontSize=9,
                                textColor=colors.HexColor("#5b6b7c"), spaceAfter=10)
    secao = ParagraphStyle("secao", parent=styles["Heading2"], fontSize=12, spaceBefore=16, spaceAfter=6)
    subsecao = ParagraphStyle("subsecao", parent=styles["Heading3"], fontSize=10,
                               spaceBefore=10, spaceAfter=4)
    nota = ParagraphStyle("nota", parent=styles["Normal"], fontSize=8,
                           textColor=colors.HexColor("#5b6b7c"), spaceBefore=14, alignment=TA_LEFT)

    story = [
        Paragraph("Relatório de Operações com Opções", titulo),
        Paragraph(f"Carteira: {carteira.nome} &nbsp;·&nbsp; Gerado em "
                  f"{datetime.now().strftime('%d/%m/%Y às %H:%M')}", subtitulo),
    ]

    estilo_tabela = TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1b2532")),
        ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
        ("FONTSIZE", (0, 0), (-1, -1), 7.3),
        ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#f2f4f7")]),
        ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#d7dee6")),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("TOPPADDING", (0, 0), (-1, -1), 3), ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
    ])

    def chave_data(o):
        return o.data_fechamento or o.data_vencimento or o.data_abertura or ""

    anos = sorted({chave_data(o)[:4] for o in ops if chave_data(o)}
                  | {l["mes"][:4] for l in linhas_ir}
                  | {(v.data_venda or "")[:4] for v in vendas if v.data_venda}
                  | {l["mes"][:4] for l in linhas_fii}) or [str(datetime.now().year)]

    for ano in anos:
        story.append(Paragraph(f"Ano-calendário {ano}", secao))
        ops_ano = [o for o in ops if chave_data(o).startswith(ano)]
        if ops_ano:
            dados = [["Ativo", "Tipo", "Operação", "Abertura", "Vencimento", "Fechamento",
                      "Status", "Qtd", "Prêmio", "Resultado"]]
            for o in ops_ano:
                resultado = _resultado_opcao(o)
                dados.append([
                    o.ativo, o.tipo, o.operacao.capitalize(), _fmt_data_pdf(o.data_abertura),
                    _fmt_data_pdf(o.data_vencimento), _fmt_data_pdf(o.data_fechamento),
                    (o.status or "aberta").capitalize(), f"{o.quantidade or 0:.0f}",
                    _fmt_moeda_pdf(o.premio or 0),
                    _fmt_moeda_pdf(resultado) if resultado is not None else "—",
                ])
            t = Table(dados, repeatRows=1,
                      colWidths=[1.6 * cm, 1.1 * cm, 1.5 * cm, 1.8 * cm, 1.8 * cm, 1.8 * cm,
                                 1.5 * cm, 1 * cm, 1.9 * cm, 1.9 * cm])
            t.setStyle(estilo_tabela)
            story.append(t)
        else:
            story.append(Paragraph("Nenhuma operação nesse ano.", styles["Normal"]))

        vendas_ano = [v for v in vendas if (v.data_venda or "").startswith(ano)]
        if vendas_ano:
            story.append(Paragraph("Vendas no mercado à vista (fora de opção)", subsecao))
            dados = [["Ativo", "Classe", "Data", "Venda", "Custo", "Demais custos", "Resultado"]]
            for v in vendas_ano:
                resultado_v = (v.valor_venda or 0) - (v.custo_total or 0) - (v.demais_custos or 0)
                dados.append([
                    v.ticker, "FII" if (v.classe or "").lower() == "fii" else "Ação",
                    _fmt_data_pdf(v.data_venda), _fmt_moeda_pdf(v.valor_venda or 0),
                    _fmt_moeda_pdf(v.custo_total or 0), _fmt_moeda_pdf(v.demais_custos or 0),
                    _fmt_moeda_pdf(resultado_v),
                ])
            tv = Table(dados, repeatRows=1,
                       colWidths=[2 * cm, 1.3 * cm, 1.8 * cm, 2.2 * cm, 2.2 * cm, 2.2 * cm, 2.2 * cm])
            tv.setStyle(estilo_tabela)
            story.append(tv)
            story.append(Spacer(1, 4))

        linhas_ano = [l for l in linhas_ir if l["mes"].startswith(ano)]
        if linhas_ano:
            story.append(Paragraph("Apuração mensal de Imposto de Renda (ações + opções)", subsecao))
            dados = [["Mês", "Regime", "Result. opções", "Result. ações (exercício)",
                      "Result. ações (à vista)", "Prejuízo comp.", "Base cálculo", "Alíquota",
                      "IR devido", "Pago?"]]
            for l in linhas_ano:
                pago = darfs_pagos.get((l["mes"], l["regime"]))
                if pago:
                    status_pago = "Sim — " + _fmt_data_pdf(pago.data_pagamento)
                elif l["devido"]:
                    status_pago = "Não"
                else:
                    status_pago = "—"
                # exercício de opção NUNCA é isento (isento_acoes sempre False desde a correção
                # de 2026-11) — só venda à vista normal pode ficar isenta de verdade
                col_acoes_ex = "—" if l["isento_acoes"] is None else _fmt_moeda_pdf(l["ganho_acoes_mes"])
                if l.get("isento_vista") is None:
                    col_acoes_vista = "—"
                elif l["isento_vista"]:
                    col_acoes_vista = f"{_fmt_moeda_pdf(l['ganho_vista_mes'])} (isento)"
                else:
                    col_acoes_vista = _fmt_moeda_pdf(l["ganho_vista_mes"])
                dados.append([
                    _fmt_mes_pdf(l["mes"]), "Comum" if l["regime"] == "comum" else "Day Trade",
                    _fmt_moeda_pdf(l["resultado_opcoes_mes"]), col_acoes_ex, col_acoes_vista,
                    _fmt_moeda_pdf(l["prejuizo_compensado"]),
                    _fmt_moeda_pdf(l["base"]), f"{l['aliquota'] * 100:.0f}%",
                    _fmt_moeda_pdf(l["devido"]) if l["devido"] else "—", status_pago,
                ])
            t2 = Table(dados, repeatRows=1,
                       colWidths=[1.3 * cm, 1.5 * cm, 1.7 * cm, 2 * cm, 1.9 * cm, 1.7 * cm,
                                  1.7 * cm, 1.2 * cm, 1.6 * cm, 2.3 * cm])
            t2.setStyle(estilo_tabela)
            story.append(t2)

        linhas_fii_ano = [l for l in linhas_fii if l["mes"].startswith(ano)]
        if linhas_fii_ano:
            story.append(Paragraph("Apuração mensal de Imposto de Renda (FII)", subsecao))
            dados = [["Mês", "Resultado do mês", "Prejuízo comp.", "Base cálculo",
                      "Alíquota", "IR devido", "Pago?"]]
            for l in linhas_fii_ano:
                pago = darfs_pagos.get((l["mes"], "fii"))
                if pago:
                    status_pago = "Sim — " + _fmt_data_pdf(pago.data_pagamento)
                elif l["devido"]:
                    status_pago = "Não"
                else:
                    status_pago = "—"
                dados.append([
                    _fmt_mes_pdf(l["mes"]), _fmt_moeda_pdf(l["resultado_mes"]),
                    _fmt_moeda_pdf(l["prejuizo_compensado"]), _fmt_moeda_pdf(l["base"]),
                    f"{l['aliquota'] * 100:.0f}%",
                    _fmt_moeda_pdf(l["devido"]) if l["devido"] else "—", status_pago,
                ])
            t3 = Table(dados, repeatRows=1,
                       colWidths=[1.6 * cm, 2.3 * cm, 2 * cm, 2.1 * cm, 1.6 * cm, 1.9 * cm, 2.7 * cm])
            t3.setStyle(estilo_tabela)
            story.append(t3)
        story.append(Spacer(1, 4))

    story.append(Paragraph(
        "Este relatório aplica alíquota de 15% no regime comum (ações + opções) e 20% em day "
        "trade, com compensação de prejuízo dentro do mesmo regime e dispensa de DARF abaixo de "
        "R$ 10,00 (valor acumulado para o mês seguinte). Quando uma CALL vendida é exercida, o "
        "prêmio é somado ao valor de venda da ação e apurado no mercado à vista — <b>dentro da "
        "mesma apuração mensal do regime comum que as opções</b> (uma perda abate a outra, o "
        "mesmo mínimo de R$10 vale pra soma dos dois) — mas <b>nunca fica isento</b> da isenção de "
        "R$20 mil/mês, mesmo vendendo pouco (IN RFB 1.585/2015, art. 59 §2º, IV): essa isenção vale "
        "só pra venda normal no mercado à vista (coluna 'à vista' acima), que fica isenta se as "
        "vendas do mês somarem até R$20 mil e o resultado for positivo — isenção que dispensa o "
        "imposto sobre um ganho, mas não apaga um prejuízo, que continua sendo compensável. Quando "
        "uma PUT vendida é exercida, o prêmio reduz o custo da ação comprada — não há imposto "
        "devido agora, só quando essa ação for vendida no futuro. <b>FII tem apuração totalmente "
        "separada</b>: sempre tributado a 20%, nunca tem a isenção de R$20 mil (Lei 11.196/2005, "
        "art. 3º, XIII), e o prejuízo de FII só compensa prejuízo de FII, nunca ação/opção. "
        "Documento de apoio ao controle pessoal, não é documento fiscal oficial: confirme os "
        "valores com um contador.",
        nota))

    doc.build(story)
    return buf.getvalue()


def _fmt_moeda_pdf_sinal(v, sinal):
    neg = v < 0
    s = f"{abs(v):,.2f}".replace(",", "_").replace(".", ",").replace("_", ".")
    return ("-" if neg else "") + sinal + " " + s


def gerar_pdf_relatorio_rentabilidade(carteira, data, ops=None):
    """Relatório anual de rentabilidade: evolução mensal (patrimônio, aportes, resgates,
    total recebido em proventos, resultado de opções, retorno do mês e acumulado) +
    melhor/pior mês + composição atual da carteira (com classe e gráfico de pizza)."""
    from reportlab.lib import colors
    from reportlab.lib.enums import TA_LEFT, TA_CENTER
    from reportlab.lib.pagesizes import A4, landscape
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import cm
    from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle
    from reportlab.graphics.shapes import Drawing
    from reportlab.graphics.charts.piecharts import Pie
    from reportlab.graphics.charts.legends import Legend

    moeda = carteira.moeda or "BRL"
    sinal = "R$" if moeda == "BRL" else "US$"
    fmt = lambda v: _fmt_moeda_pdf_sinal(v or 0, sinal)
    fmt_pct = lambda v: (f"{v * 100:+.2f}%" if v is not None else "—")

    buf = io.BytesIO()
    # paisagem (não retrato) — com Opções e Classe virando colunas novas, retrato não
    # deixava nem os títulos das colunas caberem sem quebrar (era exatamente a reclamação:
    # "Total em Rend. F" cortado, "Retorno mêsAcumulado" grudado)
    doc = SimpleDocTemplate(buf, pagesize=landscape(A4), topMargin=1.3 * cm, bottomMargin=1.3 * cm,
                             leftMargin=1.3 * cm, rightMargin=1.3 * cm)
    styles = getSampleStyleSheet()
    titulo = ParagraphStyle("titulo", parent=styles["Heading1"], fontSize=15, spaceAfter=2)
    subtitulo = ParagraphStyle("subtitulo", parent=styles["Normal"], fontSize=9,
                                textColor=colors.HexColor("#5b6b7c"), spaceAfter=10)
    secao = ParagraphStyle("secao", parent=styles["Heading2"], fontSize=12, spaceBefore=16, spaceAfter=6)
    destaque = ParagraphStyle("destaque", parent=styles["Normal"], fontSize=9.5, spaceAfter=10)
    nota = ParagraphStyle("nota", parent=styles["Normal"], fontSize=8,
                           textColor=colors.HexColor("#5b6b7c"), spaceBefore=14, alignment=TA_LEFT)
    # cabeçalho de tabela via Paragraph (não string pura) — é o que garante que um título
    # comprido QUEBRA linha dentro da coluna em vez de ser cortado ou grudar no vizinho
    estilo_cab = ParagraphStyle("cab", parent=styles["Normal"], fontSize=7.6, leading=9,
                                 textColor=colors.white, fontName="Helvetica-Bold", alignment=TA_CENTER)
    estilo_nome = ParagraphStyle("nomecel", parent=styles["Normal"], fontSize=7.3, leading=8.6)

    def cab(txt):
        return Paragraph(txt, estilo_cab)

    story = [
        Paragraph("Relatório de Rentabilidade", titulo),
        Paragraph(f"Carteira: {carteira.nome} &nbsp;·&nbsp; Gerado em "
                  f"{datetime.now().strftime('%d/%m/%Y às %H:%M')}", subtitulo),
    ]

    meses = data.get("meses") or {}
    if not meses:
        story.append(Paragraph("Nenhum lançamento registrado nessa carteira ainda.", styles["Normal"]))
        doc.build(story)
        return buf.getvalue()

    estilo_tabela = TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1b2532")),
        ("FONTSIZE", (0, 1), (-1, -1), 7.5),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#f2f4f7")]),
        ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#d7dee6")),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("TOPPADDING", (0, 0), (-1, -1), 3), ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
    ])

    chaves_ordenadas = sorted(meses.keys())
    chave_atual = next((k for k in reversed(chaves_ordenadas) if meses[k]["tem_dado"]), None)
    mes_atual = meses.get(chave_atual) if chave_atual else None

    # "Total recebido" junta dividendo de ação + rendimento de FII (que já vêm somados em
    # 'dividendos') + aluguel + JCP — o pedido foi "quanto eu recebi", não a quebra por
    # classe de provento, que já tem telas próprias pra isso dentro do app
    def total_recebido_mes(m):
        return (m.get("dividendos") or 0) + (m.get("aluguel") or 0) + (m.get("jcp") or 0)

    total_aportes = sum(m["aportes"] for m in meses.values())
    total_resgates = sum(m["resgates"] for m in meses.values())
    total_recebido = sum(total_recebido_mes(m) for m in meses.values())
    # fica de fora de 'total_recebido' de propósito — ver comentário em rent_compute()
    total_fii_infra = sum(m.get("rendimento_fii_infra", 0) for m in meses.values())

    # Resultado de opções por mês (fechamento) — mesma conta que já alimenta a apuração de
    # IR (calcular_ir_opcoes/_resultado_opcao_para_ir): exclui abertas e exercidas (o
    # prêmio de uma exercida já faz parte do resultado da AÇÃO, contar aqui de novo
    # duplicaria). É dinheiro de verdade entrando pela venda de opções, por isso entra
    # no relatório de rentabilidade também — não é só IR.
    opcoes_por_mes = {}
    for o in (ops or []):
        resultado = _resultado_opcao_para_ir(o)
        if resultado is None:
            continue
        fech = o.data_fechamento or o.data_vencimento
        mes_op = (fech or "")[:7]
        if not mes_op:
            continue
        opcoes_por_mes[mes_op] = opcoes_por_mes.get(mes_op, 0.0) + resultado
    total_opcoes = sum(opcoes_por_mes.values())

    story.append(Paragraph("Resumo geral", secao))
    dados_resumo = [[cab("Patrimônio atual"), cab("Retorno acumulado"), cab("Total aportado"),
                     cab("Total resgatado"), cab("Total recebido (dividendo + aluguel + JCP)"),
                     cab("Rend. FII Infra"), cab("Resultado em opções")]]
    dados_resumo.append([
        fmt(mes_atual["patrimonio"]) if mes_atual else "—",
        fmt_pct(mes_atual["acumulado"]) if mes_atual else "—",
        fmt(total_aportes), fmt(total_resgates), fmt(total_recebido), fmt(total_fii_infra),
        fmt(total_opcoes),
    ])
    t0 = Table(dados_resumo, colWidths=[3.7 * cm] * 7)
    t0.setStyle(estilo_tabela)
    story.append(t0)

    # Melhor e pior mês (por retorno mensal) — só entre os meses com dado de verdade
    meses_com_rent = [(k, m) for k, m in meses.items() if m["tem_dado"] and m["rent"] is not None]
    if meses_com_rent:
        melhor_k, melhor_m = max(meses_com_rent, key=lambda kv: kv[1]["rent"])
        pior_k, pior_m = min(meses_com_rent, key=lambda kv: kv[1]["rent"])
        story.append(Paragraph(
            f"<b>Melhor mês:</b> {_fmt_mes_pdf(melhor_k)} ({fmt_pct(melhor_m['rent'])}) &nbsp;&nbsp;·&nbsp;&nbsp; "
            f"<b>Pior mês:</b> {_fmt_mes_pdf(pior_k)} ({fmt_pct(pior_m['rent'])})", destaque))

    for ano in data.get("anos") or []:
        chaves_ano = [k for k in chaves_ordenadas if k.startswith(str(ano))]
        if not chaves_ano:
            continue
        story.append(Paragraph(f"Ano-calendário {ano}", secao))
        dados = [[cab("Mês"), cab("Patrimônio"), cab("Aportes"), cab("Resgates"),
                  cab("Total recebido"), cab("Rend. FII Infra"), cab("Opções"),
                  cab("Retorno mês"), cab("Acumulado")]]
        for k in chaves_ano:
            m = meses[k]
            dados.append([
                _fmt_mes_pdf(k), fmt(m["patrimonio"]), fmt(m["aportes"]), fmt(m["resgates"]),
                fmt(total_recebido_mes(m)), fmt(m.get("rendimento_fii_infra", 0)),
                fmt(opcoes_por_mes.get(k, 0.0)),
                fmt_pct(m["rent"]) if m["tem_dado"] else "—",
                fmt_pct(m["acumulado"]) if m["tem_dado"] else "—",
            ])
        t = Table(dados, repeatRows=1,
                   colWidths=[1.7 * cm, 2.7 * cm, 2.3 * cm, 2.3 * cm, 2.5 * cm, 2.3 * cm, 2.3 * cm,
                              2.2 * cm, 2.2 * cm])
        t.setStyle(estilo_tabela)
        story.append(t)
        story.append(Spacer(1, 4))

    if mes_atual:
        linhas_atuais = [l for l in mes_atual["linhas"] if l["mostrar"]]
        if linhas_atuais:
            classe_por_ativo = {a["id"]: (a.get("classe") or "—") for a in (data.get("ativos") or [])}
            story.append(Paragraph(f"Composição atual ({_fmt_mes_pdf(chave_atual)})", secao))

            # gráfico de pizza por classe — a mesma régua que a tela de Rebalanceamento usa
            # (Ações, FII, Tesouro Direto, Caixa, Renda Fixa...), só que resumida visualmente
            soma_por_classe = {}
            for l in linhas_atuais:
                classe = classe_por_ativo.get(l["ativo_id"], "—")
                soma_por_classe[classe] = soma_por_classe.get(classe, 0.0) + (l["final"] or 0)
            classes_ordenadas = sorted(soma_por_classe.items(), key=lambda kv: kv[1], reverse=True)
            total_patrimonio = sum(v for _, v in classes_ordenadas) or 1
            paleta = [colors.HexColor(c) for c in
                      ["#5b8def", "#2dd4bf", "#f5b754", "#f87171", "#c084fc", "#34d399",
                       "#22d3ee", "#eab308", "#94a3b8", "#fb7185"]]

            desenho = Drawing(480, 190)
            pizza = Pie()
            pizza.x, pizza.y = 15, 10
            pizza.width, pizza.height = 170, 170
            pizza.data = [v for _, v in classes_ordenadas]
            pizza.labels = [f"{v / total_patrimonio * 100:.0f}%" for _, v in classes_ordenadas]
            pizza.simpleLabels = 1
            pizza.sideLabels = 0
            for i in range(len(classes_ordenadas)):
                pizza.slices[i].fillColor = paleta[i % len(paleta)]
                pizza.slices[i].strokeColor = colors.white
                pizza.slices[i].strokeWidth = 1
            desenho.add(pizza)

            legenda = Legend()
            legenda.x, legenda.y = 215, 165
            legenda.dx, legenda.dy = 8, 8
            legenda.fontName = "Helvetica"
            legenda.fontSize = 8
            legenda.deltay = 13
            legenda.alignment = "right"
            legenda.colorNamePairs = [
                (paleta[i % len(paleta)], f"{nome} — {fmt(valor)} ({valor / total_patrimonio * 100:.1f}%)")
                for i, (nome, valor) in enumerate(classes_ordenadas)
            ]
            desenho.add(legenda)
            story.append(desenho)
            story.append(Spacer(1, 6))

            dados = [[cab("Ativo"), cab("Classe"), cab("Saldo"), cab("Peso"), cab("Retorno no mês")]]
            for l in sorted(linhas_atuais, key=lambda x: x["final"], reverse=True):
                dados.append([
                    Paragraph(l["nome"], estilo_nome),
                    classe_por_ativo.get(l["ativo_id"], "—"),
                    fmt(l["final"]), f"{l['peso'] * 100:.1f}%",
                    fmt_pct(l["rent"]),
                ])
            t3 = Table(dados, repeatRows=1, colWidths=[6 * cm, 3.5 * cm, 3.5 * cm, 2.5 * cm, 3.5 * cm])
            t3.setStyle(estilo_tabela)
            story.append(t3)

    story.append(Paragraph(
        "Retorno do mês = (Valor final + Resgates + Proventos) / (Saldo base + Aportes) − 1. "
        "O acumulado é a capitalização composta dos retornos mensais desde o primeiro lançamento "
        "da carteira. Resultado em opções = prêmio líquido das operações fechadas no mês (pó ou "
        "recompra) — opções exercidas entram no resultado da própria ação, não aqui, pra não "
        "contar o prêmio duas vezes. Documento de apoio ao controle pessoal, não é documento "
        "fiscal oficial.",
        nota))

    doc.build(story)
    return buf.getvalue()


@app.route("/api/carteira/<int:cid>/rent/relatorio.pdf")
@login_required
def api_rent_relatorio_pdf(cid):
    c = get_carteira_or_404(cid)
    require_owner(c)
    data = rent_compute(cid)
    ops = OpcaoOp.query.filter_by(carteira_id=cid).all()
    pdf_bytes = gerar_pdf_relatorio_rentabilidade(c, data, ops)
    nome_arquivo = f"rentabilidade_{c.nome}_{datetime.now().strftime('%Y%m%d')}.pdf" \
        .replace(" ", "_").replace("/", "-")
    return send_file(io.BytesIO(pdf_bytes), mimetype="application/pdf",
                      as_attachment=True, download_name=nome_arquivo)


@app.route("/api/carteira/<int:cid>/opcoes/relatorio.pdf")
@login_required
def api_opcoes_relatorio_pdf(cid):
    c = get_carteira_or_404(cid)
    require_owner(c)
    ops = OpcaoOp.query.filter_by(carteira_id=cid).order_by(OpcaoOp.data_abertura, OpcaoOp.id).all()
    vendas = VendaAtivo.query.filter_by(carteira_id=cid).order_by(VendaAtivo.data_venda, VendaAtivo.id).all()
    restituicoes = RestituicaoCapital.query.filter_by(carteira_id=cid).order_by(RestituicaoCapital.data).all()
    darfs_pagos = {(d.mes, d.regime): d for d in DarfPagamento.query.filter_by(carteira_id=cid).all()}
    linhas_ir = calcular_ir_opcoes(ops, vendas, c.prejuizo_inicial_ir or 0, restituicoes)
    linhas_fii = calcular_ir_fii(vendas, c.prejuizo_inicial_fii or 0)
    pdf_bytes = gerar_pdf_relatorio_opcoes(c, ops, linhas_ir, darfs_pagos, vendas, linhas_fii)
    nome_arquivo = f"opcoes_{c.nome}_{datetime.now().strftime('%Y%m%d')}.pdf" \
        .replace(" ", "_").replace("/", "-")
    return send_file(io.BytesIO(pdf_bytes), mimetype="application/pdf",
                      as_attachment=True, download_name=nome_arquivo)


@app.route("/api/carteira/<int:cid>/darfs", methods=["POST"])
@login_required
def api_darf_marcar(cid):
    """Marca (ou atualiza) uma DARF mês+regime como paga."""
    c = get_carteira_or_404(cid)
    require_owner(c)
    d = request.get_json(force=True) or {}
    mes = (d.get("mes") or "").strip()
    regime = d.get("regime")
    if not mes or regime not in ("comum", "day", "fii"):
        return jsonify({"erro": "informe mês e regime válidos"}), 400
    # mesmo risco de corrida do api_preco_teto_salvar: duas marcações quase simultâneas pro
    # mesmo (carteira_id, mes, regime) podem estourar o UniqueConstraint no commit.
    try:
        reg = DarfPagamento.query.filter_by(carteira_id=cid, mes=mes, regime=regime).first()
        if not reg:
            reg = DarfPagamento(carteira_id=cid, mes=mes, regime=regime)
            db.session.add(reg)
        reg.data_pagamento = d.get("data_pagamento") or datetime.now().strftime("%Y-%m-%d")
        reg.valor_pago = float(d.get("valor_pago") or 0)
        db.session.commit()
    except IntegrityError:
        db.session.rollback()
        reg = DarfPagamento.query.filter_by(carteira_id=cid, mes=mes, regime=regime).first()
        reg.data_pagamento = d.get("data_pagamento") or datetime.now().strftime("%Y-%m-%d")
        reg.valor_pago = float(d.get("valor_pago") or 0)
        db.session.commit()
    return jsonify({"ok": True, "id": reg.id})


@app.route("/api/darfs/<int:did>", methods=["DELETE"])
@login_required
def api_darf_desmarcar(did):
    reg = db.session.get(DarfPagamento, did)
    if not reg:
        abort(404)
    require_owner(db.session.get(Carteira, reg.carteira_id))
    db.session.delete(reg)
    db.session.commit()
    return jsonify({"ok": True})


def ultimo_dia_util(ano, mes):
    """Último dia útil (seg-sex) do mês — não desconta feriados nacionais, só fins de
    semana, então em meses com feriado no finalzinho o vencimento real pode ser 1 dia
    antes do calculado aqui."""
    if mes == 12:
        d = datetime(ano + 1, 1, 1) - timedelta(days=1)
    else:
        d = datetime(ano, mes + 1, 1) - timedelta(days=1)
    while d.weekday() >= 5:  # 5=sábado, 6=domingo
        d -= timedelta(days=1)
    return d.strftime("%Y-%m-%d")


def vencimento_darf(mes_apuracao):
    """DARF de renda variável vence no último dia útil do mês SEGUINTE ao da apuração
    (ex.: apuração de fevereiro vence no último dia útil de março)."""
    ano, mes = (int(x) for x in mes_apuracao.split("-"))
    mes += 1
    if mes > 12:
        mes = 1
        ano += 1
    return ultimo_dia_util(ano, mes)


def multa_mora_darf(valor, vencimento_iso, ate_iso):
    """Multa de mora: 0,33% por dia de atraso, limitada a 20% (art. 61 da Lei 9.430/96).
    Conta a partir do dia seguinte ao vencimento até a data de pagamento (ou hoje, se
    ainda não paga)."""
    venc = datetime.strptime(vencimento_iso, "%Y-%m-%d")
    ate = datetime.strptime(ate_iso, "%Y-%m-%d")
    dias = (ate - venc).days
    if dias <= 0:
        return 0, 0.0
    pct = min(dias * 0.33, 20.0)
    return dias, round(valor * pct / 100, 2)


_SELIC_CACHE = {}


def selic_acumulada(vencimento_iso, ate_iso):
    """Juros = Selic acumulada mês a mês, do mês seguinte ao do vencimento até o mês
    anterior ao do pagamento, mais 1% no mês do pagamento (padrão Receita Federal pra
    DARF em atraso). Busca a série mensal 4390 (Selic acumulada no mês) do Banco Central;
    se a API não responder, devolve None em vez de arriscar um número errado."""
    venc = datetime.strptime(vencimento_iso, "%Y-%m-%d")
    ate = datetime.strptime(ate_iso, "%Y-%m-%d")
    if ate <= venc:
        return 0.0
    meses_necessarios = []
    y, m = venc.year, venc.month
    m += 1
    if m > 12:
        m = 1
        y += 1
    while (y, m) < (ate.year, ate.month):
        meses_necessarios.append((y, m))
        m += 1
        if m > 12:
            m = 1
            y += 1
    total_pct = 1.0  # 1% no mês do pagamento, sempre
    if meses_necessarios:
        ini = datetime(meses_necessarios[0][0], meses_necessarios[0][1], 1)
        fim_ano, fim_mes = meses_necessarios[-1]
        if fim_mes == 12:
            fim = datetime(fim_ano, 12, 31)
        else:
            fim = datetime(fim_ano, fim_mes + 1, 1) - timedelta(days=1)
        cache_key = (ini.strftime("%Y-%m"), fim.strftime("%Y-%m"))
        if cache_key in _SELIC_CACHE:
            dados = _SELIC_CACHE[cache_key]
        else:
            try:
                url = (
                    "https://api.bcb.gov.br/dados/serie/bcdata.sgs.4390/dados"
                    f"?formato=json&dataInicial={ini.strftime('%d/%m/%Y')}"
                    f"&dataFinal={fim.strftime('%d/%m/%Y')}"
                )
                r = requests.get(url, timeout=6)
                r.raise_for_status()
                dados = r.json()
                _SELIC_CACHE[cache_key] = dados
            except Exception:
                return None
        por_mes = {}
        for item in dados:
            dt = datetime.strptime(item["data"], "%d/%m/%Y")
            por_mes[(dt.year, dt.month)] = float(item["valor"])
        for chave in meses_necessarios:
            if chave not in por_mes:
                return None
            total_pct += por_mes[chave]
    return round(total_pct, 4)


@app.route("/api/darf/encargos")
@login_required
def api_darf_encargos():
    """Calcula multa de mora + juros Selic de uma DARF em atraso (ou simulação até hoje,
    se ainda não paga). Código do DARF pra renda variável de pessoa física (ações,
    opções e FII) é sempre o 6015."""
    try:
        valor = float(request.args.get("valor") or 0)
        vencimento = request.args.get("vencimento")
        ate = request.args.get("ate") or datetime.now().strftime("%Y-%m-%d")
        datetime.strptime(vencimento, "%Y-%m-%d")
        datetime.strptime(ate, "%Y-%m-%d")
    except (TypeError, ValueError):
        return jsonify({"erro": "parâmetros inválidos"}), 400
    dias_atraso, multa = multa_mora_darf(valor, vencimento, ate)
    if dias_atraso <= 0:
        juros_pct, juros = 0.0, 0.0
    else:
        juros_pct = selic_acumulada(vencimento, ate)
        juros = round(valor * juros_pct / 100, 2) if juros_pct is not None else None
    total = round(valor + multa + juros, 2) if juros is not None else None
    return jsonify({
        "codigo": "6015",
        "dias_atraso": dias_atraso,
        "multa_pct": round(min(dias_atraso * 0.33, 20.0), 2) if dias_atraso > 0 else 0,
        "multa_valor": multa,
        "juros_pct": juros_pct,
        "juros_valor": juros,
        "total": total,
    })


# --------------------------------------------------------------------------- #
# Preço Teto (Bazin, Barsi, e outros métodos que vierem depois)
# --------------------------------------------------------------------------- #

METODOS_TETO = {"bazin", "barsi", "fluxo_descontado", "cresc5", "graham", "patrimonial", "ipca_fii"}


@app.route("/numero-magico")
@login_required
def numero_magico():
    return render_template("numero_magico.html", usuario=current_user.nome)


@app.route("/api/carteira/<int:cid>/numero-magico")
@login_required
def api_numero_magico(cid):
    """Lista só os ativos classificados como FII/FII Infra — o 'número mágico' (quantas
    cotas precisa ter pro dividendo pagar uma cota nova sozinho) só faz sentido pra eles."""
    c = get_carteira_or_404(cid)
    require_owner(c)
    assets = (Asset.query.filter_by(carteira_id=cid)
              .filter(Asset.classe.ilike("%fii%"))
              .order_by(Asset.ordem, Asset.id).all())
    ativos_out = [{
        "id": a.id, "ticker": a.ticker, "classe": a.classe or "",
        "preco": a.preco or 0, "num_acoes": a.num_acoes or 0,
    } for a in assets]
    return jsonify({
        "ativos": ativos_out,
        "carteira": {"id": c.id, "nome": c.nome, "moeda": c.moeda or "BRL"},
    })


@app.route("/yield-on-cost")
@login_required
def yield_on_cost():
    return render_template("yield_on_cost.html", usuario=current_user.nome)


def _valor_investido_por_aportes(movs):
    """Estima o valor investido (custo) de um ativo que já não existe mais no Rebalanceamento
    (posição zerada/vendida por completo lá, ou nunca cadastrada), somando aporte − resgate
    mês a mês dentro do histórico de Rentabilidade — é o dinheiro líquido que entrou no
    ativo. A soma reinicia toda vez que a posição é encerrada DE VERDADE (valor_final == 0 —
    não None, que só significa "mês ainda não fechado", igual já é tratado em rent_compute()):
    sem isso, um ativo vendido e comprado de novo depois somaria os dois ciclos juntos, como
    se o custo da compra antiga ainda valesse pra essa nova. No mês em que a posição é
    encerrada (valor_final == 0), o valor é "congelado" no que estava investido ANTES desse
    fechamento (o aporte/resgate desse mesmo mês não entra na soma — ele só está liquidando,
    não é mais posição) — se somássemos a resgate que zera tudo, o resultado seria sempre 0,
    perdendo justamente o dado que queremos: o custo histórico pra calcular o yield-on-cost
    de um ativo que não existe mais na carteira hoje."""
    corrente = 0.0
    congelado = 0.0
    for mv in sorted(movs, key=lambda m: (m.ano, m.mes)):
        if mv.valor_final is not None and mv.valor_final <= 0:
            if corrente > 0:
                congelado = corrente
            corrente = 0.0
            continue
        corrente += (mv.aporte or 0) - (mv.resgate or 0)
    return corrente if corrente > 0 else congelado


@app.route("/api/carteira/<int:cid>/yield-on-cost")
@login_required
def api_yield_on_cost(cid):
    """Yield on Cost = dividendo/provento acumulado ÷ valor investido (custo), não o valor
    de mercado atual. A fonte do histórico de proventos é o módulo Rentabilidade (RentAtivo/
    RentMov — é onde o usuário já lança provento por mês, mês a mês). O valor investido tenta
    primeiro o Rebalanceamento (Asset.num_acoes × Asset.preco_medio, casando os dois pelo
    nome/ticker — tabelas independentes, sem FK entre elas), que é o número mais preciso
    enquanto a posição está ativa; quando o ativo já foi vendido por completo (ou nunca foi
    cadastrado lá), cai pro cálculo por aporte − resgate (_valor_investido_por_aportes) —
    sem isso esses ativos ficavam com yield null pra sempre, mesmo tendo histórico de
    provento completo."""
    c = get_carteira_or_404(cid)
    require_owner(c)
    hoje = datetime.now()
    ano_atual = hoje.year
    chave_atual = hoje.year * 12 + hoje.month
    limite_24m = chave_atual - 23   # janela de 24 meses contando o mês atual como o 1º
    limite_12m = chave_atual - 11

    ativos = (RentAtivo.query.filter_by(carteira_id=cid)
              .options(db.joinedload(RentAtivo.movs)).all())
    assets_por_nome = {a.ticker.strip().upper(): a
                        for a in Asset.query.filter_by(carteira_id=cid).all()}

    def pct(valor, base):
        return (valor / base * 100) if base else None

    linhas = []
    tot = {"investido": 0.0, "total": 0.0, "m24": 0.0, "m12": 0.0, "ano": 0.0}
    for ra in ativos:
        if (ra.classe or "").strip().lower() == "caixa" or ra.is_caixa:
            continue
        total = m24 = m12 = ano = 0.0
        for mv in ra.movs:
            p = mv.proventos or 0
            if not p:
                continue
            chave = mv.ano * 12 + mv.mes
            total += p
            if chave >= limite_24m:
                m24 += p
            if chave >= limite_12m:
                m12 += p
            if mv.ano == ano_atual:
                ano += p
        if total == 0 and m24 == 0 and m12 == 0 and ano == 0:
            continue  # ativo sem nenhum provento lançado — não soma nada ao relatório
        asset = assets_por_nome.get(ra.nome.strip().upper())
        if asset and (asset.num_acoes or 0) > 0 and (asset.preco_medio or 0) > 0:
            investido = (asset.num_acoes or 0) * (asset.preco_medio or 0)
        else:
            investido = _valor_investido_por_aportes(ra.movs)
        # DY de mercado = o dividend yield atual do ativo (cotação de hoje), já calculado e
        # cacheado pelo Rebalanceamento — só existe enquanto o ativo ainda está lá cadastrado
        # e com cotação buscada; serve de referência pra comparar com o yield-on-cost (que é
        # sobre o preço pago, não o de mercado), então fica None pra ativo já vendido/sem
        # cotação, sem tentar estimar nada. Usa updated_at (preenchido só quando a cotação é
        # buscada de verdade) em vez de "asset.dy" pra decidir se tem dado — um DY real de 0%
        # é diferente de "nunca buscou cotação", mas "if asset.dy" tratava os dois como igual.
        dy_mercado = asset.dy if (asset and asset.updated_at) else None
        linhas.append({
            "nome": ra.nome, "classe": ra.classe or "", "investido": investido,
            "total": total, "m24": m24, "m12": m12, "ano": ano,
            "yield_total": pct(total, investido), "yield_24m": pct(m24, investido),
            "yield_12m": pct(m12, investido), "yield_ano": pct(ano, investido),
            "dy_mercado": dy_mercado,
        })
        tot["investido"] += investido
        tot["total"] += total
        tot["m24"] += m24
        tot["m12"] += m12
        tot["ano"] += ano

    # DY de mercado médio da carteira, ponderado pelo valor investido de cada ativo — só entra
    # na ponderação quem tem os dois números (investido > 0 e dy de mercado conhecido), senão um
    # ativo sem cotação puxaria a média pra baixo sem motivo
    base_dy = sum(l["investido"] for l in linhas if l["dy_mercado"] is not None and l["investido"] > 0)
    dy_mercado_medio = (sum(l["investido"] * l["dy_mercado"] for l in linhas
                            if l["dy_mercado"] is not None and l["investido"] > 0) / base_dy) \
        if base_dy else None

    return jsonify({
        "linhas": linhas,
        "totais": {
            **tot,
            "yield_total": pct(tot["total"], tot["investido"]),
            "yield_24m": pct(tot["m24"], tot["investido"]),
            "yield_12m": pct(tot["m12"], tot["investido"]),
            "yield_ano": pct(tot["ano"], tot["investido"]),
            "dy_mercado": dy_mercado_medio,
        },
        "ano_atual": ano_atual,
        "carteira": {"id": c.id, "nome": c.nome, "dono": c.dono.nome, "moeda": c.moeda or "BRL"},
        "editavel": c.user_id == current_user.id,
    })


@app.route("/preco-teto")
@login_required
def preco_teto():
    return render_template("preco_teto.html", usuario=current_user.nome)


@app.route("/matriz")
@login_required
def matriz():
    """Matriz qualidade × preço (ações, por enquanto) — reaproveita os mesmos dados da
    aba Preço Teto (/api/carteira/<cid>/preco-teto), sem endpoint novo nenhum: eixo
    'preço' usa a mesma distância do melhor teto já calculada lá, eixo 'qualidade' é um
    score novo (ROE + crescimento de lucro + consistência de dividendos), tudo calculado
    no próprio JavaScript da página, igual o resto do Preço Teto já faz."""
    return render_template("matriz.html", usuario=current_user.nome)


@app.route("/backtest")
@login_required
def backtest():
    return render_template("backtest.html", usuario=current_user.nome)


# Buscar histórico de vários ativos (Yahoo Finance) + rodar 10 janelas de simulação, tudo numa
# única requisição síncrona, passava fácil dos ~30s de teto do worker da Render gratuita e
# a Render devolvia a própria página de erro HTML no meio do JSON (quebrando o fetch do
# navegador) — exatamente o mesmo problema (e a mesma solução) do "Atualizar cotações" do
# Rebalanceamento: o POST só anota "comece a simular" e devolve na hora; quem calcula de
# verdade é uma thread em segundo plano, e o navegador acompanha via polling.
_BACKTEST_LOCK = threading.Lock()
_BACKTEST_JOBS = {}  # job_id -> {"rodando","resultado","erro","criado_em"}


def _rodar_backtest_em_background(job_id, ativos, fundo_di_peso):
    with app.app_context():
        try:
            resultado = simular_backtest(ativos, fundo_di_peso)
            with _BACKTEST_LOCK:
                _BACKTEST_JOBS[job_id].update(rodando=False, resultado=resultado, erro=None)
        except Exception as e:  # noqa: BLE001
            with _BACKTEST_LOCK:
                _BACKTEST_JOBS[job_id].update(rodando=False, resultado=None, erro=str(e))


@app.route("/api/backtest/simular", methods=["POST"])
@login_required
def api_backtest_simular():
    """Dispara a simulação em segundo plano e devolve na hora um job_id — o resultado de
    verdade vem depois, via polling em /api/backtest/status/<job_id>. Não depende de
    nenhuma carteira real — é só uma lista de tickers digitada na hora, por isso não tem
    carteira_id nem checagem de dono."""
    data = request.get_json(force=True)
    ativos_in = data.get("ativos") or []
    try:
        fundo_di_peso = float(data.get("fundo_di_peso") or 0)
    except (TypeError, ValueError):
        fundo_di_peso = 0
    # negativo aqui "disfarça" a validação de soma ~100% logo abaixo — compensaria o peso
    # dos ativos e passaria como se a soma batesse 100%, só que com um "fundo DI" negativo
    # sem sentido físico nenhum entrando na simulação
    if fundo_di_peso < 0:
        fundo_di_peso = 0

    ativos = []
    for a in ativos_in:
        ticker = (a.get("ticker") or "").strip().upper()
        if not ticker:
            continue
        try:
            peso = float(a.get("peso") or 0)
        except (TypeError, ValueError):
            peso = 0
        if peso <= 0:
            continue
        ativos.append({"ticker": ticker, "classe": a.get("classe") or "", "peso": peso})

    soma_pesos = sum(a["peso"] for a in ativos) + fundo_di_peso
    if not ativos and fundo_di_peso <= 0:
        return jsonify({"erro": "adicione pelo menos um ativo (ou o Fundo DI) com peso"}), 400
    if abs(soma_pesos - 100) > 0.5:
        return jsonify({"erro": f"os pesos somam {soma_pesos:.1f}%, mas precisam somar 100%"}), 400

    job_id = uuid.uuid4().hex
    agora = time.time()
    with _BACKTEST_LOCK:
        # limpa jobs de mais de 1h — não tem usuário nenhum ainda olhando esse resultado
        for jid in [j for j, v in _BACKTEST_JOBS.items() if agora - v["criado_em"] > 3600]:
            del _BACKTEST_JOBS[jid]
        _BACKTEST_JOBS[job_id] = {"rodando": True, "resultado": None, "erro": None, "criado_em": agora}
    threading.Thread(target=_rodar_backtest_em_background,
                      args=(job_id, ativos, fundo_di_peso), daemon=True).start()
    return jsonify({"job_id": job_id})


@app.route("/api/backtest/status/<job_id>")
@login_required
def api_backtest_status(job_id):
    job = _BACKTEST_JOBS.get(job_id)
    if not job:
        return jsonify({"erro": "simulação não encontrada (expirou ou o processo reiniciou)"}), 404
    return jsonify({"rodando": job["rodando"], "resultado": job["resultado"], "erro": job["erro"]})


@app.route("/api/carteira/<int:cid>/preco-teto")
@login_required
def api_preco_teto(cid):
    c = get_carteira_or_404(cid)
    require_owner(c)
    # Renda Fixa (e tudo que caiu nessa classe na migração: Caixa/Tesouro Direto/Fundo de
    # Investimento) não tem nenhum método de preço teto que faça sentido — nem aparece
    # como "oculto", simplesmente nunca entra na lista dessa aba.
    assets = (Asset.query.filter_by(carteira_id=cid)
              .filter(db.func.lower(Asset.classe) != "renda fixa")
              .order_by(Asset.ordem, Asset.id).all())
    asset_ids = [a.id for a in assets]
    premissas = PrecoTetoPremissa.query.filter(PrecoTetoPremissa.asset_id.in_(asset_ids)).all() \
        if asset_ids else []
    por_asset = {}
    atualizado_por_asset = {}
    for p in premissas:
        try:
            dados = json.loads(p.dados_json or "{}")
        except (TypeError, ValueError):
            dados = {}
        por_asset.setdefault(p.asset_id, {})[p.metodo] = dados
        if p.atualizado_em:
            atualizado_por_asset.setdefault(p.asset_id, {})[p.metodo] = p.atualizado_em.isoformat()
    ativos_out = [{
        "id": a.id, "ticker": a.ticker, "classe": a.classe or "", "segmento": a.segmento or "",
        "preco": a.preco or 0, "num_acoes": a.num_acoes or 0, "premissas": por_asset.get(a.id, {}),
        "premissas_atualizado_em": atualizado_por_asset.get(a.id, {}),
        "oculto": bool(a.oculto_preco_teto),
    } for a in assets]
    return jsonify({
        "ativos": ativos_out,
        "carteira": {"id": c.id, "nome": c.nome, "dono": c.dono.nome, "moeda": c.moeda or "BRL"},
        "editavel": c.user_id == current_user.id,
    })


@app.route("/api/carteira/<int:cid>/preco-teto/limpar", methods=["POST"])
@login_required
def api_preco_teto_limpar(cid):
    """'Limpar tabela': oculta TODOS os ativos da lista de preço teto numa vez (não apaga
    nada — os ativos continuam existindo no Rebalanceamento e dá pra reexibir um por um)."""
    c = get_carteira_or_404(cid)
    require_owner(c)
    Asset.query.filter_by(carteira_id=cid).update({"oculto_preco_teto": 1})
    db.session.commit()
    return jsonify({"ok": True})


@app.route("/api/preco-teto", methods=["POST"])
@login_required
def api_preco_teto_salvar():
    d = request.get_json(force=True) or {}
    asset_id = d.get("asset_id")
    metodo = d.get("metodo")
    a = db.session.get(Asset, int(asset_id) if asset_id else 0)
    if not a:
        abort(404)
    require_owner(a.carteira)
    if metodo not in METODOS_TETO:
        return jsonify({"erro": "método inválido"}), 400
    dados = d.get("dados") or {}
    if not isinstance(dados, dict):
        return jsonify({"erro": "dados inválidos"}), 400
    # duas abas/requisições salvando a MESMA premissa (asset_id, metodo) quase ao mesmo tempo
    # podem passar pelo .first() (sem achar nada) antes de qualquer uma commitar — a segunda
    # tentativa de INSERT esbarra no UniqueConstraint(asset_id, metodo) e estoura IntegrityError
    # (mesmo padrão de bug já visto em garantir_historico_indices); re-tenta como UPDATE.
    try:
        premissa = PrecoTetoPremissa.query.filter_by(asset_id=a.id, metodo=metodo).first()
        if not premissa:
            premissa = PrecoTetoPremissa(asset_id=a.id, metodo=metodo)
            db.session.add(premissa)
        premissa.dados_json = json.dumps({k: float(v or 0) for k, v in dados.items()})
        premissa.atualizado_em = datetime.utcnow()
        db.session.commit()
    except IntegrityError:
        db.session.rollback()
        premissa = PrecoTetoPremissa.query.filter_by(asset_id=a.id, metodo=metodo).first()
        premissa.dados_json = json.dumps({k: float(v or 0) for k, v in dados.items()})
        premissa.atualizado_em = datetime.utcnow()
        db.session.commit()
    return jsonify({"ok": True, "id": premissa.id, "atualizado_em": premissa.atualizado_em.isoformat()})


@app.route("/api/investidor10/<ticker>")
@login_required
def api_investidor10(ticker):
    """Busca dados do Investidor10 pra preencher as premissas de preço teto na hora
    (botão 'Buscar dados' da aba) — não salva nada sozinho, só devolve pro front."""
    return jsonify(fetch_investidor10(ticker))


@app.route("/api/investidor10-historico/<ticker>")
@login_required
def api_investidor10_historico(ticker):
    """Histórico de 5 anos (crescimento de lucro e ROE, consistência de dividendos)
    pro método 'Crescimento Histórico' da aba Preço Teto."""
    return jsonify(fetch_investidor10_historico(ticker))


@app.route("/api/fluxo-descontado/macro")
@login_required
def api_fluxo_descontado_macro():
    """Juro título (Tesouro IPCA+ mais longo, Tesouro Transparente) + IPCA esperado (Focus,
    Banco Central) pro método Fluxo Descontado — os dois únicos campos que não vêm do
    Investidor10 e antes tinham que ser digitados de cabeça. É o mesmo dado pra qualquer
    ativo/usuário (cacheado 12h), então não depende de ticker."""
    juro = fetch_juro_titulo_longo()
    ipca = fetch_ipca_focus()
    return jsonify({
        "juro_titulo": juro["juro_titulo"], "juro_titulo_vencimento": juro["vencimento"],
        "juro_titulo_data": juro["data"],
        "ipca_estimado": ipca["ipca_estimado"], "ipca_data": ipca["data"],
        "erro": juro["erro"] or ipca["erro"],
    })


@app.route("/api/preco-teto/macro-fii")
@login_required
def api_preco_teto_macro_fii():
    """Taxa real (NTN-B / Tesouro IPCA+ de vencimento mais curto) + IPCA realizado de 12 meses
    pro método de Preço Teto 'IPCA+ (FII)'. 'anos' já vem calculado (vencimento do título menos
    o ano atual) pra preencher a premissa de prazo direto, sem o usuário ter que fazer conta."""
    juro = fetch_juro_titulo_curto()
    ipca = fetch_ipca_12m_realizado()
    anos = None
    if juro["vencimento"]:
        anos = max(1, int(juro["vencimento"]) - datetime.now().year)
    return jsonify({
        "taxa_real": juro["juro_titulo"], "vencimento": juro["vencimento"],
        "vencimento_data": juro["data"], "anos": anos,
        "ipca_12m": ipca["ipca_12m"], "ipca_12m_data": ipca["data"],
        "erro": juro["erro"] or ipca["erro"],
    })


def ensure_schema():
    """Adiciona colunas novas em tabelas já existentes (SQLite e PostgreSQL).

    Cada tabela só é inspecionada uma vez (has_table + get_columns ficam em cache local) —
    antes cada chamada de add() ia de novo ao banco, e num Postgres remoto (Neon) cada ida a
    mais é um round-trip de rede que soma no tempo de boot do processo."""
    from sqlalchemy import inspect, text
    insp = inspect(db.engine)
    cache_cols = {}

    def colunas_de(tabela):
        if tabela not in cache_cols:
            cache_cols[tabela] = ([c["name"] for c in insp.get_columns(tabela)]
                                   if insp.has_table(tabela) else None)
        return cache_cols[tabela]

    def add(tabela, coluna, ddl):
        cols = colunas_de(tabela)
        if cols is not None and coluna not in cols:
            db.session.execute(text(f"ALTER TABLE {tabela} ADD COLUMN {ddl}"))
            db.session.commit()
            cols.append(coluna)

    add("carteira", "renda_ref", "renda_ref FLOAT DEFAULT 3457")
    add("carteira", "renda_ref_json", "renda_ref_json TEXT")
    add("carteira", "salario_minimo", "salario_minimo FLOAT DEFAULT 0")
    add("carteira", "salario_minimo_json", "salario_minimo_json TEXT")
    add("carteira", "anos_json", "anos_json TEXT")
    add("carteira", "moeda", "moeda VARCHAR(3) DEFAULT 'BRL'")
    add("rent_ativo", "is_caixa", "is_caixa INTEGER DEFAULT 0")
    add("rent_ativo", "classe", "classe VARCHAR(30) DEFAULT ''")
    add("rent_ativo", "inicio_ano", "inicio_ano INTEGER")
    add("rent_ativo", "inicio_mes", "inicio_mes INTEGER")
    add("asset", "oculto_preco_teto", "oculto_preco_teto INTEGER DEFAULT 0")
    add("opcao_op", "preco_medio", "preco_medio FLOAT DEFAULT 0")
    add("opcao_op", "custo_exercicio", "custo_exercicio FLOAT DEFAULT 0")
    add("opcao_op", "operacao", "operacao VARCHAR(6) DEFAULT 'venda'")
    add("preco_teto_premissa", "atualizado_em", "atualizado_em TIMESTAMP")
    add("carteira", "prejuizo_inicial_ir", "prejuizo_inicial_ir FLOAT DEFAULT 0")
    add("carteira", "prejuizo_inicial_fii", "prejuizo_inicial_fii FLOAT DEFAULT 0")
    add("rent_mov", "aluguel", "aluguel FLOAT DEFAULT 0")
    add("rent_mov", "jcp", "jcp FLOAT DEFAULT 0")
    add("rent_mov", "rendimento_fii", "rendimento_fii FLOAT DEFAULT 0")
    add("rent_mov", "rendimento_fii_infra", "rendimento_fii_infra FLOAT DEFAULT 0")
    cols = colunas_de("rent_ativo")
    if cols is not None:
        if "classe" in cols and "is_caixa" in cols:
            db.session.execute(text(
                "UPDATE rent_ativo SET classe='Caixa' WHERE is_caixa=1 "
                "AND (classe IS NULL OR classe='')"))
            db.session.commit()
    # "Copiar da Rentabilidade" (Rebalanceamento) copiava a classe sem traduzir o
    # vocabulário — Rentabilidade usa "Ações" (plural) e tem "Tesouro Direto"/"Fundo de
    # Investimento"/"Caixa", que não existem nas opções do Rebalanceamento. O ativo ficava
    # com uma classe "fantasma", fora do padrão (foi o que o Rafael percebeu: via "Ações"
    # na tabela, mas o filtro só tinha "Ação"). O código novo já traduz (ver
    # traduzirClasseRent em index.html); isto aqui conserta o que já tinha sido copiado
    # errado antes dessa correção existir.
    if colunas_de("asset") is not None:
        db.session.execute(text("UPDATE asset SET classe='Ação' WHERE classe='Ações'"))
        db.session.execute(text(
            "UPDATE asset SET classe='Renda Fixa' "
            "WHERE classe IN ('Caixa', 'Tesouro Direto', 'Fundo de Investimento')"))
        db.session.commit()


with app.app_context():
    db.create_all()
    ensure_schema()

# baixa os dados "macro" do Fluxo Descontado em background assim que o processo sobe — o
# arquivo do Tesouro Transparente é grande (~15MB) e demora uns 20s pra baixar; pré-aquecendo
# o cache no boot, quem clicar em "buscar" na prática nunca sente essa espera (a não ser que
# clique nos primeiros segundos de vida do processo, antes da thread terminar)
threading.Thread(target=lambda: (fetch_ipca_focus(), fetch_juro_titulo_longo(),
                                  fetch_juro_titulo_curto(), fetch_ipca_12m_realizado()),
                  daemon=True).start()


if __name__ == "__main__":
    print("\n  Carteira de Investimentos:  http://127.0.0.1:5001\n")
    app.run(host="0.0.0.0", port=5001, debug=False)
