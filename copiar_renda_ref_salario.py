"""Script de manutenção, uso único: copia os valores de Renda de Referência (IBGE) e
Salário Mínimo por ano que o Rafael Nardi já cadastrou na carteira dele para as carteiras
de TODOS os outros usuários — só nos anos em que cada carteira já tem lançamento real
(RentMov), sem inventar histórico que ela não tenha. Também garante que o ano 2027 esteja
disponível (anos_json) em toda carteira do sistema, sem lançar nenhum dado nele.

Esses dois valores são números públicos (IBGE/governo), iguais pra todo mundo num mesmo
ano — não são dado pessoal de ninguém, por isso faz sentido copiar/sobrescrever.

Dry-run por padrão (só mostra o que mudaria); rodar com --aplicar pra gravar de verdade.
"""
import sys
import json

sys.path.insert(0, ".")
from app import app, db, User, Carteira, RentAtivo, RentMov  # noqa: E402

NOME_ORIGEM_PARCIAL = "nardi"  # busca case-insensitive no nome do usuário
ANO_NOVO = 2027
APLICAR = "--aplicar" in sys.argv

with app.app_context():
    candidatos_origem = User.query.filter(User.nome.ilike(f"%{NOME_ORIGEM_PARCIAL}%")).all()
    if len(candidatos_origem) != 1:
        print(f"Esperava encontrar exatamente 1 usuário com '{NOME_ORIGEM_PARCIAL}' no nome, "
              f"encontrei {len(candidatos_origem)}:")
        for u in candidatos_origem:
            print(" -", u.id, repr(u.nome))
        print("Ajuste NOME_ORIGEM_PARCIAL no script e rode de novo.")
        sys.exit(1)
    origem_user = candidatos_origem[0]

    carteiras_origem = [c for c in origem_user.carteiras
                         if c.renda_ref_json or c.salario_minimo_json]
    if not carteiras_origem:
        print(f"Usuário '{origem_user.nome}' não tem nenhuma carteira com "
              f"renda_ref_json/salario_minimo_json preenchido.")
        sys.exit(1)
    origem = max(carteiras_origem,
                 key=lambda c: len(c.renda_ref_json or "") + len(c.salario_minimo_json or ""))
    print(f"Carteira de origem: #{origem.id} '{origem.nome}' (usuário '{origem_user.nome}')")

    renda_ref_origem = json.loads(origem.renda_ref_json) if origem.renda_ref_json else {}
    sm_origem = json.loads(origem.salario_minimo_json) if origem.salario_minimo_json else {}
    print(f"  renda_ref por ano: {renda_ref_origem}")
    print(f"  salario_minimo por ano: {sm_origem}")
    print(f"  legado renda_ref={origem.renda_ref}  legado salario_minimo={origem.salario_minimo}")

    todas_carteiras = Carteira.query.all()
    alvo = [c for c in todas_carteiras if c.user_id != origem_user.id]
    print(f"\n{len(alvo)} carteira(s) de outros usuários encontradas.\n")

    total_valores_renda = 0
    total_valores_sm = 0
    total_anos_novo_ano = 0

    for c in alvo:
        # anos com RentMov real nessa carteira — nunca inventa histórico que ela não tenha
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
                print(f"  carteira #{c.id} ({c.dono.nome} / {c.nome}): "
                      f"renda_ref[{ano}] {renda_ref_atual.get(ano)} -> {renda_ref_origem[ano]}")
                renda_ref_atual[ano] = renda_ref_origem[ano]
                total_valores_renda += 1
                mudou = True
            if ano in sm_origem and sm_atual.get(ano) != sm_origem[ano]:
                print(f"  carteira #{c.id} ({c.dono.nome} / {c.nome}): "
                      f"salario_minimo[{ano}] {sm_atual.get(ano)} -> {sm_origem[ano]}")
                sm_atual[ano] = sm_origem[ano]
                total_valores_sm += 1
                mudou = True

        atuais_anos_json = {int(x) for x in (c.anos_json or "").split(",") if x.strip().isdigit()}
        se_precisa_2027 = ANO_NOVO not in atuais_anos_json
        if se_precisa_2027:
            total_anos_novo_ano += 1

        if APLICAR:
            if mudou:
                c.renda_ref_json = json.dumps(renda_ref_atual)
                c.salario_minimo_json = json.dumps(sm_atual)
                if origem.renda_ref and not c.renda_ref:
                    c.renda_ref = origem.renda_ref
                if origem.salario_minimo and not c.salario_minimo:
                    c.salario_minimo = origem.salario_minimo
            if se_precisa_2027:
                atuais_anos_json.add(ANO_NOVO)
                c.anos_json = ",".join(str(x) for x in sorted(atuais_anos_json))

    # também adiciona 2027 na(s) própria(s) carteira(s) de origem, se faltar
    for c in carteiras_origem + [cc for cc in origem_user.carteiras if cc not in carteiras_origem]:
        atuais_anos_json = {int(x) for x in (c.anos_json or "").split(",") if x.strip().isdigit()}
        if ANO_NOVO not in atuais_anos_json:
            total_anos_novo_ano += 1
            if APLICAR:
                atuais_anos_json.add(ANO_NOVO)
                c.anos_json = ",".join(str(x) for x in sorted(atuais_anos_json))

    print(f"\nResumo: {total_valores_renda} valor(es) de renda_ref copiado(s), "
          f"{total_valores_sm} valor(es) de salario_minimo copiado(s), "
          f"{total_anos_novo_ano} carteira(s) recebendo o ano {ANO_NOVO}.")

    if APLICAR:
        db.session.commit()
        print("Aplicado e salvo.")
    else:
        print("Dry-run (nada foi salvo). Rode de novo com --aplicar pra gravar de verdade.")
