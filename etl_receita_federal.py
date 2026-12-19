"""ETL Receita Federal - Dados Abertos CNPJ (Brasil inteiro).

MODO ENXUTO para o app Radar Empresarial: baixa o snapshot mensal mais
recente da Receita, filtra DURANTE a carga só os estabelecimentos
suspensos (03), inaptos (04) e baixados (08) e mantém no banco apenas a
tabela final `empresas`, já cruzada no formato do app. As tabelas cruas
do Brasil inteiro nunca são gravadas (não cabem no Supabase); as de
apoio rf_cnaes/rf_municipios são pequenas e ficam.

Variáveis de ambiente:
  DATABASE_URL  (obrigatória) URL do Postgres.
  ETL_MES       (opcional) mês no formato AAAA-MM; padrão: mais recente.
  ETL_TABELAS   (opcional) lista separada por vírgula para rodar só parte
                (ex.: "rf_cnaes,rf_municipios" para teste rápido).
"""

from __future__ import annotations

import csv
import io
import os
import re
import sys
import tempfile
import time
import zipfile
from pathlib import Path

import psycopg2
import requests

WEBDAV = "https://arquivos.receitafederal.gov.br/public.php/webdav/Dados/Cadastros/CNPJ/"
# Token público do compartilhamento de Dados Abertos da Receita (usuário
# WebDAV, senha vazia). Não é credencial privada.
SHARE_TOKEN = "gn672Ad4CF8N6TK"

# Situações que interessam ao Radar Empresarial.
SITUACOES = {s.strip() for s in
             os.environ.get("ETL_SITUACOES", "03,04").split(",") if s.strip()}
# Recorte por UF (ex.: ETL_UFS=MA ou MA,PI,CE). Padrão seguro: MA, para a
# execução mensal agendada (campo tabelas vazio) nunca tentar o Brasil
# inteiro e estourar o Supabase Free nem apagar a região em uso.
# Brasil todo só com pedido explícito: uf=BR.
UFS = {u.strip().upper() for u in
       os.environ.get("ETL_UFS", "MA").split(",") if u.strip()}

# Colunas de Estabelecimentos (layout oficial) e índices usados.
EST_COLUNAS = [
    "cnpj_basico", "cnpj_ordem", "cnpj_dv", "matriz_filial",
    "nome_fantasia", "situacao_cadastral", "data_situacao_cadastral",
    "motivo_situacao_cadastral", "nome_cidade_exterior", "pais",
    "data_inicio_atividade", "cnae_fiscal_principal",
    "cnae_fiscal_secundaria", "tipo_logradouro", "logradouro", "numero",
    "complemento", "bairro", "cep", "uf", "municipio", "ddd_1",
    "telefone_1", "ddd_2", "telefone_2", "ddd_fax", "fax",
    "correio_eletronico", "situacao_especial", "data_situacao_especial",
]
# Só as colunas necessárias ao app vão para a tabela de passagem.
EST_UTEIS = [
    "cnpj_basico", "cnpj_ordem", "cnpj_dv", "nome_fantasia",
    "situacao_cadastral", "data_situacao_cadastral",
    "motivo_situacao_cadastral", "data_inicio_atividade",
    "cnae_fiscal_principal", "cnae_fiscal_secundaria", "tipo_logradouro",
    "logradouro", "numero", "complemento", "bairro", "cep", "uf",
    "municipio", "ddd_1", "telefone_1", "correio_eletronico",
]
APOIO = {
    "rf_cnaes": ("Cnaes", ["codigo", "descricao"]),
    "rf_municipios": ("Municipios", ["codigo", "descricao"]),
}


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def sessao() -> requests.Session:
    s = requests.Session()
    s.auth = (SHARE_TOKEN, "")
    s.headers["User-Agent"] = "etl-receita-federal/1.0"
    return s


def listar(s: requests.Session, caminho: str) -> list[str]:
    # O portal da Receita oscila (timeout de conexão); tenta algumas vezes
    # antes de desistir, para uma instabilidade momentânea não derrubar a carga.
    for tentativa in range(1, 5):
        try:
            r = s.request("PROPFIND", WEBDAV + caminho, headers={"Depth": "1"}, timeout=60)
            r.raise_for_status()
            break
        except requests.RequestException as e:
            if tentativa == 4:
                raise
            espera = 20 * tentativa
            log(f"  portal da Receita não respondeu ({e}); tentando de novo em {espera}s")
            time.sleep(espera)
    nomes = []
    for href in re.findall(r"<d:href>([^<]+)</d:href>", r.text):
        nome = href.rstrip("/").split("/")[-1]
        if nome and nome != caminho.rstrip("/").split("/")[-1]:
            nomes.append(nome)
    return nomes


def mes_mais_recente(s: requests.Session) -> str:
    meses = sorted(m for m in listar(s, "") if re.fullmatch(r"\d{4}-\d{2}", m))
    if not meses:
        raise RuntimeError("Nenhuma pasta mensal encontrada no portal da Receita.")
    return meses[-1]


def baixar(s: requests.Session, mes: str, arquivo: str, destino: Path) -> None:
    url = f"{WEBDAV}{mes}/{arquivo}"
    for tentativa in range(1, 4):
        try:
            with s.get(url, stream=True, timeout=300) as r:
                r.raise_for_status()
                with open(destino, "wb") as f:
                    for bloco in r.iter_content(chunk_size=1024 * 1024):
                        f.write(bloco)
            return
        except requests.RequestException as e:
            if tentativa == 3:
                raise
            log(f"  download de {arquivo} falhou ({e}); tentando de novo em 30s")
            time.sleep(30)


class Latin1ParaUtf8(io.RawIOBase):
    """Converte o fluxo latin-1 do CSV da Receita para UTF-8 em blocos."""

    def __init__(self, bruto):
        self.bruto = bruto
        self.buffer = b""

    def readable(self) -> bool:
        return True

    def readinto(self, b) -> int:
        while len(self.buffer) < len(b):
            bloco = self.bruto.read(1024 * 1024)
            if not bloco:
                break
            self.buffer += bloco.decode("latin-1").encode("utf-8")
        n = min(len(b), len(self.buffer))
        b[:n] = self.buffer[:n]
        self.buffer = self.buffer[n:]
        return n



def linhas_zip(caminho: Path):
    """Itera as linhas CSV (latin-1, ';') de todos os arquivos do zip."""
    with zipfile.ZipFile(caminho) as z:
        for nome in z.namelist():
            if nome.endswith("/"):
                continue
            with z.open(nome) as bruto:
                texto = io.TextIOWrapper(bruto, encoding="latin-1", newline="")
                yield from csv.reader(texto, delimiter=";", quotechar='"')
                texto.detach()


def copiar(cur, tabela: str, colunas: list[str], linhas) -> int:
    """COPY de linhas já filtradas (iterável de listas) para a tabela."""
    buffer = io.StringIO()
    escritor = csv.writer(buffer, delimiter=";", quotechar='"',
                          quoting=csv.QUOTE_MINIMAL, lineterminator="\n")
    total = 0
    for linha in linhas:
        escritor.writerow(linha)
        total += 1
        if total % 100_000 == 0:
            buffer.seek(0)
            cur.copy_expert(
                f"COPY {tabela} ({', '.join(colunas)}) FROM STDIN "
                "WITH (FORMAT csv, DELIMITER ';', QUOTE '\"', ENCODING 'UTF8')",
                io.BytesIO(buffer.getvalue().encode("utf-8")))
            buffer = io.StringIO()
            escritor = csv.writer(buffer, delimiter=";", quotechar='"',
                                  quoting=csv.QUOTE_MINIMAL, lineterminator="\n")
    if buffer.tell():
        buffer.seek(0)
        cur.copy_expert(
            f"COPY {tabela} ({', '.join(colunas)}) FROM STDIN "
            "WITH (FORMAT csv, DELIMITER ';', QUOTE '\"', ENCODING 'UTF8')",
            io.BytesIO(buffer.getvalue().encode("utf-8")))
    return total


def baixar_e_processar(s, mes, arquivos, prefixo, processar):
    """Baixa cada zip do prefixo e entrega o caminho ao processador."""
    zips = sorted(a for a in arquivos if a.startswith(prefixo) and a.endswith(".zip"))
    if not zips:
        raise RuntimeError(f"Nenhum arquivo {prefixo}*.zip em {mes}.")
    total = 0
    with tempfile.TemporaryDirectory() as tmp:
        for arquivo in zips:
            destino = Path(tmp) / arquivo
            log(f"  baixando {arquivo}")
            baixar(s, mes, arquivo, destino)
            log(f"  processando {arquivo}")
            total += processar(destino)
            destino.unlink()
            log(f"  {prefixo}: {total:,} linhas aproveitadas até agora")
    return total


def carregar_apoio(cur, s, mes, arquivos, tabela: str) -> None:
    prefixo, colunas = APOIO[tabela]
    cols = ", ".join(f"{c} text" for c in colunas)
    cur.execute(f"DROP TABLE IF EXISTS {tabela}_carga")
    cur.execute(f"CREATE UNLOGGED TABLE {tabela}_carga ({cols})")
    baixar_e_processar(s, mes, arquivos, prefixo,
                       lambda caminho: copiar(cur, f"{tabela}_carga", colunas,
                                              linhas_zip(caminho)))
    cur.execute(f"DROP TABLE IF EXISTS {tabela} CASCADE")
    cur.execute(f"ALTER TABLE {tabela}_carga RENAME TO {tabela}")
    cur.execute(f"ALTER TABLE {tabela} SET LOGGED")
    cur.execute(f"CREATE UNIQUE INDEX ON {tabela} (codigo)")
    cur.execute(f"ANALYZE {tabela}")
    log(f"{tabela}: pronto")


def montar_radar(cur) -> None:
    """Cruza as passagens e monta `empresas` no formato do app."""
    log("radar: montando tabela empresas")
    cur.execute("CREATE TABLE IF NOT EXISTS empresas "
                "(cnpj text, nao_contatar boolean DEFAULT false)")
    cur.execute("DROP TABLE IF EXISTS empresas_carga")
    cur.execute("""
        CREATE UNLOGGED TABLE empresas_carga AS
        SELECT
            est.cnpj_basico || est.cnpj_ordem || est.cnpj_dv AS cnpj,
            emp.razao_social,
            NULLIF(est.nome_fantasia, '') AS nome_fantasia,
            CASE est.situacao_cadastral
                WHEN '03' THEN 'SUSPENSA'
                WHEN '04' THEN 'INAPTA'
                WHEN '08' THEN 'BAIXADA'
            END AS situacao,
            CASE WHEN est.data_situacao_cadastral ~ '^[0-9]{8}$'
                      AND est.data_situacao_cadastral <> '00000000'
                 THEN to_date(est.data_situacao_cadastral, 'YYYYMMDD') END
                AS data_situacao,
            NULLIF(est.motivo_situacao_cadastral, '') AS motivo_situacao,
            CASE WHEN est.data_inicio_atividade ~ '^[0-9]{8}$'
                      AND est.data_inicio_atividade <> '00000000'
                 THEN to_date(est.data_inicio_atividade, 'YYYYMMDD') END
                AS data_abertura,
            emp.natureza_juridica,
            emp.porte,
            COALESCE(sim.opcao_mei = 'S', false) AS is_mei,
            COALESCE(sim.opcao_simples = 'S', false) AS is_simples,
            est.cnae_fiscal_principal AS cnae_principal,
            NULLIF(est.cnae_fiscal_secundaria, '') AS cnaes_secundarios,
            NULLIF(concat_ws(', ',
                NULLIF(concat_ws(' ', est.tipo_logradouro, est.logradouro), ''),
                NULLIF(est.numero, ''),
                NULLIF(est.complemento, ''),
                NULLIF(est.bairro, '')), '') AS endereco,
            mun.descricao AS municipio,
            est.uf,
            NULLIF(est.cep, '') AS cep,
            NULLIF(concat(est.ddd_1, est.telefone_1), '') AS telefone,
            NULLIF(est.correio_eletronico, '') AS email,
            COALESCE(antiga.nao_contatar, false) AS nao_contatar,
            'Receita Federal - Dados Abertos CNPJ' AS fonte,
            now() AS atualizado_em
        FROM radar_est est
        JOIN radar_emp emp ON emp.cnpj_basico = est.cnpj_basico
        LEFT JOIN radar_sim sim ON sim.cnpj_basico = est.cnpj_basico
        LEFT JOIN rf_municipios mun ON mun.codigo = est.municipio
        LEFT JOIN empresas antiga
               ON antiga.cnpj = est.cnpj_basico || est.cnpj_ordem || est.cnpj_dv
    """)
    cur.execute("SELECT count(*) FROM empresas_carga")
    log(f"radar: {cur.fetchone()[0]:,} empresas suspensas/inaptas/baixadas")
    cur.execute("DROP TABLE IF EXISTS empresas CASCADE")
    cur.execute("ALTER TABLE empresas_carga RENAME TO empresas")
    cur.execute("ALTER TABLE empresas SET LOGGED")
    for ddl in [
        "CREATE UNIQUE INDEX ON empresas (cnpj)",
        "CREATE INDEX ON empresas (uf)",
        "CREATE INDEX ON empresas (situacao)",
        "CREATE INDEX ON empresas (is_mei)",
        "CREATE INDEX ON empresas (municipio)",
        "CREATE INDEX ON empresas (cnae_principal)",
    ]:
        log(f"  índice: {ddl}")
        cur.execute(ddl)
    cur.execute("ANALYZE empresas")
    # A tabela é recriada a cada carga, então permissão de leitura do app
    # (chave publicável = papel anon/authenticated via PostgREST) precisa
    # ser reaplicada aqui, senão o app recebe 401 permission denied.
    cur.execute("ALTER TABLE empresas ENABLE ROW LEVEL SECURITY")
    cur.execute("DROP POLICY IF EXISTS leitura_app ON empresas")
    cur.execute("CREATE POLICY leitura_app ON empresas FOR SELECT "
                "TO anon, authenticated USING (true)")
    cur.execute("GRANT SELECT ON empresas TO anon, authenticated")
    cur.execute("GRANT UPDATE (nao_contatar) ON empresas TO anon, authenticated")
    cur.execute("DROP POLICY IF EXISTS atualiza_nao_contatar ON empresas")
    cur.execute("CREATE POLICY atualiza_nao_contatar ON empresas FOR UPDATE "
                "TO anon, authenticated USING (true) WITH CHECK (true)")
    log("radar: tabela empresas pronta para o app (leitura liberada)")


def carga_completa(cur, s, mes, arquivos) -> None:
    # 1) Estabelecimentos: só 03/04/08, só colunas úteis.
    cols = ", ".join(f"{c} text" for c in EST_UTEIS)
    cur.execute("DROP TABLE IF EXISTS radar_est")
    cur.execute(f"CREATE UNLOGGED TABLE radar_est ({cols})")
    idx = [EST_COLUNAS.index(c) for c in EST_UTEIS]
    idx_situacao = EST_COLUNAS.index("situacao_cadastral")
    idx_uf = EST_COLUNAS.index("uf")
    log(f"radar: recorte situações={sorted(SITUACOES)} "
        f"UFs={sorted(UFS) if UFS else 'Brasil todo'}")

    def filtrar_est(caminho):
        return copiar(cur, "radar_est", EST_UTEIS,
                      ([linha[i] for i in idx] for linha in linhas_zip(caminho)
                       if len(linha) > max(idx_situacao, idx_uf)
                       and linha[idx_situacao] in SITUACOES
                       and (not UFS or linha[idx_uf].strip().upper() in UFS)))

    baixar_e_processar(s, mes, arquivos, "Estabelecimentos", filtrar_est)

    cur.execute("SELECT DISTINCT cnpj_basico FROM radar_est")
    basicos = {r[0] for r in cur.fetchall()}
    log(f"radar: {len(basicos):,} empresas distintas nas situações alvo")

    # 2) Empresas: só as que têm estabelecimento alvo.
    cur.execute("DROP TABLE IF EXISTS radar_emp")
    cur.execute("CREATE UNLOGGED TABLE radar_emp (cnpj_basico text, "
                "razao_social text, natureza_juridica text, porte text)")

    def filtrar_emp(caminho):
        return copiar(cur, "radar_emp",
                      ["cnpj_basico", "razao_social", "natureza_juridica", "porte"],
                      ([l[0], l[1], l[2], l[5]] for l in linhas_zip(caminho)
                       if len(l) > 5 and l[0] in basicos))

    baixar_e_processar(s, mes, arquivos, "Empresas", filtrar_emp)

    # 3) Simples/MEI: idem.
    cur.execute("DROP TABLE IF EXISTS radar_sim")
    cur.execute("CREATE UNLOGGED TABLE radar_sim "
                "(cnpj_basico text, opcao_simples text, opcao_mei text)")

    def filtrar_sim(caminho):
        return copiar(cur, "radar_sim", ["cnpj_basico", "opcao_simples", "opcao_mei"],
                      ([l[0], l[1], l[4]] for l in linhas_zip(caminho)
                       if len(l) > 4 and l[0] in basicos))

    baixar_e_processar(s, mes, arquivos, "Simples", filtrar_sim)
    del basicos

    # 4) Tabela final do app; passagens são apagadas (modo enxuto).
    montar_radar(cur)
    for passagem in ("radar_est", "radar_emp", "radar_sim"):
        cur.execute(f"DROP TABLE IF EXISTS {passagem}")
    log("radar: tabelas de passagem apagadas; só a tabela do app ficou")


def main() -> int:
    database_url = os.environ.get("DATABASE_URL", "").strip().strip("'\"")
    if not database_url:
        print("ERRO: DATABASE_URL não definida. Cadastre o segredo "
              "DATABASE_URL em Settings > Secrets and variables > Actions.",
              file=sys.stderr)
        return 1
    # Aceita só a URI, mesmo se o segredo tiver texto em volta dela
    # (ex.: comando colado junto) ou a linha tiver quebrado na colagem
    # (espaço/quebra no meio). Nunca imprime o valor.
    database_url = re.sub(r"\s+", "", database_url)
    achado = re.search(r"postgres(?:ql)?://\S+", database_url)
    if not achado:
        print("ERRO: DATABASE_URL não contém uma URI postgresql:// válida. "
              "O segredo deve ser só a linha de conexão do Session pooler "
              "do Supabase, sem texto antes ou depois.", file=sys.stderr)
        return 1
    database_url = achado.group(0).strip("'\"")
    # Senha com caractere especial (@, #, %, etc.) quebra o parse da URI.
    # Reconstrói codificando a senha: ela é tudo entre o primeiro ":" depois
    # do usuário e o último "@" antes do host.
    if "[" in database_url or "]" in database_url:
        print("ERRO: DATABASE_URL ainda contém o marcador "
              "[YOUR-DATABASE-PASSWORD]. Substitua esse trecho, incluindo "
              "os colchetes, pela senha do banco no segredo do GitHub.",
              file=sys.stderr)
        return 1
    partes = re.match(r"^(postgres(?:ql)?://[^:/@]+:)(.*)"
                      r"(@[^@\s]*\.supabase\.com:\d+/postgres\S*)$",
                      database_url)
    if not partes:
        # Diagnóstico seguro da estrutura (sem revelar nenhum valor):
        log("estrutura da URI: "
            f"comprimento={len(database_url)} "
            f"arrobas={database_url.count('@')} "
            f"tem_pooler={'pooler.supabase.com' in database_url} "
            f"tem_5432={':5432' in database_url} "
            f"termina_postgres={database_url.rstrip().endswith('/postgres')}")
        print("ERRO: DATABASE_URL não termina no formato esperado "
              "...@....pooler.supabase.com:5432/postgres. Confira se a "
              "linha foi colada inteira, sem quebra no meio.",
              file=sys.stderr)
        return 1
    from urllib.parse import quote
    database_url = (partes.group(1) + quote(partes.group(2), safe="")
                    + partes.group(3))
    # Letra a mais no fim da colagem (ex.: /postgresv) vira /postgres.
    database_url = re.sub(r"(/postgres)[^/?#\s]*$", r"\1", database_url)

    # Recorte pelo campo tabelas do workflow (sem precisar editar o YAML):
    # tabelas="uf=MA;situacoes=03,04" = carga completa só do Maranhão,
    # suspensas e inaptas. uf aceita várias: uf=MA,PI,CE.
    bruto = os.environ.get("ETL_TABELAS", "").strip()
    if "=" in bruto:
        for par in bruto.split(";"):
            chave, _, valor = par.partition("=")
            chave, valor = chave.strip().lower(), valor.strip()
            if chave in ("uf", "ufs"):
                escolhidas = {u.strip().upper() for u in valor.split(",") if u.strip()}
                UFS.clear()
                if not escolhidas & {"BR", "TODAS", "*"}:
                    UFS.update(escolhidas)
            elif chave in ("situacao", "situacoes"):
                SITUACOES.clear()
                SITUACOES.update(s.strip() for s in valor.split(",") if s.strip())
        bruto = ""
    selecionadas = [t.strip() for t in bruto.split(",") if t.strip()]
    if selecionadas == ["liberar_leitura"]:
        # Só libera a leitura da tabela empresas para o app e conta as
        # linhas; não baixa nada da Receita. Uso: tabelas=liberar_leitura
        conn = psycopg2.connect(database_url)
        conn.autocommit = True
        try:
            with conn.cursor() as cur:
                cur.execute("ALTER TABLE empresas ENABLE ROW LEVEL SECURITY")
                cur.execute("DROP POLICY IF EXISTS leitura_app ON empresas")
                cur.execute("CREATE POLICY leitura_app ON empresas FOR SELECT "
                            "TO anon, authenticated USING (true)")
                cur.execute("GRANT SELECT ON empresas TO anon, authenticated")
                cur.execute("GRANT UPDATE (nao_contatar) ON empresas "
                            "TO anon, authenticated")
                cur.execute("DROP POLICY IF EXISTS atualiza_nao_contatar "
                            "ON empresas")
                cur.execute("CREATE POLICY atualiza_nao_contatar ON empresas "
                            "FOR UPDATE TO anon, authenticated "
                            "USING (true) WITH CHECK (true)")
                cur.execute("SELECT count(*) FROM empresas")
                log(f"leitura liberada; empresas na base: {cur.fetchone()[0]:,}")
        finally:
            conn.close()
        return 0
    desconhecidas = [t for t in selecionadas if t not in APOIO]
    if desconhecidas:
        print(f"ERRO: no modo enxuto, ETL_TABELAS aceita só {list(APOIO)} "
              f"(teste rápido); vazio = carga completa. Recebido: {desconhecidas}",
              file=sys.stderr)
        return 1

    s = sessao()
    mes = os.environ.get("ETL_MES", "").strip() or mes_mais_recente(s)
    arquivos = listar(s, f"{mes}/")
    log(f"Snapshot {mes}: {len(arquivos)} arquivos no portal da Receita.")

    conn = psycopg2.connect(database_url)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            # Apoio sempre (pequeno); no teste rápido, só ele.
            for tabela in (selecionadas or list(APOIO)):
                carregar_apoio(cur, s, mes, arquivos, tabela)
            if selecionadas:
                log("teste rápido concluído: conexão e carga de apoio OK; "
                    "tabela empresas do app não foi remontada")
            else:
                carga_completa(cur, s, mes, arquivos)
    finally:
        conn.close()
    log(f"ETL concluído (snapshot {mes}).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
